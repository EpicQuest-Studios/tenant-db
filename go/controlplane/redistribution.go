package controlplane

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/placement"
)

func uuid[T ~string](prefix string) (T, error) {
	id, err := core.NewUUIDv7()
	return T(id), err
}

// ProvisionSQLiteQueryPhysicalShard atomically seeds canonical namespace,
// physical shard, and all G virtual-shard assignment records. Tenant->shard is
// immutable; ownership of the whole G-sized group is what redistribution moves.
func ProvisionSQLiteQueryPhysicalShard(ctx context.Context, store core.OwnershipStore, namespaceID string, physicalIndex uint32, owner core.InstanceId, capacity int) (*core.PhysicalShardRecord, error) {
	ns, err := store.GetPlacementNamespace(ctx, namespaceID)
	if err != nil {
		if !core.IsCode(err, core.ErrorCodeRegistryConflict) && !core.IsCode(err, core.ErrorCodeOwnerNotFound) {
			// A fresh embedded registry legitimately has no namespace; inspect by
			// direct error only below because namespace misses use backend conflict.
		}
	}
	if ns == nil {
		if namespaceID == "" {
			namespaceID = placement.DefaultNamespaceID
		}
		newNS := core.PlacementNamespace{NamespaceId: namespaceID, VirtualShardCount: 1024, QueryPhysicalShardGroupSize: 8, HashAlgorithm: core.PlacementHashSHA256First8BEModV, HashVersion: 1, State: core.PlacementNamespaceActive, CreatedAt: time.Now().UTC().Truncate(time.Millisecond), RecordVersion: 1}
		if err := newNS.Validate(); err != nil {
			return nil, err
		}
		ns, err = store.CreatePlacementNamespace(ctx, newNS, "placement-namespace:"+namespaceID)
		if err != nil && !core.IsCode(err, core.ErrorCodeRegistryConflict) {
			return nil, err
		}
		if ns == nil {
			ns, err = store.GetPlacementNamespace(ctx, namespaceID)
		}
		if err != nil {
			return nil, err
		}
	}
	mapping, err := placement.PhysicalShardMapping(*ns, physicalIndex*uint32(ns.QueryPhysicalShardGroupSize))
	if err != nil {
		return nil, err
	}
	databaseID := mapping.DatabaseId
	now := time.Now().UTC().Truncate(time.Millisecond)
	physical := core.PhysicalShardRecord{NamespaceId: ns.NamespaceId, PhysicalShardIndex: int(mapping.PhysicalShardIndex), DatabaseId: databaseID, SchemaUnitId: core.SchemaUnitId("sqlite-shard/" + string(databaseID)), FirstShardId: int(mapping.FirstShardId), ShardCount: int(mapping.ShardCount), State: core.PhysicalShardActive, CreatedAt: now, UpdatedAt: now, RecordVersion: 1}
	if err := physical.Validate(); err != nil {
		return nil, err
	}
	put, err := store.CreatePhysicalShard(ctx, physical, fmt.Sprintf("physical-shard:%s:%d", ns.NamespaceId, mapping.PhysicalShardIndex))
	if err != nil && !core.IsCode(err, core.ErrorCodeRegistryConflict) {
		return nil, err
	}
	if put != nil {
		physical = *put
	}
	for i := 0; i < int(mapping.ShardCount); i++ {
		shardID := int(mapping.FirstShardId) + i
		assignment := core.ShardAssignment{NamespaceId: ns.NamespaceId, ShardId: shardID, OwnerInstanceId: owner, Generation: 1, State: core.ShardAssignmentActive, UpdatedAt: now, RecordVersion: 1}
		if _, err := store.InitializeShardAssignment(ctx, assignment, fmt.Sprintf("shard-assignment:%s:%d", ns.NamespaceId, shardID)); err != nil && !core.IsCode(err, core.ErrorCodeRegistryConflict) {
			return nil, err
		}
	}
	return &physical, nil
}

// PrepareDirectProvisionPlacement creates inactive placement evidence carrying
// the batch activation barrier. Routing/admission must fail until the batch is
// committed atomically; abort quarantines this evidence in the same registry tx.
func PrepareDirectProvisionPlacement(ctx context.Context, store core.OwnershipStore, record core.PlacementRecord, batchID core.BatchId) (*core.PlacementRecord, error) {
	batch, err := store.GetShardMovementBatch(ctx, batchID)
	if err != nil {
		return nil, err
	}
	if record.ShardId < batch.FirstShardId || record.ShardId >= batch.FirstShardId+batch.ShardCount {
		return nil, core.NewError(core.ErrorCodeProvisioningBlocked, "controlplane.redistribution.directProvision", "direct-provisioned placement shard is outside the batch range", false)
	}
	// Direct provisioning is target-only by construction. As in the reference
	// controller, the batch barrier—not caller-supplied ownership evidence—
	// determines the provisional owner and activation state.
	record.OwnerInstanceId = batch.TargetInstanceId
	record.ActivationBarrierBatchId = &batchID
	record.State = core.PlacementInactive
	now := time.Now().UTC().Truncate(time.Millisecond)
	record.UpdatedAt = now
	if record.RecordVersion == 0 {
		record.RecordVersion = 1
	}
	if err := record.Validate(); err != nil {
		return nil, err
	}
	created, err := store.CreateDirectProvisionedPlacement(ctx, record, "direct-placement:"+string(record.DatabaseId))
	if err != nil {
		return nil, err
	}
	return &created.Placement, nil
}

// PlanRedistribution creates durable plan/batch records for canonical sqlite-
// query physical groups whose current assignment owner differs from target.
// Batches contain only complete groups and copy items for already-provisioned
// placements; empty groups still move atomically as assignments.
func PlanRedistribution(ctx context.Context, store core.OwnershipStore, namespaceID string, source, target core.InstanceId, reason string) (*core.RedistributionPlan, []core.ShardMovementBatch, error) {
	ns, err := store.GetPlacementNamespace(ctx, namespaceID)
	if err != nil {
		return nil, nil, err
	}
	assignments, err := ListAllShardAssignments(ctx, store, core.ShardAssignmentFilter{NamespaceId: &namespaceID, Owner: &source})
	if err != nil {
		return nil, nil, err
	}
	byGroup := make(map[uint32][]core.ShardAssignment)
	g := uint32(ns.QueryPhysicalShardGroupSize)
	for _, assignment := range assignments {
		first := uint32(assignment.ShardId) / g * g
		byGroup[first] = append(byGroup[first], assignment)
	}
	planID, err := uuid[core.PlanId]("plan-")
	if err != nil {
		return nil, nil, err
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	plan := core.RedistributionPlan{PlanId: planID, NamespaceId: namespaceID, State: core.RedistributionPlanPlanned, MembershipSnapshot: core.JSONObject{"source": source, "target": target}, BatchIds: []core.BatchId{}, Reason: reason, CreatedAt: now, UpdatedAt: now, RecordVersion: 1}
	createdPlan, err := store.CreateRedistributionPlan(ctx, plan, "redistribution-plan:"+string(planID))
	if err != nil {
		return nil, nil, err
	}
	placements, err := ListAllPlacements(ctx, store, core.PlacementFilter{OwnerInstanceId: &source})
	if err != nil {
		return nil, nil, err
	}
	batches := make([]core.ShardMovementBatch, 0)
	groupKeys := make([]uint32, 0, len(byGroup))
	for first := range byGroup {
		groupKeys = append(groupKeys, first)
	}
	sort.Slice(groupKeys, func(i, j int) bool { return groupKeys[i] < groupKeys[j] })
	for _, first := range groupKeys {
		group := byGroup[first]
		if len(group) != int(g) {
			return nil, nil, core.NewError(core.ErrorCodeMovementBlocked, "controlplane.redistribution.plan", "sqlite-query physical group is incomplete and cannot be split", false)
		}
		batchID, err := uuid[core.BatchId]("batch-")
		if err != nil {
			return nil, nil, err
		}
		items := make([]core.ShardMovementBatchItem, 0)
		for _, p := range placements {
			if p.ShardId >= int(first) && p.ShardId < int(first+g) {
				items = append(items, core.ShardMovementBatchItem{DatabaseId: p.DatabaseId, State: "planned"})
			}
		}
		batch := core.ShardMovementBatch{BatchId: batchID, PlanId: planID, FirstShardId: int(first), ShardCount: int(g), SourceInstanceId: source, TargetInstanceId: target, AssignmentGeneration: group[0].Generation, State: core.ShardMovementBatchPlanned, Items: items, CreatedAt: now, UpdatedAt: now, RecordVersion: 1}
		if err := batch.Validate(); err != nil {
			return nil, nil, err
		}
		created, err := store.CreateShardMovementBatch(ctx, batch, "shard-batch:"+string(batchID))
		if err != nil {
			return nil, nil, err
		}
		batches = append(batches, *created)
		createdPlan.BatchIds = append(createdPlan.BatchIds, batchID)
	}
	updatedPlan, err := store.CompareAndSwapRedistributionPlan(ctx, planID, createdPlan.RecordVersion, core.Transition{TargetState: string(core.RedistributionPlanExecuting), Evidence: core.JSONObject{"batchIds": createdPlan.BatchIds}})
	if err != nil {
		return nil, nil, err
	}
	return updatedPlan, batches, nil
}

func listAllMovementsForBatch(ctx context.Context, store core.OwnershipStore, batchID core.BatchId) ([]core.MovementRecord, error) {
	out := make([]core.MovementRecord, 0)
	cursor := ""
	for {
		limit := 500
		page, err := store.ListMovements(ctx, core.MovementFilter{BatchId: &batchID}, core.PageRequest{Limit: &limit, Cursor: cursor})
		if err != nil {
			return nil, err
		}
		out = append(out, page.Items...)
		if page.NextCursor == "" {
			return out, nil
		}
		cursor = page.NextCursor
	}
}

// ExecuteShardBatch executes copy movements, marks item completion, enters
// completing, then uses the registry's single atomic shard-batch commit. Any
// unreachable/unproven-dead source leaves the batch uncommitted and barriers in
// place; it never improvises target activation.
func ExecuteShardBatch(ctx context.Context, store core.OwnershipStore, coordinator *MovementCoordinator, batchID core.BatchId) (*core.ShardBatchCommitResult, error) {
	batch, err := store.GetShardMovementBatch(ctx, batchID)
	if err != nil {
		return nil, err
	}
	if batch.State == core.ShardMovementBatchPlanned {
		if starter, ok := store.(interface {
			StartShardBatch(context.Context, core.BatchId, int64) (*core.ShardMovementBatch, error)
		}); ok {
			batch, err = starter.StartShardBatch(ctx, batchID, batch.RecordVersion)
		} else {
			err = core.NewError(core.ErrorCodeMovementBlocked, "controlplane.redistribution.executeBatch", "ownership store does not support atomic shard-batch start", false)
		}
		if err != nil {
			return nil, err
		}
	} else if batch.State != core.ShardMovementBatchExecuting {
		return nil, core.NewError(core.ErrorCodeMovementBlocked, "controlplane.redistribution.executeBatch", "shard batch is not planned/executing", false).WithRecordVersion(batch.RecordVersion)
	}
	batchCoordinator, err := coordinator.ForTarget(ctx, batch.TargetInstanceId)
	if err != nil {
		return nil, err
	}
	movements, err := listAllMovementsForBatch(ctx, store, batchID)
	if err != nil {
		return nil, err
	}
	movementByDatabase := make(map[core.DatabaseId]core.MovementRecord)
	for _, movement := range movements {
		movementByDatabase[movement.DatabaseId] = movement
	}
	for i := range batch.Items {
		item := &batch.Items[i]
		if item.DirectProvisioned {
			item.State = "direct-provisioned"
			continue
		}
		if item.State == "completed" && item.MovementId != nil {
			continue
		}
		var result *core.MovementCommitResult
		var moveErr error
		if existing, ok := movementByDatabase[item.DatabaseId]; ok {
			// Batch execution is crash-resumable: a durable movement owned by this
			// batch is resumed rather than replaced by a second ownership attempt.
			result, moveErr = batchCoordinator.RunMovement(ctx, existing.MovementId)
		} else {
			result, moveErr = batchCoordinator.MoveDatabase(ctx, item.DatabaseId, uint32(batch.FirstShardId), core.MovementKindRebalance, &batchID)
		}
		if moveErr != nil {
			return nil, core.WrapError(core.ErrorCodeMovementBlocked, "controlplane.redistribution.executeBatch", "batch movement failed; batch remains executing and uncommitted for retry/abort", true, moveErr)
		}
		if result == nil || result.Movement.State != core.MovementCompleted {
			return nil, core.NewError(core.ErrorCodeMovementBlocked, "controlplane.redistribution.executeBatch", "batch movement did not reach completed state", true)
		}
		item.MovementId = &result.Movement.MovementId
		item.State = "completed"
	}
	items := make([]core.ShardMovementBatchItem, len(batch.Items))
	copy(items, batch.Items)
	batch, err = store.CompareAndSwapShardMovementBatch(ctx, batchID, batch.RecordVersion, core.Transition{TargetState: string(core.ShardMovementBatchCompleting), Evidence: core.JSONObject{"items": items}})
	if err != nil {
		return nil, err
	}
	return store.CommitShardBatch(ctx, core.ShardBatchCommitRequest{BatchId: batchID, ExpectedBatchRecordVersion: batch.RecordVersion, ExpectedAssignmentGeneration: batch.AssignmentGeneration})
}

// AbortShardBatch delegates to the registry transaction that closes the
// direct-provision race and restores all G assignments together.
func AbortShardBatch(ctx context.Context, store core.OwnershipStore, batchID core.BatchId, reason string) (*core.ShardBatchAbortResult, error) {
	batch, err := store.GetShardMovementBatch(ctx, batchID)
	if err != nil {
		return nil, err
	}
	return store.AbortShardBatch(ctx, core.ShardBatchAbortRequest{BatchId: batchID, ExpectedBatchRecordVersion: batch.RecordVersion, ExpectedAssignmentGeneration: batch.AssignmentGeneration, Reason: reason})
}

// ListAllShardAssignments/ListAllPlacements follow registry cursors rather
// than trusting one bounded page. Redistribution and recovery decisions must
// not silently drop ownership evidence.
func ListAllShardAssignments(ctx context.Context, store core.OwnershipStore, filter core.ShardAssignmentFilter) ([]core.ShardAssignment, error) {
	out := make([]core.ShardAssignment, 0)
	cursor := ""
	for {
		limit := 500
		page, err := store.ListShardAssignments(ctx, filter, core.PageRequest{Limit: &limit, Cursor: cursor})
		if err != nil {
			return nil, err
		}
		out = append(out, page.Items...)
		if page.NextCursor == "" {
			return out, nil
		}
		cursor = page.NextCursor
	}
}

func ListAllPhysicalShards(ctx context.Context, store interface {
	ListPhysicalShards(context.Context, core.PhysicalShardFilter, core.PageRequest) (*core.Page[core.PhysicalShardRecord], error)
}, filter core.PhysicalShardFilter) ([]core.PhysicalShardRecord, error) {
	out := make([]core.PhysicalShardRecord, 0)
	cursor := ""
	for {
		limit := 500
		page, err := store.ListPhysicalShards(ctx, filter, core.PageRequest{Limit: &limit, Cursor: cursor})
		if err != nil {
			return nil, err
		}
		out = append(out, page.Items...)
		if page.NextCursor == "" {
			return out, nil
		}
		cursor = page.NextCursor
	}
}

func ListAllPlacements(ctx context.Context, store core.OwnershipStore, filter core.PlacementFilter) ([]core.PlacementRecord, error) {
	out := make([]core.PlacementRecord, 0)
	cursor := ""
	for {
		limit := 500
		page, err := store.ListPlacements(ctx, filter, core.PageRequest{Limit: &limit, Cursor: cursor})
		if err != nil {
			return nil, err
		}
		out = append(out, page.Items...)
		if page.NextCursor == "" {
			return out, nil
		}
		cursor = page.NextCursor
	}
}

type redistributionUnit struct {
	key        string
	firstShard int
	shardCount int
	source     core.InstanceId
	generation int64
	items      []core.ShardMovementBatchItem
}

type MovementCoordinatorFactory func(core.InstanceId) (*MovementCoordinator, error)

type RedistributionControllerConfig struct {
	Ownership            core.OwnershipStore
	Instances            core.InstanceDirectory
	Coordinator          *MovementCoordinator
	CoordinatorForTarget MovementCoordinatorFactory
}

// RedistributionController persists deterministic minimal-movement plans before
// execution. Database-isolation tenants are independent units; sqlite-query
// placements with a physical shard index are complete G-shard atomic units.
type RedistributionController struct {
	cfg RedistributionControllerConfig
}

type RedistributionPlanInput struct {
	NamespaceID      string
	Reason           string
	DrainInstanceIds []core.InstanceId
}

func NewRedistributionController(cfg RedistributionControllerConfig) (*RedistributionController, error) {
	if cfg.Ownership == nil || cfg.Instances == nil {
		return nil, core.NewError(core.ErrorCodeMovementBlocked, "controlplane.redistribution.new", "ownership store and instance directory are required", false)
	}
	return &RedistributionController{cfg: cfg}, nil
}

func unitKey(p core.PlacementRecord) string {
	if p.PhysicalShardIndex != nil {
		return fmt.Sprintf("query:%08x", *p.PhysicalShardIndex)
	}
	return "db:" + string(p.DatabaseId)
}

func inInstanceSet(id core.InstanceId, set map[core.InstanceId]bool) bool { return set[id] }

func (c *RedistributionController) collectEligible(ctx context.Context) ([]core.InstanceId, error) {
	out := make([]core.InstanceId, 0)
	cursor := ""
	for {
		limit := 500
		page, err := c.cfg.Instances.ListEligible(ctx, core.InstanceFilter{}, core.PageRequest{Limit: &limit, Cursor: cursor})
		if err != nil {
			return nil, err
		}
		for _, instance := range page.Items {
			out = append(out, instance.InstanceId)
		}
		if page.NextCursor == "" {
			break
		}
		cursor = page.NextCursor
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, nil
}

func chooseTarget(eligible []core.InstanceId, drain map[core.InstanceId]bool, load map[core.InstanceId]int, source core.InstanceId) core.InstanceId {
	best := core.InstanceId("")
	bestLoad := int(^uint(0) >> 1)
	for _, candidate := range eligible {
		if candidate == source || drain[candidate] {
			continue
		}
		if load[candidate] < bestLoad || (load[candidate] == bestLoad && (best == "" || candidate < best)) {
			best, bestLoad = candidate, load[candidate]
		}
	}
	return best
}

// CreatePlan computes drain/scale-in, scale-out, and skew-balancing movements
// using deterministic least-loaded tie-breaks. It preserves valid owners unless
// they are draining/ineligible or the max/min unit skew exceeds one. Every
// selected unit is persisted as a batch before assignment intent changes.
func (c *RedistributionController) CreatePlan(ctx context.Context, input RedistributionPlanInput, idempotencyKey string) (*core.RedistributionPlan, []core.ShardMovementBatch, error) {
	op := "controlplane.redistribution.createPlan"
	if input.NamespaceID == "" {
		input.NamespaceID = placement.DefaultNamespaceID
	}
	ns, err := c.cfg.Ownership.GetPlacementNamespace(ctx, input.NamespaceID)
	if err != nil {
		return nil, nil, err
	}
	if ns.State != core.PlacementNamespaceActive {
		return nil, nil, core.NewError(core.ErrorCodeMovementBlocked, op, "placement namespace is not active", false)
	}
	assignments, err := ListAllShardAssignments(ctx, c.cfg.Ownership, core.ShardAssignmentFilter{NamespaceId: &input.NamespaceID})
	if err != nil {
		return nil, nil, err
	}
	placements, err := ListAllPlacements(ctx, c.cfg.Ownership, core.PlacementFilter{})
	if err != nil {
		return nil, nil, err
	}
	eligible, err := c.collectEligible(ctx)
	if err != nil {
		return nil, nil, err
	}
	if len(eligible) == 0 {
		return nil, nil, core.NewError(core.ErrorCodeMovementBlocked, op, "no eligible target instances", false)
	}
	eligibleSet := make(map[core.InstanceId]bool)
	for _, id := range eligible {
		eligibleSet[id] = true
	}
	drain := make(map[core.InstanceId]bool)
	for _, id := range input.DrainInstanceIds {
		drain[id] = true
	}
	assignmentByShard := make(map[int]core.ShardAssignment)
	for _, assignment := range assignments {
		assignmentByShard[assignment.ShardId] = assignment
	}
	unitPlacements := make(map[string][]core.PlacementRecord)
	for _, p := range placements {
		if p.State == core.PlacementInactive || p.State == core.PlacementQuarantined || p.ActivationBarrierBatchId != nil {
			continue
		}
		unitPlacements[unitKey(p)] = append(unitPlacements[unitKey(p)], p)
	}
	units := make([]redistributionUnit, 0, len(unitPlacements))
	for key, group := range unitPlacements {
		sort.Slice(group, func(i, j int) bool { return group[i].DatabaseId < group[j].DatabaseId })
		first := group[0]
		count := 1
		if first.PhysicalShardIndex != nil {
			count = ns.QueryPhysicalShardGroupSize
		}
		assignment, ok := assignmentByShard[first.ShardId]
		if !ok || assignment.ActiveBatchId != nil {
			continue
		}
		if count > 1 {
			complete := true
			for shard := first.ShardId; shard < first.ShardId+count; shard++ {
				row, exists := assignmentByShard[shard]
				if !exists || row.OwnerInstanceId != first.OwnerInstanceId {
					complete = false
					break
				}
			}
			if !complete {
				return nil, nil, core.NewError(core.ErrorCodeMovementBlocked, op, "sqlite-query physical group is incomplete or split and cannot be redistributed", false)
			}
		}
		items := make([]core.ShardMovementBatchItem, 0, len(group))
		for _, p := range group {
			items = append(items, core.ShardMovementBatchItem{DatabaseId: p.DatabaseId, State: "planned"})
		}
		units = append(units, redistributionUnit{key: key, firstShard: first.ShardId, shardCount: count, source: first.OwnerInstanceId, generation: assignment.Generation, items: items})
	}
	// Empty sqlite-query groups and assignment-only database shards are still
	// ownership units: scale-in/out must move their assignment authority even
	// when no tenant bytes currently exist.
	covered := make(map[int]bool)
	unitKeys := make(map[string]bool)
	for _, unit := range units {
		unitKeys[unit.key] = true
		for shard := unit.firstShard; shard < unit.firstShard+unit.shardCount; shard++ {
			covered[shard] = true
		}
	}
	physicals, physicalErr := ListAllPhysicalShards(ctx, c.cfg.Ownership, core.PhysicalShardFilter{NamespaceId: &input.NamespaceID})
	if physicalErr != nil {
		return nil, nil, physicalErr
	}
	for _, physical := range physicals {
		key := fmt.Sprintf("query:%08x", physical.PhysicalShardIndex)
		if unitKeys[key] {
			continue
		}
		assignment, ok := assignmentByShard[physical.FirstShardId]
		if !ok || assignment.ActiveBatchId != nil {
			continue
		}
		complete := true
		for shard := physical.FirstShardId; shard < physical.FirstShardId+physical.ShardCount; shard++ {
			row, exists := assignmentByShard[shard]
			if !exists || row.OwnerInstanceId != assignment.OwnerInstanceId {
				complete = false
				break
			}
		}
		if !complete {
			return nil, nil, core.NewError(core.ErrorCodeMovementBlocked, op, "sqlite-query physical group is incomplete or split and cannot be redistributed", false)
		}
		units = append(units, redistributionUnit{key: key, firstShard: physical.FirstShardId, shardCount: physical.ShardCount, source: assignment.OwnerInstanceId, generation: assignment.Generation, items: []core.ShardMovementBatchItem{}})
		unitKeys[key] = true
		for shard := physical.FirstShardId; shard < physical.FirstShardId+physical.ShardCount; shard++ {
			covered[shard] = true
		}
	}
	for _, assignment := range assignments {
		if covered[assignment.ShardId] || assignment.ActiveBatchId != nil || assignment.State != core.ShardAssignmentActive {
			continue
		}
		key := fmt.Sprintf("assignment:%08x", assignment.ShardId)
		units = append(units, redistributionUnit{key: key, firstShard: assignment.ShardId, shardCount: 1, source: assignment.OwnerInstanceId, generation: assignment.Generation, items: []core.ShardMovementBatchItem{}})
		covered[assignment.ShardId] = true
	}
	sort.Slice(units, func(i, j int) bool { return units[i].key < units[j].key })
	load := make(map[core.InstanceId]int)
	for _, id := range eligible {
		load[id] = 0
	}
	for _, unit := range units {
		load[unit.source]++
	}
	selected := make(map[string]core.InstanceId)
	// Drain/scale-in evacuation is mandatory. Merely unreachable/ineligible
	// sources are not movable evidence: without explicit drain or non-reversible
	// death attestation the plan must block rather than create a second owner.
	for _, unit := range units {
		if drain[unit.source] || !eligibleSet[unit.source] {
			if !drain[unit.source] {
				instance, instanceErr := c.cfg.Instances.GetInstance(ctx, unit.source)
				if instanceErr != nil || instance.State != core.InstanceDraining {
					return nil, nil, core.NewError(core.ErrorCodeMovementBlocked, op, "shard unit source is unreachable or ineligible without explicit drain/death evidence; redistribution is blocked", false)
				}
			}
			target := chooseTarget(eligible, drain, load, unit.source)
			if target == "" {
				return nil, nil, core.NewError(core.ErrorCodeMovementBlocked, op, "no non-draining eligible target for required movement", false)
			}
			selected[unit.key] = target
			load[unit.source]--
			load[target]++
		}
	}
	// Scale-out/skew: move only enough deterministic units to make max-min <= 1.
	for {
		minI, maxI := core.InstanceId(""), core.InstanceId("")
		minL, maxL := int(^uint(0)>>1), -1
		for _, id := range eligible {
			if drain[id] {
				continue
			}
			if load[id] < minL || (load[id] == minL && (minI == "" || id < minI)) {
				minI, minL = id, load[id]
			}
			if load[id] > maxL || (load[id] == maxL && id < maxI) {
				maxI, maxL = id, load[id]
			}
		}
		if maxI == "" || minI == "" || maxL-minL <= 1 {
			break
		}
		moved := false
		for _, unit := range units {
			if unit.source != maxI || selected[unit.key] != "" {
				continue
			}
			selected[unit.key] = minI
			load[maxI]--
			load[minI]++
			moved = true
			break
		}
		if !moved {
			break
		}
	}
	planID, err := uuid[core.PlanId]("plan-")
	if err != nil {
		return nil, nil, err
	}
	if idempotencyKey == "" {
		idempotencyKey = "redistribution-plan:" + string(planID)
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	state := core.RedistributionPlanPlanned
	if len(selected) == 0 {
		state = core.RedistributionPlanCompleted
	}
	plan := core.RedistributionPlan{PlanId: planID, NamespaceId: input.NamespaceID, State: state, MembershipSnapshot: core.JSONObject{"eligible": eligible, "drainInstanceIds": input.DrainInstanceIds}, BatchIds: []core.BatchId{}, Reason: input.Reason, CreatedAt: now, UpdatedAt: now, RecordVersion: 1}
	createdPlan, err := c.cfg.Ownership.CreateRedistributionPlan(ctx, plan, idempotencyKey)
	if err != nil {
		return nil, nil, err
	}
	batches := make([]core.ShardMovementBatch, 0)
	for _, unit := range units {
		target := selected[unit.key]
		if target == "" {
			continue
		}
		batchID, err := uuid[core.BatchId]("batch-")
		if err != nil {
			return nil, nil, err
		}
		batch := core.ShardMovementBatch{BatchId: batchID, PlanId: planID, FirstShardId: unit.firstShard, ShardCount: unit.shardCount, SourceInstanceId: unit.source, TargetInstanceId: target, AssignmentGeneration: unit.generation, State: core.ShardMovementBatchPlanned, Items: unit.items, CreatedAt: now, UpdatedAt: now, RecordVersion: 1}
		if err := batch.Validate(); err != nil {
			return nil, nil, err
		}
		created, err := c.cfg.Ownership.CreateShardMovementBatch(ctx, batch, idempotencyKey+":"+string(batchID))
		if err != nil {
			return nil, nil, err
		}
		batches = append(batches, *created)
		createdPlan.BatchIds = append(createdPlan.BatchIds, batchID)
		for shard := unit.firstShard; shard < unit.firstShard+unit.shardCount; shard++ {
			assignment := assignmentByShard[shard]
			if _, err := c.cfg.Ownership.CompareAndSwapShardAssignment(ctx, input.NamespaceID, uint32(shard), assignment.RecordVersion, core.Transition{TargetState: string(core.ShardAssignmentRedistributing), Evidence: core.JSONObject{"targetInstanceId": string(target), "activeBatchId": string(batchID)}}); err != nil {
				return nil, nil, err
			}
		}
	}
	if len(batches) != 0 {
		if _, err := c.cfg.Ownership.CompareAndSwapRedistributionPlan(ctx, planID, createdPlan.RecordVersion, core.Transition{TargetState: string(core.RedistributionPlanExecuting), Evidence: core.JSONObject{"batchIds": createdPlan.BatchIds}}); err != nil {
			return nil, nil, err
		}
		createdPlan.State = core.RedistributionPlanExecuting
	}
	createdPlan.BatchIds = append([]core.BatchId(nil), createdPlan.BatchIds...)
	return createdPlan, batches, nil
}

func (c *RedistributionController) ExecutePlan(ctx context.Context, planID core.PlanId) (*core.RedistributionPlan, error) {
	plan, err := c.cfg.Ownership.GetRedistributionPlan(ctx, planID)
	if err != nil {
		return nil, err
	}
	if plan.State == core.RedistributionPlanCompleted {
		return plan, nil
	}
	if c.cfg.Coordinator == nil {
		return nil, core.NewError(core.ErrorCodeMovementBlocked, "controlplane.redistribution.executePlan", "movement coordinator is required", false)
	}
	for _, batchID := range plan.BatchIds {
		coordinator := c.cfg.Coordinator
		if c.cfg.CoordinatorForTarget != nil {
			batch, batchErr := c.cfg.Ownership.GetShardMovementBatch(ctx, batchID)
			if batchErr != nil {
				return nil, batchErr
			}
			coordinator, err = c.cfg.CoordinatorForTarget(batch.TargetInstanceId)
			if err != nil {
				return nil, err
			}
		}
		if _, err := ExecuteShardBatch(ctx, c.cfg.Ownership, coordinator, batchID); err != nil {
			return nil, err
		}
	}
	current, err := c.cfg.Ownership.GetRedistributionPlan(ctx, planID)
	if err != nil {
		return nil, err
	}
	return c.cfg.Ownership.CompareAndSwapRedistributionPlan(ctx, planID, current.RecordVersion, core.Transition{TargetState: string(core.RedistributionPlanCompleted)})
}
