package placement

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

// ResolverConfig wires the side-effect-free placement resolver. CacheTTL is a
// routing hint only: owner epoch and record version travel with every entry and
// typed owner errors must be used to invalidate it immediately.
type ResolverConfig struct {
	Ownership     core.OwnershipStore
	Tenants       core.TenantDirectory
	Instances     core.InstanceDirectory
	LocalInstance core.InstanceId
	NamespaceID   string
	CacheTTL      time.Duration
	Now           func() time.Time
}

type tenantCacheEntry struct {
	value     core.ResolvedTenant
	version   int64
	expiresAt time.Time
}

type placementCacheEntry struct {
	value     core.ResolvedPlacement
	version   int64
	epoch     int64
	expiresAt time.Time
}

// Resolver implements core.PlacementResolver. It never mutates control-plane
// state as a side effect of routing and fails closed when cached/durable
// evidence is internally inconsistent.
type Resolver struct {
	cfg ResolverConfig

	mu              sync.RWMutex
	tenants         map[core.TenantId]tenantCacheEntry
	placements      map[core.DatabaseId]placementCacheEntry
	namespaces      map[string]core.PlacementNamespace
	namespaceExpiry map[string]time.Time
}

func NewResolver(cfg ResolverConfig) (*Resolver, error) {
	if cfg.Ownership == nil || cfg.Tenants == nil {
		return nil, core.NewError(core.ErrorCodeRegistryUnavailable, "placement.resolver.new", "ownership store and tenant directory are required", false)
	}
	if cfg.LocalInstance == "" {
		return nil, core.NewError(core.ErrorCodeOwnerNotFound, "placement.resolver.new", "local instance identity is required", false)
	}
	if cfg.NamespaceID == "" {
		cfg.NamespaceID = DefaultNamespaceID
	}
	if cfg.CacheTTL == 0 {
		cfg.CacheTTL = 100 * time.Millisecond
	}
	if cfg.CacheTTL < 0 {
		return nil, core.NewError(core.ErrorCodeRegistryConflict, "placement.resolver.new", "cache TTL must not be negative", false)
	}
	if cfg.Now == nil {
		cfg.Now = func() time.Time { return time.Now().UTC() }
	}
	return &Resolver{cfg: cfg, tenants: make(map[core.TenantId]tenantCacheEntry), placements: make(map[core.DatabaseId]placementCacheEntry), namespaces: make(map[string]core.PlacementNamespace), namespaceExpiry: make(map[string]time.Time)}, nil
}

var _ core.PlacementResolver = (*Resolver)(nil)

func (r *Resolver) now() time.Time { return r.cfg.Now().UTC() }

func (r *Resolver) namespace(ctx context.Context, namespaceID string) (*core.PlacementNamespace, error) {
	if namespaceID == "" {
		namespaceID = r.cfg.NamespaceID
	}
	now := r.now()
	r.mu.RLock()
	ns, ok := r.namespaces[namespaceID]
	expiry := r.namespaceExpiry[namespaceID]
	r.mu.RUnlock()
	if ok && now.Before(expiry) {
		copy := ns
		return &copy, nil
	}
	loaded, err := r.cfg.Ownership.GetPlacementNamespace(ctx, namespaceID)
	if err != nil {
		return nil, err
	}
	if err := ValidateNamespace(*loaded); err != nil {
		return nil, core.WrapError(core.ErrorCodeRegistryConflict, "placement.resolver.namespace", "placement namespace is inconsistent", false, err)
	}
	r.mu.Lock()
	r.namespaces[namespaceID] = *loaded
	r.namespaceExpiry[namespaceID] = now.Add(r.cfg.CacheTTL)
	r.mu.Unlock()
	return loaded, nil
}

// ResolveTenant resolves tenant identity and derives the canonical movement
// unit identity. For sqlite-query the physical shard record is authoritative
// for the shared database ID; tenants never carry independent database IDs.
func (r *Resolver) ResolveTenant(ctx context.Context, tenantID core.TenantId) (*core.ResolvedTenant, error) {
	if err := tenantID.Validate(); err != nil {
		return nil, err
	}
	now := r.now()
	r.mu.RLock()
	cached, ok := r.tenants[tenantID]
	r.mu.RUnlock()
	if ok && now.Before(cached.expiresAt) {
		copy := cached.value
		return &copy, nil
	}
	tenant, err := r.cfg.Tenants.GetTenantByID(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	resolved := core.ResolvedTenant{Tenant: *tenant, ShardId: tenant.ShardId, DatabaseId: tenant.DatabaseId, SchemaName: tenant.SchemaName}
	if tenant.Isolation == core.IsolationSQLiteQuery {
		if tenant.ShardId == nil || tenant.PhysicalShardIndex == nil {
			return nil, core.NewError(core.ErrorCodeTenantStateConflict, "placement.resolver.tenant", "sqlite-query tenant lacks shard or physical shard evidence", false)
		}
		namespaceID := r.cfg.NamespaceID
		if tenant.NamespaceId != nil {
			namespaceID = *tenant.NamespaceId
		}
		ns, err := r.namespace(ctx, namespaceID)
		if err != nil {
			return nil, err
		}
		mapping, err := PhysicalShardMapping(*ns, *tenant.ShardId)
		if err != nil {
			return nil, core.WrapError(core.ErrorCodeTenantStateConflict, "placement.resolver.tenant", "sqlite-query tenant shard is outside namespace evidence", false, err)
		}
		if mapping.PhysicalShardIndex != *tenant.PhysicalShardIndex {
			return nil, core.NewError(core.ErrorCodeTenantStateConflict, "placement.resolver.tenant", "sqlite-query tenant physical shard evidence conflicts with canonical hash", false)
		}
		physical, err := r.cfg.Ownership.GetPhysicalShard(ctx, namespaceID, mapping.PhysicalShardIndex)
		if err != nil {
			return nil, err
		}
		if physical.DatabaseId != mapping.DatabaseId || physical.FirstShardId != int(mapping.FirstShardId) || physical.ShardCount != int(mapping.ShardCount) {
			return nil, core.NewError(core.ErrorCodeRegistryConflict, "placement.resolver.tenant", "physical shard record conflicts with canonical mapping", false).WithRecordVersion(physical.RecordVersion)
		}
		resolved.DatabaseId = &physical.DatabaseId
	}
	if tenant.Isolation == core.IsolationSQLiteDatabase && (tenant.DatabaseId == nil || tenant.ShardId == nil) {
		return nil, core.NewError(core.ErrorCodeTenantStateConflict, "placement.resolver.tenant", "sqlite-database tenant lacks database or shard evidence", false)
	}
	if r.cfg.CacheTTL > 0 {
		r.mu.Lock()
		r.tenants[tenantID] = tenantCacheEntry{value: resolved, version: tenant.RecordVersion, expiresAt: now.Add(r.cfg.CacheTTL)}
		r.mu.Unlock()
	}
	return &resolved, nil
}

func placementServableForRouting(p *core.PlacementRecord) bool {
	if p == nil || p.DataReadiness == core.DataReadinessUnknown || p.ActivationBarrierBatchId != nil || p.WriteFenceId != nil {
		return false
	}
	return p.State == core.PlacementActive || (p.State == core.PlacementMovingOut && p.WriteFenceId == nil)
}

// ResolvePlacement resolves exactly one placement authority and decorates it
// with local/forward decision evidence. It is a consistent single-store read;
// no assignment or shard-generation state is merged into serving authority.
func (r *Resolver) ResolvePlacement(ctx context.Context, databaseID core.DatabaseId) (*core.ResolvedPlacement, error) {
	if err := databaseID.Validate(); err != nil {
		return nil, err
	}
	now := r.now()
	r.mu.RLock()
	cached, ok := r.placements[databaseID]
	r.mu.RUnlock()
	if ok && now.Before(cached.expiresAt) {
		copy := cached.value
		return &copy, nil
	}
	placement, err := r.cfg.Ownership.ResolvePlacement(ctx, databaseID)
	if err != nil {
		return nil, err
	}
	resolved := core.ResolvedPlacement{Placement: *placement, RecordVersion: placement.RecordVersion, OwnerEpoch: placement.OwnerEpoch, Decision: core.OwnerDecisionError}
	if placement.OwnerInstanceId == r.cfg.LocalInstance {
		if placementServableForRouting(placement) {
			resolved.Decision = core.OwnerDecisionLocalOwner
		}
	} else if placementServableForRouting(placement) && r.cfg.Instances != nil {
		owner, err := r.cfg.Instances.GetInstance(ctx, placement.OwnerInstanceId)
		if err != nil {
			return nil, err
		}
		resolved.Owner = owner
		if owner.State == core.InstanceActive && owner.Endpoint != nil && *owner.Endpoint != "" {
			resolved.Decision = core.OwnerDecisionForwardOnce
		}
	}
	if r.cfg.CacheTTL > 0 {
		r.mu.Lock()
		r.placements[databaseID] = placementCacheEntry{value: resolved, version: placement.RecordVersion, epoch: placement.OwnerEpoch, expiresAt: now.Add(r.cfg.CacheTTL)}
		r.mu.Unlock()
	}
	return &resolved, nil
}

// Invalidate applies typed invalidation evidence conservatively. Minimum
// versions invalidate only older/equal vulnerable cache entries; terminal
// invalidation always drops the entry because terminal state supersedes every
// earlier serving snapshot.
func (r *Resolver) Invalidate(ctx context.Context, databaseID core.DatabaseId, invalidation core.PlacementInvalidation) error {
	if err := databaseID.Validate(); err != nil {
		return err
	}
	if err := core.ContextError("placement.resolver.invalidate", contextOrBackground(ctx).Err()); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	entry, ok := r.placements[databaseID]
	if !ok {
		return nil
	}
	switch invalidation.Kind {
	case core.InvalidationMinimumRecordVersion:
		if invalidation.MinimumRecordVersion == nil {
			return core.NewError(core.ErrorCodeRegistryConflict, "placement.resolver.invalidate", "minimum record version invalidation lacks a version", false)
		}
		if entry.version < *invalidation.MinimumRecordVersion {
			delete(r.placements, databaseID)
		}
	case core.InvalidationMinimumOwnerEpoch:
		if invalidation.MinimumOwnerEpoch == nil {
			return core.NewError(core.ErrorCodeRegistryConflict, "placement.resolver.invalidate", "minimum owner epoch invalidation lacks an epoch", false)
		}
		if entry.epoch < *invalidation.MinimumOwnerEpoch {
			delete(r.placements, databaseID)
		}
	case core.InvalidationTerminalState:
		delete(r.placements, databaseID)
	default:
		return core.NewError(core.ErrorCodeRegistryConflict, "placement.resolver.invalidate", "unknown placement invalidation kind", false)
	}
	return nil
}

// InvalidateFromError applies newer owner epoch/record-version evidence carried
// by typed owner errors. It returns true when invalidation metadata was present.
func (r *Resolver) InvalidateFromError(ctx context.Context, databaseID core.DatabaseId, err error) (bool, error) {
	var typed *core.Error
	if !errors.As(err, &typed) || typed == nil {
		return false, nil
	}
	invalidated := false
	if typed.OwnerEpoch != nil {
		epoch := *typed.OwnerEpoch + 1
		if err := r.Invalidate(ctx, databaseID, core.PlacementInvalidation{Kind: core.InvalidationMinimumOwnerEpoch, MinimumOwnerEpoch: &epoch}); err != nil {
			return invalidated, err
		}
		invalidated = true
	}
	if typed.RecordVersion != nil {
		version := *typed.RecordVersion + 1
		if err := r.Invalidate(ctx, databaseID, core.PlacementInvalidation{Kind: core.InvalidationMinimumRecordVersion, MinimumRecordVersion: &version}); err != nil {
			return invalidated, err
		}
		invalidated = true
	}
	return invalidated, nil
}

// Forget is an explicit test/recovery hook for dropping all local cached route
// hints. It does not mutate placement state.
func (r *Resolver) Forget() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tenants = make(map[core.TenantId]tenantCacheEntry)
	r.placements = make(map[core.DatabaseId]placementCacheEntry)
	r.namespaces = make(map[string]core.PlacementNamespace)
	r.namespaceExpiry = make(map[string]time.Time)
}

func contextOrBackground(ctx context.Context) context.Context {
	if ctx != nil {
		return ctx
	}
	return context.Background()
}
