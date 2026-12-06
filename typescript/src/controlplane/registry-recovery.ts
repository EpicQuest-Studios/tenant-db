import { canonicalJson, type JsonObject } from "../core/canonical-json.js";
import { createHash } from "node:crypto";
import { TenantDbError } from "../core/errors.js";
import type { DatabaseId, InstanceId, TenantKey, VirtualShardId } from "../core/ids.js";
import type { AuditSink, OwnershipStore } from "../core/ports.js";
import type { PlacementRecord } from "../core/records.js";
import { epochMillisecondsToTimestamp, type UtcTimestamp } from "../core/timestamps.js";
import { createUuidV7 } from "../core/ids.js";

const opname = "controlplane.registryRebuild";
function err(message: string): TenantDbError { return new TenantDbError("REGISTRY_CONFLICT", { op: opname, backend: "registry", retryable: false, message }); }

/** Durable evidence discovered by scanning instance storage and artifact catalogs. */
export interface RegistryScanObservation {
  readonly databaseId: DatabaseId;
  readonly tenantKey?: TenantKey;
  readonly instanceId: InstanceId;
  readonly storageUri: string;
  readonly ownerEpoch: bigint;
  readonly placementGeneration: bigint;
  readonly shardId?: VirtualShardId;
  readonly schemaFingerprint?: string;
  readonly artifactIds: readonly string[];
  readonly catalogDigest: string;
  readonly evidenceRef: string;
  readonly scannedAt: UtcTimestamp;
}

export interface RegistryScanner {
  scan(): Promise<readonly RegistryScanObservation[]>;
}

export interface RegistryRebuildOptions {
  readonly ownershipStore: OwnershipStore;
  readonly scanner: RegistryScanner;
  readonly auditSink?: AuditSink;
  /** Invoked before registry mutation; implementations must put membership in recovering/uncertain and fail closed. */
  readonly markInstanceRecovering: (instanceId: InstanceId, reason: string) => Promise<void>;
  readonly now?: () => UtcTimestamp;
  readonly id?: () => string;
}

export interface RebuildAction {
  readonly databaseId: DatabaseId;
  readonly kind: "unchanged" | "rebuilt" | "created" | "quarantined-ambiguous";
  readonly ownerEpochBefore?: string;
  readonly ownerEpochAfter?: string;
  readonly placementGenerationAfter?: string;
  readonly evidenceRefs: readonly string[];
  readonly reason?: string;
}

export interface RegistryRebuildReport {
  readonly rebuildId: string;
  readonly startedAt: UtcTimestamp;
  readonly completedAt: UtcTimestamp;
  readonly scannedEvidenceCount: number;
  readonly ambiguousCount: number;
  readonly rebuiltCount: number;
  readonly quarantinedCount: number;
  readonly actions: readonly RebuildAction[];
  readonly conformanceGate: "requires-conformance-recovery-before-resume";
}

function digestObservation(observation: RegistryScanObservation): string {
  return createHash("sha256").update(canonicalJson({
    databaseId: observation.databaseId,
    ...(observation.tenantKey === undefined ? {} : { tenantKey: observation.tenantKey }),
    instanceId: observation.instanceId,
    storageUri: observation.storageUri,
    ownerEpoch: observation.ownerEpoch.toString(),
    placementGeneration: observation.placementGeneration.toString(),
    artifactIds: [...observation.artifactIds].sort(),
    catalogDigest: observation.catalogDigest,
  })).digest("hex");
}

function compareEvidence(a: RegistryScanObservation, b: RegistryScanObservation): number {
  if (a.placementGeneration !== b.placementGeneration) return a.placementGeneration < b.placementGeneration ? -1 : 1;
  if (a.ownerEpoch !== b.ownerEpoch) return a.ownerEpoch < b.ownerEpoch ? -1 : 1;
  return a.scannedAt < b.scannedAt ? -1 : a.scannedAt > b.scannedAt ? 1 : 0;
}

/** Registry rebuild/scanner recovery workflow. It advances epochs above all observed evidence and quarantines ambiguity. */
export class RegistryRecoveryWorkflow {
  private readonly now: () => UtcTimestamp;
  private readonly id: () => string;
  constructor(private readonly options: RegistryRebuildOptions) {
    this.now = options.now ?? (() => epochMillisecondsToTimestamp(Date.now()));
    this.id = options.id ?? createUuidV7;
  }

  private async audit(eventType: string, reason: string, evidenceHash: string): Promise<void> {
    await this.options.auditSink?.append({
      eventId: this.id(), eventType, actorRef: "registry-recovery-workflow", outcome: "success", reason,
      evidenceHash, createdAt: this.now(), privacyClass: "public-operational",
    });
  }

  private group(scan: readonly RegistryScanObservation[]): Map<DatabaseId, RegistryScanObservation[]> {
    const groups = new Map<DatabaseId, RegistryScanObservation[]>();
    for (const observation of scan) {
      const group = groups.get(observation.databaseId) ?? [];
      group.push(observation);
      groups.set(observation.databaseId, group);
    }
    return groups;
  }

  private analyze(group: readonly RegistryScanObservation[]): { ambiguous: boolean; authoritative?: RegistryScanObservation; digests: string[] } {
    const digests = [...new Set(group.map(digestObservation))].sort();
    const sorted = [...group].sort(compareEvidence);
    const newest = sorted[sorted.length - 1];
    if (newest === undefined) return { ambiguous: false, digests };
    const sameGeneration = sorted.filter((candidate) => candidate.placementGeneration === newest.placementGeneration);
    const newestDigest = digestObservation(newest);
    const conflicting = sameGeneration.some((candidate) => digestObservation(candidate) !== newestDigest)
      || sameGeneration.filter((candidate) => candidate.ownerEpoch === newest.ownerEpoch).some((candidate) => candidate.instanceId !== newest.instanceId);
    return { ambiguous: conflicting, authoritative: newest, digests };
  }

  async rebuildRegistry(): Promise<RegistryRebuildReport> {
    const rebuildId = this.id();
    const startedAt = this.now();
    const scan = await this.options.scanner.scan();
    for (const instanceId of new Set(scan.map((observation) => observation.instanceId))) {
      await this.options.markInstanceRecovering(instanceId, `registry rebuild ${rebuildId}`);
    }
    const actions: RebuildAction[] = [];
    let rebuiltCount = 0;
    let quarantinedCount = 0;
    for (const [databaseId, group] of this.group(scan)) {
      const analysis = this.analyze(group);
      const authoritative = analysis.authoritative;
      if (authoritative === undefined) continue;
      const maxObservedEpoch = group.reduce((max, item) => item.ownerEpoch > max ? item.ownerEpoch : max, 0n);
      const maxObservedGeneration = group.reduce((max, item) => item.placementGeneration > max ? item.placementGeneration : max, 0n);
      let placement: PlacementRecord | undefined;
      try { placement = await this.options.ownershipStore.getPlacement(databaseId); } catch { placement = undefined; }
      const safeEpoch = (placement !== undefined && placement.ownerEpoch > maxObservedEpoch ? placement.ownerEpoch : maxObservedEpoch) + 1n;
      const safeGeneration = (placement?.placementGeneration !== undefined && placement.placementGeneration > maxObservedGeneration ? placement.placementGeneration : maxObservedGeneration) + 1n;
      if (analysis.ambiguous) {
        const ambiguityEvidence = {
          kind: "registry-rebuild-ambiguity",
          rebuildId,
          evidenceRefs: group.map((item) => item.evidenceRef),
          observationDigests: analysis.digests,
          requiresOperatorResolution: true,
        } as JsonObject;
        if (placement !== undefined) {
          await this.options.ownershipStore.compareAndSwapPlacement(databaseId, placement.recordVersion, {
            kind: "state-transition", actorRef: "registry-recovery-workflow", reason: `registry rebuild ${rebuildId}`,
            expectedState: placement.state, targetState: "quarantined",
            patch: {
              ownerEpoch: safeEpoch.toString(), placementGeneration: safeGeneration.toString(), dataReadiness: "unknown",
              ownerInstanceId: authoritative.instanceId, storageUri: authoritative.storageUri,
              recoveryEvidence: ambiguityEvidence,
            } as JsonObject,
          });
        } else {
          if (authoritative.shardId === undefined || authoritative.tenantKey === undefined) throw err(`scan evidence for ${databaseId} cannot create quarantined placement without tenant/shard identity`);
          const created = this.now();
          await this.options.ownershipStore.createPlacement({
            databaseId, tenantKey: authoritative.tenantKey, shardId: authoritative.shardId,
            ownerInstanceId: authoritative.instanceId, ownerEpoch: safeEpoch, placementGeneration: safeGeneration, state: "quarantined", dataReadiness: "unknown",
            storageUri: authoritative.storageUri, recoveryEvidence: ambiguityEvidence, updatedAt: created, recordVersion: 1n,
          } as unknown as PlacementRecord, `registry-rebuild:${rebuildId}:${databaseId}`);
        }
        quarantinedCount += 1;
        actions.push({ databaseId, kind: "quarantined-ambiguous", ...(placement === undefined ? {} : { ownerEpochBefore: placement.ownerEpoch.toString() }), ownerEpochAfter: safeEpoch.toString(), placementGenerationAfter: safeGeneration.toString(), evidenceRefs: group.map((item) => item.evidenceRef), reason: "conflicting same-generation evidence requires operator resolution" });
        continue;
      }
      const needsMutation = placement === undefined
        || placement.ownerInstanceId !== authoritative.instanceId
        || placement.storageUri !== authoritative.storageUri
        || placement.ownerEpoch <= maxObservedEpoch;
      if (!needsMutation) {
        actions.push({ databaseId, kind: "unchanged", ownerEpochBefore: placement!.ownerEpoch.toString(), ownerEpochAfter: placement!.ownerEpoch.toString(), evidenceRefs: [authoritative.evidenceRef] });
        continue;
      }
      if (placement === undefined) {
        if (authoritative.shardId === undefined || authoritative.tenantKey === undefined) throw err(`scan evidence for ${databaseId} cannot create placement without tenant/shard identity`);
        const created = this.now();
        await this.options.ownershipStore.createPlacement({
          databaseId, tenantKey: authoritative.tenantKey, shardId: authoritative.shardId,
          ownerInstanceId: authoritative.instanceId, ownerEpoch: safeEpoch, placementGeneration: safeGeneration, state: "quarantined", dataReadiness: "unknown",
          storageUri: authoritative.storageUri, updatedAt: created, recordVersion: 1n,
        } as unknown as PlacementRecord, `registry-rebuild:${rebuildId}:${databaseId}`);
        rebuiltCount += 1;
        actions.push({ databaseId, kind: "created", ownerEpochAfter: safeEpoch.toString(), placementGenerationAfter: safeGeneration.toString(), evidenceRefs: [authoritative.evidenceRef] });
      } else {
        await this.options.ownershipStore.compareAndSwapPlacement(databaseId, placement.recordVersion, {
          kind: "state-transition", actorRef: "registry-recovery-workflow", reason: `registry rebuild ${rebuildId}`,
          expectedState: placement.state, targetState: "quarantined",
          patch: {
            ownerInstanceId: authoritative.instanceId, storageUri: authoritative.storageUri,
            ownerEpoch: safeEpoch.toString(), placementGeneration: safeGeneration.toString(), dataReadiness: "unknown",
          } as JsonObject,
        });
        rebuiltCount += 1;
        actions.push({ databaseId, kind: "rebuilt", ownerEpochBefore: placement.ownerEpoch.toString(), ownerEpochAfter: safeEpoch.toString(), placementGenerationAfter: safeGeneration.toString(), evidenceRefs: [authoritative.evidenceRef] });
      }
    }
    const completedAt = this.now();
    const report: RegistryRebuildReport = {
      rebuildId, startedAt, completedAt, scannedEvidenceCount: scan.length,
      ambiguousCount: quarantinedCount, rebuiltCount, quarantinedCount, actions,
      conformanceGate: "requires-conformance-recovery-before-resume",
    };
    await this.audit("registry.rebuild", `registry rebuild ${rebuildId}`, createHash("sha256").update(canonicalJson(report as unknown as JsonObject)).digest("hex"));
    return report;
  }

  /** Resolve a quarantined ambiguity only by explicit operator selection of one immutable evidence set. */
  async resolveAmbiguity(databaseId: DatabaseId, selectedEvidenceRef: string, operatorRef: string): Promise<PlacementRecord> {
    if (operatorRef.length === 0) throw err("operator resolution requires an operatorRef");
    const scan = (await this.options.scanner.scan()).filter((item) => item.databaseId === databaseId);
    const selected = scan.find((item) => item.evidenceRef === selectedEvidenceRef);
    if (selected === undefined) throw err("selected evidence is not present in the current scan");
    const placement = await this.options.ownershipStore.getPlacement(databaseId);
    const maxObservedEpoch = scan.reduce((max, item) => item.ownerEpoch > max ? item.ownerEpoch : max, placement.ownerEpoch);
    const maxObservedGeneration = scan.reduce((max, item) => item.placementGeneration > max ? item.placementGeneration : max, placement.placementGeneration ?? selected.placementGeneration);
    const updated = await this.options.ownershipStore.compareAndSwapPlacement(databaseId, placement.recordVersion, {
      kind: "state-transition", actorRef: operatorRef, reason: `operator ambiguity resolution ${selectedEvidenceRef}`,
      expectedState: placement.state, targetState: "quarantined",
      patch: {
        ownerInstanceId: selected.instanceId, storageUri: selected.storageUri,
        ownerEpoch: (maxObservedEpoch + 1n).toString(), placementGeneration: (maxObservedGeneration + 1n).toString(), dataReadiness: "unknown",
        recoveryEvidence: { kind: "registry-rebuild-operator-resolution", selectedEvidenceRef, operatorRef } as JsonObject,
      } as JsonObject,
    });
    await this.audit("registry.ambiguity-resolution", `operator selected ${selectedEvidenceRef} for ${databaseId}`, createHash("sha256").update(selectedEvidenceRef).digest("hex"));
    return updated;
  }

  /** Resume a recovered placement only after explicit conformance-recovery evidence; otherwise it remains quarantined. */
  async completeRecovery(databaseId: DatabaseId, conformanceEvidence: JsonObject): Promise<PlacementRecord> {
    if (conformanceEvidence.passed !== true || typeof conformanceEvidence.vectorSet !== "string") {
      throw err("conformance recovery evidence is absent or did not pass; placement remains quarantined");
    }
    const placement = await this.options.ownershipStore.getPlacement(databaseId);
    if (placement.state !== "quarantined") throw err("only quarantined recovered placements may resume through conformance recovery");
    const updated = await this.options.ownershipStore.compareAndSwapPlacement(databaseId, placement.recordVersion, {
      kind: "state-transition", actorRef: "registry-recovery-workflow", reason: `conformance recovery ${String(conformanceEvidence.vectorSet)}`,
      expectedState: "quarantined", targetState: "active",
      patch: { dataReadiness: "local-ready" } as JsonObject,
    });
    await this.audit("registry.recovery-complete", `conformance recovery completed for ${databaseId}`, createHash("sha256").update(canonicalJson(conformanceEvidence)).digest("hex"));
    return updated;
  }
}
