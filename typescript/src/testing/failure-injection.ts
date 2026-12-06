import type { CallOptions } from "../core/call-options.js";
import type { TransferTransport, ArtifactWithStream, ArtifactVerificationResult, ArtifactDeletionRequest, ArtifactDeletionReceipt } from "../core/ports.js";
import type { ArtifactLocator, TenantArtifactManifest } from "../core/records.js";
import type { MovementArtifactEvidence, MovementDataPlane } from "../controlplane/movement-controller.js";
import type { JsonObject } from "../core/canonical-json.js";
import type { MovementRecord, PlacementRecord } from "../core/records.js";

export interface FailureInjectionRule {
  /** Number of matching invocations for which the failure is thrown. */
  readonly times: number;
  readonly createError: () => Error;
}

/** Ordered, count-based failure injection. It has no random or time-dependent behavior. */
export class FailureInjector {
  private readonly rules = new Map<string, FailureInjectionRule[]>();
  private readonly invocations = new Map<string, number>();

  addRule(point: string, rule: FailureInjectionRule): void {
    if (!Number.isSafeInteger(rule.times) || rule.times < 1) {
      throw new RangeError("failure injection rule times must be a positive integer");
    }
    const existing = this.rules.get(point) ?? [];
    existing.push(rule);
    this.rules.set(point, existing);
  }

  invocationCount(point: string): number {
    return this.invocations.get(point) ?? 0;
  }

  maybeThrow(point: string): void {
    const count = (this.invocations.get(point) ?? 0) + 1;
    this.invocations.set(point, count);
    const rules = this.rules.get(point) ?? [];
    let remaining = count;
    for (const rule of rules) {
      if (remaining <= rule.times) {
        throw rule.createError();
      }
      remaining -= rule.times;
    }
  }

  wrap<T>(point: string, operation: () => T): T {
    this.maybeThrow(point);
    return operation();
  }
}


export interface MovementDataPlaneFailurePoints {
  readonly prefetchArtifact?: string;
  readonly finalArtifact?: string;
  readonly stageTarget?: string;
  readonly verifyTarget?: string;
  readonly publishTarget?: string;
  readonly cleanupTarget?: string;
  readonly quarantineSourceAfterCommit?: string;
}

export class FailureInjectedMovementDataPlane implements MovementDataPlane {
  constructor(private readonly options: { readonly inner: MovementDataPlane; readonly injector: FailureInjector; readonly points?: MovementDataPlaneFailurePoints }) {}
  private throwAt(point: string | undefined): void { if (point !== undefined) this.options.injector.maybeThrow(point); }
  async createArtifact(movement: MovementRecord, placement: PlacementRecord, coverage: "prefetch-nonauthoritative" | "complete-post-freeze"): Promise<MovementArtifactEvidence> {
    this.throwAt(coverage === "complete-post-freeze" ? this.options.points?.finalArtifact : this.options.points?.prefetchArtifact);
    return this.options.inner.createArtifact(movement, placement, coverage);
  }
  async stageTarget(movement: MovementRecord, artifact: MovementArtifactEvidence): Promise<JsonObject> { this.throwAt(this.options.points?.stageTarget); return this.options.inner.stageTarget(movement, artifact); }
  async verifyTarget(movement: MovementRecord, artifact: MovementArtifactEvidence, staging: JsonObject): Promise<JsonObject> { this.throwAt(this.options.points?.verifyTarget); return this.options.inner.verifyTarget(movement, artifact, staging); }
  async publishTarget(movement: MovementRecord, artifact: MovementArtifactEvidence): Promise<JsonObject> { this.throwAt(this.options.points?.publishTarget); return this.options.inner.publishTarget(movement, artifact); }
  async cleanupTarget(movement: MovementRecord): Promise<void> { this.throwAt(this.options.points?.cleanupTarget); return this.options.inner.cleanupTarget(movement); }
  async quarantineSourceAfterCommit(movement: MovementRecord): Promise<void> { this.throwAt(this.options.points?.quarantineSourceAfterCommit); return this.options.inner.quarantineSourceAfterCommit(movement); }
}

export interface TransferTransportFailurePoints {
  readonly beforePutArtifact?: string;
  readonly afterPutArtifact?: string;
  readonly beforeGetArtifact?: string;
  readonly beforeVerifyArtifact?: string;
  readonly beforeDeleteArtifact?: string;
}

export class FailureInjectedTransferTransport implements TransferTransport {
  constructor(private readonly options: { readonly inner: TransferTransport; readonly injector: FailureInjector; readonly points?: TransferTransportFailurePoints }) {}
  private throwAt(point: string | undefined): void { if (point !== undefined) this.options.injector.maybeThrow(point); }
  async putArtifact(manifest: TenantArtifactManifest, stream: AsyncIterable<Uint8Array>, options?: CallOptions): Promise<ArtifactLocator> {
    this.throwAt(this.options.points?.beforePutArtifact);
    const locator = await this.options.inner.putArtifact(manifest, stream, options);
    this.throwAt(this.options.points?.afterPutArtifact);
    return locator;
  }
  async getArtifact(locator: ArtifactLocator, options?: CallOptions): Promise<ArtifactWithStream> { this.throwAt(this.options.points?.beforeGetArtifact); return this.options.inner.getArtifact(locator, options); }
  async verifyArtifact(locator: ArtifactLocator, expectedManifest: TenantArtifactManifest, options?: CallOptions): Promise<ArtifactVerificationResult> { this.throwAt(this.options.points?.beforeVerifyArtifact); return this.options.inner.verifyArtifact(locator, expectedManifest, options); }
  async deleteArtifact(locator: ArtifactLocator, deletionRequest: ArtifactDeletionRequest, options?: CallOptions): Promise<ArtifactDeletionReceipt> { this.throwAt(this.options.points?.beforeDeleteArtifact); return this.options.inner.deleteArtifact(locator, deletionRequest, options); }
}
