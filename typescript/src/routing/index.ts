import { createHmac, timingSafeEqual } from "node:crypto";
import type { CallOptions } from "../core/call-options.js";
import { canonicalJson, type JsonObject } from "../core/canonical-json.js";
import { TenantDbError, type ErrorCode } from "../core/errors.js";
import { assertOwnerEpoch } from "../core/lifecycle-validation.js";
import type { ForwardingAdapter, ForwardingBinding, ForwardingRequest, ForwardingResponse, PlacementResolver, RequestMeta, ResolvedPlacement, RouteDecision, Router, TenantContext } from "../core/ports.js";

/** Narrow local route decision vocabulary used by applications composing routing in-process. */
export type LocalRouteDecision =
  | { readonly kind: "local"; readonly placement: ResolvedPlacement }
  | { readonly kind: "forward"; readonly placement: ResolvedPlacement; readonly endpoint: string }
  | { readonly kind: "unavailable"; readonly errorCode: ErrorCode; readonly retryable: boolean };

export interface OwnershipRouterOptions {
  readonly resolver: PlacementResolver;
  readonly forwardingSecret?: Uint8Array | string;
}

function unavailable(code: ErrorCode, retryable: boolean): LocalRouteDecision { return { kind: "unavailable", errorCode: code, retryable }; }
function decisionError(decision: LocalRouteDecision): Extract<RouteDecision, { kind: "error" }> {
  if (decision.kind !== "unavailable") throw new TypeError("decision is available");
  return { kind: "error", errorCode: decision.errorCode, retryable: decision.retryable };
}

export function evaluateLocalRoute(placement: ResolvedPlacement, tenantContext: TenantContext, requestMeta: RequestMeta): LocalRouteDecision {
  if (tenantContext.databaseId !== undefined && tenantContext.databaseId !== placement.databaseId) return unavailable("OWNER_MOVED", false);
  if (placement.activationBarrierBatchId !== undefined) return unavailable("PROVISIONING_BLOCKED", true);
  if (placement.dataReadiness === "unknown") return unavailable("RESTORE_FAILED", false);
  if (placement.placementState === "quiesced" || placement.placementState === "fenced" || placement.placementState === "deleting") return unavailable("OWNER_FENCED", false);
  if (!["active", "moving-out", "inactive"].includes(placement.placementState)) return unavailable("MOVEMENT_BLOCKED", true);
  if (placement.location === "local") return { kind: "local", placement };
  if (requestMeta.forwarded === true) return unavailable("OWNER_MOVED", false);
  if (placement.endpoint === undefined || placement.endpoint.length === 0) return unavailable("OWNER_NOT_FOUND", true);
  return { kind: "forward", placement, endpoint: placement.endpoint };
}

function secretBytes(secret: Uint8Array | string): Uint8Array {
  const bytes = typeof secret === "string" ? new TextEncoder().encode(secret) : secret;
  if (bytes.length < 16) {
    throw new TenantDbError("TENANT_UNAUTHORIZED", { op: "forwarding.secret", retryable: false, message: "internal forwarding authentication secret must be at least 16 bytes" });
  }
  return bytes;
}

function forwardingPayload(requestMeta: RequestMeta, binding: ForwardingBinding): JsonObject {
  return {
    version: 1,
    tenantKey: binding.tenantContext?.tenantKey ?? "",
    targetEndpoint: binding.targetEndpoint ?? "",
    requestId: requestMeta.requestId,
    channel: requestMeta.channel,
    metadata: (requestMeta.metadata ?? null) as never,
  } as unknown as JsonObject;
}

function forwardingSignature(secret: Uint8Array | string, requestMeta: RequestMeta, binding: ForwardingBinding): string {
  return createHmac("sha256", secretBytes(secret))
    .update("tenant-db-forward-v1\0", "utf8")
    .update(canonicalJson(forwardingPayload(requestMeta, binding)), "utf8")
    .digest("hex");
}

function signatureEqual(actualHex: string, expectedHex: string): boolean {
  if (!/^[0-9a-f]{64}$/.test(actualHex) || !/^[0-9a-f]{64}$/.test(expectedHex)) return false;
  return timingSafeEqual(Buffer.from(actualHex, "hex"), Buffer.from(expectedHex, "hex"));
}

/** Router primitives. Routing is fail-closed and never mutates placement authority. */
export class OwnershipRouter implements Router {
  constructor(private readonly options: OwnershipRouterOptions) {
    if (options.forwardingSecret !== undefined) secretBytes(options.forwardingSecret);
  }

  async routeRequest(tenantContext: TenantContext, requestMeta: RequestMeta, options?: CallOptions): Promise<RouteDecision> {
    if (tenantContext.databaseId === undefined) return { kind: "control-plane-only" };
    try {
      const resolved = await this.options.resolver.resolveTenant(tenantContext.tenantId, options);
      if (resolved.tenantKey !== tenantContext.tenantKey) return { kind: "error", errorCode: "TENANT_UNAUTHORIZED", retryable: false };
      if (resolved.placement === undefined) return { kind: "control-plane-only" };
      const local = evaluateLocalRoute(resolved.placement, tenantContext, requestMeta);
      if (local.kind === "local") return { kind: "local-owner", placement: local.placement };
      if (local.kind === "forward") return { kind: "forward-once", placement: local.placement, endpoint: local.endpoint };
      return decisionError(local);
    } catch (error) {
      if (error instanceof TenantDbError) return { kind: "error", errorCode: error.code, retryable: error.retryable };
      throw error;
    }
  }

  async validateOwner(tenantContext: TenantContext, presentedOwnerEpoch: bigint, options?: CallOptions): Promise<void> {
    if (tenantContext.databaseId === undefined) throw new TenantDbError("TENANT_CONTEXT_MISSING", { op: "routing.validateOwner", retryable: false, message: "tenant context has no database placement" });
    const placement = await this.options.resolver.resolvePlacement(tenantContext.databaseId, options);
    assertOwnerEpoch({ ownerEpoch: placement.ownerEpoch, recordVersion: placement.recordVersion } as never, presentedOwnerEpoch, "routing.validateOwner");
  }

  markForwarded(requestMeta: RequestMeta, binding: ForwardingBinding = {}): RequestMeta {
    if (requestMeta.forwarded === true) return requestMeta;
    if (this.options.forwardingSecret === undefined) throw new TenantDbError("TENANT_UNAUTHORIZED", { op: "routing.markForwarded", retryable: false, message: "internal forwarding authentication secret is required" });
    const signature = forwardingSignature(this.options.forwardingSecret, requestMeta, binding);
    return {
      ...requestMeta,
      forwarded: true,
      forwardingEvidence: {
        algorithm: "tenant-db-forwarding-hmac-sha256-v1",
        signature,
        tenantBound: binding.tenantContext !== undefined,
        endpointBound: binding.targetEndpoint !== undefined,
      },
    };
  }

  markForwardedForRequest(tenantContext: TenantContext, targetEndpoint: string, requestMeta: RequestMeta): RequestMeta {
    return this.markForwarded(requestMeta, { tenantContext, targetEndpoint });
  }

  routeLocal(placement: ResolvedPlacement, tenantContext: TenantContext, requestMeta: RequestMeta): LocalRouteDecision {
    return evaluateLocalRoute(placement, tenantContext, requestMeta);
  }
}

export type InProcessForwardingHandler = (request: ForwardingRequest) => Promise<ForwardingResponse>;
export interface InProcessForwardingAdapterOptions {
  readonly handlers: Readonly<Record<string, InProcessForwardingHandler>>;
  /** Required deployment/application internal authentication hook. It is additional to, never a substitute for, marker validation. */
  readonly authenticate: (request: ForwardingRequest) => void | Promise<void>;
  readonly forwardingSecret: Uint8Array | string;
  /** Compatibility escape hatch for markers minted before tenant/endpoint binding existed. Secure default is false. */
  readonly allowLegacyUnboundMarkers?: boolean;
  readonly maxReplayCacheEntries?: number;
}

function cancellationPromise(signal: AbortSignal | undefined): Promise<never> | undefined {
  if (signal === undefined) return undefined;
  return new Promise((_, reject) => {
    if (signal.aborted) reject(new TenantDbError("CANCELLED", { op: "forwarding.forwardOnce", retryable: false, message: "forwarding was cancelled" }));
    signal.addEventListener("abort", () => reject(new TenantDbError("CANCELLED", { op: "forwarding.forwardOnce", retryable: false, message: "forwarding was cancelled" })), { once: true });
  });
}

function unauthorized(op: string, message: string): TenantDbError {
  return new TenantDbError("TENANT_UNAUTHORIZED", { op, retryable: false, message });
}

/** Narrow in-process reference ForwardingAdapter: streaming, cancellation-propagating, no retries. */
export class InProcessForwardingAdapter implements ForwardingAdapter {
  private readonly consumedForwardingMarkers = new Set<string>();
  private readonly replayCacheLimit: number;
  constructor(private readonly options: InProcessForwardingAdapterOptions) {
    secretBytes(options.forwardingSecret);
    this.replayCacheLimit = Math.max(1, options.maxReplayCacheEntries ?? 65_536);
  }

  private validateMarker(request: ForwardingRequest, op: string): void {
    const evidence = request.requestMeta.forwardingEvidence as JsonObject | undefined;
    if (evidence?.algorithm !== "tenant-db-forwarding-hmac-sha256-v1" || typeof evidence.signature !== "string") {
      throw unauthorized(op, "forwarding marker is missing tamper-evident authentication evidence");
    }
    const bound = { tenantContext: request.tenantContext, targetEndpoint: request.targetEndpoint };
    const expectedBound = forwardingSignature(this.options.forwardingSecret, request.requestMeta, bound);
    if (evidence.tenantBound === true && evidence.endpointBound === true && signatureEqual(evidence.signature, expectedBound)) return;
    if (this.options.allowLegacyUnboundMarkers === true && evidence.tenantBound !== true && evidence.endpointBound !== true) {
      const expectedLegacy = forwardingSignature(this.options.forwardingSecret, request.requestMeta, {});
      if (signatureEqual(evidence.signature, expectedLegacy)) return;
    }
    throw unauthorized(op, "forwarding marker authentication evidence is invalid or insufficiently bound");
  }

  private consumeMarker(request: ForwardingRequest, op: string): void {
    const evidence = request.requestMeta.forwardingEvidence as JsonObject;
    const markerKey = `${request.targetEndpoint}\0${String(evidence.signature)}`;
    if (this.consumedForwardingMarkers.has(markerKey)) {
      throw new TenantDbError("OWNER_MOVED", { op, retryable: false, message: "forwarding marker has already been consumed" });
    }
    if (this.consumedForwardingMarkers.size >= this.replayCacheLimit) {
      const oldest = this.consumedForwardingMarkers.values().next().value;
      if (oldest !== undefined) this.consumedForwardingMarkers.delete(oldest);
    }
    this.consumedForwardingMarkers.add(markerKey);
  }

  async forwardOnce(request: ForwardingRequest, options?: CallOptions): Promise<ForwardingResponse> {
    const op = "forwarding.forwardOnce";
    if (request.requestMeta.forwarded !== true) {
      throw new TenantDbError("OWNER_MOVED", { op, retryable: false, message: "forwarding request lacks the explicit at-most-once forwarding marker" });
    }
    const handler = this.options.handlers[request.targetEndpoint];
    if (handler === undefined) throw new TenantDbError("OWNER_NOT_FOUND", { op, retryable: false, message: "target endpoint is not registered in this in-process composition" });
    this.validateMarker(request, op);
    this.consumeMarker(request, op);
    await this.options.authenticate(request);
    const run = handler(request);
    const cancellation = cancellationPromise(options?.signal);
    return cancellation === undefined ? await run : await Promise.race([run, cancellation]);
  }
}

export const ROUTING_MODULE = "routing" as const;
