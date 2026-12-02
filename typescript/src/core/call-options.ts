import { TenantDbError } from "./errors.js";
import { parseUuidV7 } from "./ids.js";

export interface Clock {
  nowMilliseconds(): number;
}

export const systemClock: Clock = {
  nowMilliseconds: () => Date.now(),
};

export interface CallOptions {
  /** TypeScript cancellation token. A pre-aborted signal prevents all side effects. */
  readonly signal?: AbortSignal;
  /** Operation-enforced relative timeout in integer milliseconds. */
  readonly deadlineMs?: number;
  readonly operationId?: string;
  readonly traceId?: string;
}

export class CallOptionsValidationError extends Error {
  readonly kind = "invalid-call-options";

  constructor(message: string) {
    super(message);
    this.name = "CallOptionsValidationError";
  }
}

export function validateDeadlineMilliseconds(value: number): number {
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new CallOptionsValidationError("deadlineMs must be a non-negative safe integer duration in milliseconds");
  }
  return value;
}

export function validateOperationId(value: string): string {
  try {
    return parseUuidV7<string>(value, "operationId");
  } catch {
    throw new CallOptionsValidationError("operationId must be lowercase canonical UUIDv7 text when present");
  }
}

export function throwIfCancelled(options: CallOptions | undefined, op: string): void {
  if (options?.signal?.aborted === true) {
    throw new TenantDbError("CANCELLED", {
      op,
      retryable: false,
      message: "operation was cancelled before or during execution",
    });
  }
}

export function assertOperationCanStart(options: CallOptions | undefined, op: string): void {
  throwIfCancelled(options, op);
  if (options?.operationId !== undefined) {
    validateOperationId(options.operationId);
  }
  if (options?.deadlineMs !== undefined) {
    validateDeadlineMilliseconds(options.deadlineMs);
    if (options.deadlineMs === 0) {
      throw new TenantDbError("DEADLINE_EXCEEDED", {
        op,
        retryable: false,
        message: "operation-enforced deadline expired before start",
      });
    }
  }
}

export class OperationDeadline {
  readonly durationMs: number;
  readonly startedAtMs: number;
  readonly expiresAtMs: number;
  private readonly clock: Clock;

  constructor(durationMs: number, clock: Clock = systemClock) {
    this.durationMs = validateDeadlineMilliseconds(durationMs);
    this.clock = clock;
    this.startedAtMs = clock.nowMilliseconds();
    this.expiresAtMs = this.startedAtMs + durationMs;
  }

  remainingMilliseconds(): number {
    return Math.max(0, this.expiresAtMs - this.clock.nowMilliseconds());
  }

  expired(): boolean {
    return this.clock.nowMilliseconds() >= this.expiresAtMs;
  }

  check(op: string): void {
    if (this.expired()) {
      throw new TenantDbError("DEADLINE_EXCEEDED", {
        op,
        retryable: false,
        message: "operation-enforced deadline expired",
      });
    }
  }
}

export function createOperationDeadline(
  options: CallOptions | undefined,
  clock: Clock = systemClock,
): OperationDeadline | undefined {
  if (options?.deadlineMs === undefined) {
    return undefined;
  }
  return new OperationDeadline(options.deadlineMs, clock);
}

export function checkInvocation(options: CallOptions | undefined, op: string, deadline?: OperationDeadline): void {
  throwIfCancelled(options, op);
  deadline?.check(op);
}

export interface PageRequest {
  readonly cursor?: string;
  readonly limit?: number;
}

export interface NormalizedPageRequest {
  readonly cursor?: string;
  readonly limit: number;
}

export interface Page<T> {
  readonly items: readonly T[];
  readonly nextCursor?: string;
}

export const DEFAULT_PAGE_LIMIT = 100;
export const MAX_PAGE_LIMIT = 500;

export function normalizePageRequest(request: PageRequest | undefined): NormalizedPageRequest {
  const limit = request?.limit ?? DEFAULT_PAGE_LIMIT;
  if (!Number.isSafeInteger(limit) || limit < 1 || limit > MAX_PAGE_LIMIT) {
    throw new CallOptionsValidationError("page limit must be an integer in [1,500]");
  }
  if (request?.cursor !== undefined && request.cursor.length === 0) {
    throw new CallOptionsValidationError("page cursor must be non-empty when present");
  }
  return {
    ...(request?.cursor === undefined ? {} : { cursor: request.cursor }),
    limit,
  };
}
