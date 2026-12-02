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
