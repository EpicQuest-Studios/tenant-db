import type { Clock } from "../core/call-options.js";

interface ScheduledWake {
  readonly sequence: number;
  readonly resolve: () => void;
  remainingMs: number;
  settled: boolean;
}

/** A manually advanced clock. It never uses real timers or sleeps. */
export class FakeClock implements Clock {
  private currentMs: number;
  private sequence = 0;
  private readonly scheduled: ScheduledWake[] = [];

  constructor(startMs = 0) {
    if (!Number.isSafeInteger(startMs)) {
      throw new RangeError("FakeClock start must be a safe integer millisecond value");
    }
    this.currentMs = startMs;
  }

  nowMilliseconds(): number {
    return this.currentMs;
  }

  now(): number {
    return this.currentMs;
  }

  set(milliseconds: number): void {
    if (!Number.isSafeInteger(milliseconds)) {
      throw new RangeError("FakeClock value must be a safe integer millisecond value");
    }
    if (milliseconds < this.currentMs) {
      throw new RangeError("FakeClock cannot move backwards");
    }
    this.advance(milliseconds - this.currentMs);
  }

  advance(milliseconds: number): void {
    if (!Number.isSafeInteger(milliseconds) || milliseconds < 0) {
      throw new RangeError("FakeClock advance must be a non-negative safe integer");
    }
    this.currentMs += milliseconds;
    for (const wake of this.scheduled) {
      if (!wake.settled) {
        wake.remainingMs -= milliseconds;
      }
    }
    const ready = this.scheduled
      .filter((wake) => !wake.settled && wake.remainingMs <= 0)
      .sort((left, right) => left.sequence - right.sequence);
    for (const wake of ready) {
      wake.settled = true;
      wake.resolve();
    }
  }

  wait(milliseconds: number): Promise<void> {
    if (!Number.isSafeInteger(milliseconds) || milliseconds < 0) {
      return Promise.reject(new RangeError("FakeClock wait must be a non-negative safe integer"));
    }
    if (milliseconds === 0) {
      return Promise.resolve();
    }
    return new Promise((resolve) => {
      this.scheduled.push({
        sequence: this.sequence,
        resolve,
        remainingMs: milliseconds,
        settled: false,
      });
      this.sequence += 1;
    });
  }

  pendingWaits(): number {
    return this.scheduled.filter((wake) => !wake.settled).length;
  }
}
