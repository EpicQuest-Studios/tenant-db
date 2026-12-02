/** A deterministic rendezvous barrier for concurrency conformance tests. */
export class DeterministicBarrier {
  private waiting = 0;
  private generation = 0;
  private readonly waiters: Array<() => void> = [];

  constructor(readonly parties: number) {
    if (!Number.isSafeInteger(parties) || parties < 1) {
      throw new RangeError("barrier parties must be a positive integer");
    }
  }

  get currentGeneration(): number {
    return this.generation;
  }

  get waitingCount(): number {
    return this.waiting;
  }

  async wait(): Promise<void> {
    if (this.waiting + 1 > this.parties) {
      throw new Error("more parties arrived at a barrier than were configured");
    }
    this.waiting += 1;
    if (this.waiting === this.parties) {
      this.generation += 1;
      const release = this.waiters.splice(0);
      this.waiting = 0;
      for (const resolve of release) {
        resolve();
      }
      return;
    }
    await new Promise<void>((resolve) => {
      this.waiters.push(resolve);
    });
  }
}

/** A single-use deterministic gate controlled by the test rather than wall-clock time. */
export class DeterministicGate {
  private open = false;
  private readonly waiters: Array<() => void> = [];

  release(): void {
    if (this.open) {
      return;
    }
    this.open = true;
    for (const resolve of this.waiters.splice(0)) {
      resolve();
    }
  }

  async wait(): Promise<void> {
    if (this.open) {
      return;
    }
    await new Promise<void>((resolve) => {
      this.waiters.push(resolve);
    });
  }

  get isOpen(): boolean {
    return this.open;
  }
}
