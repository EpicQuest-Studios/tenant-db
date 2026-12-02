import assert from "node:assert/strict";
import test from "node:test";
import { DeterministicBarrier, DeterministicGate, FailureInjector, FakeClock, vectorMatchesSelection } from "../../src/testing/index.js";

test("FakeClock advances without real sleeps and resolves scheduled waits in order", async () => {
  const clock = new FakeClock(100);
  const order: string[] = [];
  const first = clock.wait(10).then(() => order.push("first"));
  const second = clock.wait(10).then(() => order.push("second"));
  assert.equal(clock.pendingWaits(), 2);
  clock.advance(9);
  await Promise.resolve();
  assert.deepEqual(order, []);
  clock.advance(1);
  await Promise.all([first, second]);
  assert.deepEqual(order, ["first", "second"]);
  assert.equal(clock.nowMilliseconds(), 110);
});

test("DeterministicBarrier releases exactly when all parties arrive", async () => {
  const barrier = new DeterministicBarrier(2);
  const arrived: string[] = [];
  const first = barrier.wait().then(() => arrived.push("first"));
  await Promise.resolve();
  assert.equal(barrier.waitingCount, 1);
  const second = barrier.wait().then(() => arrived.push("second"));
  await Promise.all([first, second]);
  assert.deepEqual(arrived.sort(), ["first", "second"]);
  assert.equal(barrier.currentGeneration, 1);
});

test("DeterministicGate controls release explicitly", async () => {
  const gate = new DeterministicGate();
  let released = false;
  const waiting = gate.wait().then(() => { released = true; });
  await Promise.resolve();
  assert.equal(released, false);
  gate.release();
  await waiting;
  assert.equal(released, true);
});

test("FailureInjector uses deterministic count-based rules", () => {
  const injector = new FailureInjector();
  injector.addRule("artifact.write", { times: 1, createError: () => new Error("injected") });
  assert.throws(() => injector.maybeThrow("artifact.write"), /injected/);
  injector.maybeThrow("artifact.write");
  assert.equal(injector.invocationCount("artifact.write"), 2);
});

test("vector applicability selection is explicit and matrix-neutral values apply universally", () => {
  const vector = {
    id: "TDB-CORE0-X-001",
    specRef: "SPEC.md",
    phase: "core-0",
    capability: "x",
    mode: "not-applicable",
    backend: "backend-neutral",
    deploymentProfile: "profile-neutral",
    languages: ["typescript", "go"],
    setup: {},
    operations: [],
    expected: {},
  };
  assert.equal(vectorMatchesSelection(vector, { phase: "core-0", mode: "sqlite-query", backend: "sqlite", deploymentProfile: "kubernetes", language: "typescript" }), true);
  assert.equal(vectorMatchesSelection(vector, { phase: "sqlite-1", language: "typescript" }), false);
  assert.equal(vectorMatchesSelection(vector, { phase: "core-0", language: "typescript", capability: "other" }), false);
  assert.equal(vectorMatchesSelection(vector, { phase: "core-0", language: "java" }), false);
});
