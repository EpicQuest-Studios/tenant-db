import { canonicalJson } from "../dist/core/index.js";

const smokeValue = canonicalJson({ phase: "core-0", benchmark: true });
if (smokeValue !== "{\"benchmark\":true,\"phase\":\"core-0\"}") {
  throw new Error(`benchmark scaffold smoke check failed: ${smokeValue}`);
}

console.log("unmeasured target / no performance claim yet");
console.log("benchmark scaffold only: deterministic entry point is wired, but no timing or throughput measurement is reported");
