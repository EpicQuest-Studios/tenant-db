# TypeScript benchmark scaffolding

Phase 0 requires benchmark entry points to exist without making measured performance claims.

Run:

```bash
npm run bench
```

The current harness intentionally prints `unmeasured target / no performance claim yet`. It performs only a deterministic smoke check that compiled core code is importable. Timing, throughput, allocation, and comparison claims are explicitly out of scope until a later phase adds a controlled benchmark methodology.
