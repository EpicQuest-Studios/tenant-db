# Go SQLite Phase 1 benchmarks

These are measured embedded-SQLite smoke benchmarks, not comparative performance
claims. Run:

```sh
go test ./benchmarks -run '^$' -bench . -benchtime=20x
```

Each measured benchmark emits a line prefixed by `TENANTDB_BENCH_JSON `. That
line is the machine-readable JSON report (schema version, benchmark, iteration
count, Go/OS/arch/CPU metadata, and custom metrics). Current custom metrics
include provisioning p95 latency, first-open p95 latency, and cold
reopen/recovery p95 latency in nanoseconds. The same values are also reported
through `testing.B.ReportMetric` using the same unit names.

Interpret results only together with the hardware, runtime, benchmark input,
and iteration count captured in the JSON envelope.

Consolidated TypeScript and Go measurements, environment metadata, and limitations are in [`../../docs/benchmarks.md`](../../docs/benchmarks.md).
