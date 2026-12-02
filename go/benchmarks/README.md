# Go benchmark scaffolding

This package intentionally contains **unmeasured targets** for Phase 0. Every
benchmark is deterministic scaffolding and currently skips before taking a
measurement with:

> unmeasured target / no performance claim yet

The purpose of the package is to reserve stable benchmark names and a CI gate so
future phases can implement measurements without changing command lines or
naming conventions. No throughput, latency, allocation, memory, or comparative
performance claim is made by Phase 0.

## Reserved deterministic workloads

- canonical JSON encode/decode of a deterministic 1 MiB object;
- `tdba1` streaming write/read of a deterministic 1 GiB payload;
- AES-256-GCM streaming encryption/decryption of a deterministic 1 GiB payload;
- zstd streaming compression/decompression of a deterministic 1 GiB payload;
- SHA-256 streaming digest of a deterministic 1 GiB payload.

Run the scaffolding compile/skip gate with:

```sh
go test ./benchmarks -run '^$' -bench . -benchtime=1x
```

Because every benchmark calls `Skip`, the output is not a performance result and
must not be cited as one. Future measured implementations must state hardware,
Go version, input shape, checksum correctness validation, warm-up methodology,
and comparison baseline before making any claim.
