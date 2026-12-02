package benchmarks

import (
	"encoding/json"
	"fmt"
	"runtime"
	"sort"
	"testing"
	"time"
)

type benchmarkJSONReport struct {
	SchemaVersion int                `json:"schemaVersion"`
	Benchmark     string             `json:"benchmark"`
	Iterations    int                `json:"iterations"`
	GoVersion     string             `json:"goVersion"`
	GOOS          string             `json:"goos"`
	GOARCH        string             `json:"goarch"`
	CPUs          int                `json:"cpus"`
	Metrics       map[string]float64 `json:"metrics"`
	MetricUnits   map[string]string  `json:"metricUnits"`
}

type latencySamples []time.Duration

func (s latencySamples) percentile(p float64) time.Duration {
	if len(s) == 0 {
		return 0
	}
	copyOf := append([]time.Duration(nil), s...)
	sort.Slice(copyOf, func(i, j int) bool { return copyOf[i] < copyOf[j] })
	idx := int((p*float64(len(copyOf)-1) + 0.5))
	return copyOf[idx]
}

// emitBenchmarkJSON emits one machine-readable JSON line with a stable prefix.
// The surrounding go test benchmark output remains human-oriented; automation
// selects lines beginning TENANTDB_BENCH_JSON.
func emitBenchmarkJSON(b *testing.B, metrics map[string]float64, units map[string]string) {
	b.Helper()
	if b.N < 20 {
		return
	}
	report := benchmarkJSONReport{
		SchemaVersion: 1, Benchmark: b.Name(), Iterations: b.N,
		GoVersion: runtime.Version(), GOOS: runtime.GOOS, GOARCH: runtime.GOARCH, CPUs: runtime.NumCPU(),
		Metrics: metrics, MetricUnits: units,
	}
	encoded, err := json.Marshal(report)
	if err != nil {
		b.Fatal(err)
	}
	fmt.Printf("TENANTDB_BENCH_JSON %s\n", encoded)
	for name, value := range metrics {
		unit := units[name]
		if unit != "" {
			b.ReportMetric(value, unit)
		}
	}
}
