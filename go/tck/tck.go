// Package tck provides the Go conformance-vector runner and deterministic
// concurrency/time/failure-injection hooks. It may depend on implementation
// packages for testing; production packages must never depend on tck.
package tck

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

// Vector is the runner's Phase 0 vector envelope. The shared schema is still
// being merged; parsing intentionally accepts applicability either flattened or
// nested while preserving stable id/operation/input/expect semantics.
type Vector struct {
	ID                string         `json:"id"`
	Version           int            `json:"version,omitempty"`
	Capability        string         `json:"capability,omitempty"`
	Mode              string         `json:"mode,omitempty"`
	Backend           string         `json:"backend,omitempty"`
	DeploymentProfile string         `json:"deploymentProfile,omitempty"`
	Languages         []string       `json:"languages,omitempty"`
	Operation         string         `json:"operation"`
	Input             map[string]any `json:"input,omitempty"`
	Expect            map[string]any `json:"expect,omitempty"`
	Metadata          map[string]any `json:"metadata,omitempty"`
}

// VectorEvaluator executes one vector and returns a canonicalizable actual outcome.
type VectorEvaluator interface {
	Evaluate(ctx context.Context, vector Vector) (any, error)
}

// EvaluatorFunc adapts a function to VectorEvaluator.
type EvaluatorFunc func(context.Context, Vector) (any, error)

func (f EvaluatorFunc) Evaluate(ctx context.Context, vector Vector) (any, error) {
	return f(ctx, vector)
}

// FakeClock is deterministic, mutex-protected test time. It never advances by itself.
type FakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func NewFakeClock(start time.Time) *FakeClock {
	return &FakeClock{now: start}
}

func (c *FakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *FakeClock) Set(now time.Time) {
	c.mu.Lock()
	c.now = now
	c.mu.Unlock()
}

func (c *FakeClock) Advance(delta time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(delta)
	return c.now
}

type barrierState struct {
	required int
	arrived  int
	ready    chan struct{}
}

// BarrierSet provides deterministic rendezvous barriers. Tests configure the
// exact party count; Wait never uses sleeps or wall-clock polling.
type BarrierSet struct {
	mu       sync.Mutex
	barriers map[string]*barrierState
}

func NewBarrierSet(parties map[string]int) *BarrierSet {
	set := &BarrierSet{barriers: make(map[string]*barrierState, len(parties))}
	for name, count := range parties {
		if count > 0 {
			set.barriers[name] = &barrierState{required: count, ready: make(chan struct{})}
		}
	}
	return set
}

// Wait blocks until all configured parties arrive. The returned index is the
// deterministic arrival order for this generation. Waiting for an unconfigured
// barrier is a no-op so optional vector barriers can be absent in unit tests.
func (s *BarrierSet) Wait(ctx context.Context, name string) (int, error) {
	if s == nil {
		return 0, nil
	}
	s.mu.Lock()
	state := s.barriers[name]
	if state == nil {
		s.mu.Unlock()
		return 0, nil
	}
	state.arrived++
	index := state.arrived
	ready := state.ready
	if state.arrived == state.required {
		close(ready)
		state.arrived = 0
		state.ready = make(chan struct{})
		s.mu.Unlock()
		return index, nil
	}
	s.mu.Unlock()

	select {
	case <-ready:
		return index, nil
	case <-ctx.Done():
		// If the release raced with cancellation, the waiter is already released.
		select {
		case <-ready:
			return index, nil
		default:
		}
		// Otherwise withdraw this arrival so the remaining parties are not
		// deadlocked by a caller that will never arrive again.
		s.mu.Lock()
		if state.ready == ready && state.arrived > 0 {
			state.arrived--
		}
		s.mu.Unlock()
		return 0, core.ContextError("tck.barrier.wait", ctx.Err())
	}
}

// FailureRule describes deterministic failure injection. Times is the number of
// matching injections that fail; negative means forever.
type FailureRule struct {
	Point string
	Err   error
	Times int
}

// FailureInjector is mutex-protected and deterministic: exact rules are checked
// before prefix rules ending in '*', and every point consumes at most one rule.
type FailureInjector struct {
	mu    sync.Mutex
	rules []FailureRule
}

func NewFailureInjector(rules ...FailureRule) *FailureInjector {
	copied := append([]FailureRule(nil), rules...)
	return &FailureInjector{rules: copied}
}

func (f *FailureInjector) Inject(point string) error {
	if f == nil {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	// Exact rules have precedence over prefix wildcards regardless of
	// registration order; within each class registration order is stable.
	for pass := 0; pass < 2; pass++ {
		for i := range f.rules {
			rule := &f.rules[i]
			if rule.Times == 0 || rule.Err == nil {
				continue
			}
			wildcard := strings.HasSuffix(rule.Point, "*")
			matched := false
			if pass == 0 && !wildcard {
				matched = rule.Point == point
			} else if pass == 1 && wildcard {
				matched = strings.HasPrefix(point, strings.TrimSuffix(rule.Point, "*"))
			}
			if !matched {
				continue
			}
			if rule.Times > 0 {
				rule.Times--
			}
			return rule.Err
		}
	}
	return nil
}

// RunOptions configures vector execution.
type RunOptions struct {
	Evaluator VectorEvaluator
	Clock     *FakeClock
	Barriers  *BarrierSet
	Failures  *FailureInjector
	Language  string
}

type OutcomeStatus string

const (
	OutcomePass OutcomeStatus = "pass"
	OutcomeFail OutcomeStatus = "fail"
	OutcomeSkip OutcomeStatus = "skip"
)

// VectorResult is the machine-readable outcome for one vector.
type VectorResult struct {
	ID            string        `json:"id"`
	Operation     string        `json:"operation"`
	Status        OutcomeStatus `json:"status"`
	Actual        any           `json:"actual,omitempty"`
	Expected      any           `json:"expected,omitempty"`
	Error         string        `json:"error,omitempty"`
	ErrorCode     string        `json:"errorCode,omitempty"`
	DurationNanos int64         `json:"durationNanos"`
	File          string        `json:"file,omitempty"`
}

// Report is the machine-readable core-0 conformance report.
type Report struct {
	Language string         `json:"language"`
	Suite    string         `json:"suite"`
	Total    int            `json:"total"`
	Passed   int            `json:"passed"`
	Failed   int            `json:"failed"`
	Skipped  int            `json:"skipped"`
	Results  []VectorResult `json:"results"`
}

func (r *Report) add(result VectorResult) {
	r.Total++
	switch result.Status {
	case OutcomePass:
		r.Passed++
	case OutcomeFail:
		r.Failed++
	case OutcomeSkip:
		r.Skipped++
	}
	r.Results = append(r.Results, result)
}

// RunCore0Vectors loads and executes core-0 vectors from dir. JSON files may
// contain one vector, an array, or {"vectors": [...]}; JSONL files contain one
// vector per non-empty line. Unsupported/unsuitable vectors are explicit skips;
// evaluator mismatches are deterministic failures.
func RunCore0Vectors(ctx context.Context, dir string, options RunOptions) (*Report, error) {
	if options.Language == "" {
		options.Language = "go"
	}
	if options.Evaluator == nil {
		options.Evaluator = CoreVectorEvaluator{}
	}
	if options.Clock == nil {
		options.Clock = NewFakeClock(time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC))
	}
	vectors, err := LoadVectors(dir)
	if err != nil {
		return nil, err
	}
	report := &Report{Language: options.Language, Suite: "core-0", Results: make([]VectorResult, 0, len(vectors))}
	for _, item := range vectors {
		result := VectorResult{ID: item.Vector.ID, Operation: item.Vector.Operation, File: item.File}
		if !appliesToGoCore0(item.Vector) {
			result.Status = OutcomeSkip
			result.Error = "vector applicability does not include go/core-0"
			report.add(result)
			continue
		}
		start := options.Clock.Now()
		if err := inject(options.Failures, "vector/"+item.Vector.ID+"/before"); err != nil {
			result.Status = OutcomeFail
			result.Error = err.Error()
			report.add(result)
			continue
		}
		if _, err := waitBarrier(ctx, options.Barriers, "vector/"+item.Vector.ID); err != nil {
			result.Status = OutcomeFail
			result.Error = err.Error()
			report.add(result)
			continue
		}
		actual, evalErr := options.Evaluator.Evaluate(ctx, item.Vector)
		if err := inject(options.Failures, "vector/"+item.Vector.ID+"/after"); err != nil && evalErr == nil {
			evalErr = err
		}
		pass, expectation := compareExpectation(item.Vector, actual, evalErr)
		result.DurationNanos = options.Clock.Now().Sub(start).Nanoseconds()
		result.Actual = canonicalOutcomeValue(actual)
		result.Expected = expectation
		if pass {
			result.Status = OutcomePass
		} else {
			result.Status = OutcomeFail
			if evalErr != nil {
				result.Error = evalErr.Error()
				if code, ok := core.CodeOf(evalErr); ok {
					result.ErrorCode = string(code)
				}
			} else {
				result.Error = "actual outcome does not match expectation"
			}
		}
		report.add(result)
	}
	return report, nil
}

func inject(injector *FailureInjector, point string) error {
	if injector == nil {
		return nil
	}
	return injector.Inject(point)
}

func waitBarrier(ctx context.Context, barriers *BarrierSet, point string) (int, error) {
	if barriers == nil {
		return 0, nil
	}
	return barriers.Wait(ctx, point)
}

// LoadedVector records source provenance while keeping Vector wire-shaped.
type LoadedVector struct {
	Vector Vector
	File   string
}

// LoadVectors loads deterministic sorted *.json and *.jsonl files from dir.
func LoadVectors(dir string) ([]LoadedVector, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	files := make([]string, 0)
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasSuffix(name, ".json") || strings.HasSuffix(name, ".jsonl") {
			files = append(files, filepath.Join(dir, name))
		}
	}
	sort.Strings(files)
	out := make([]LoadedVector, 0)
	for _, file := range files {
		loaded, err := loadVectorFile(file)
		if err != nil {
			return nil, err
		}
		out = append(out, loaded...)
	}
	return out, nil
}

func loadVectorFile(file string) ([]LoadedVector, error) {
	data, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	if strings.HasSuffix(file, ".jsonl") {
		return loadVectorJSONL(file, data)
	}
	// Canonicalize first to reject duplicate keys and malformed JSON before the
	// schema-tolerant decoding needed while the shared schema is finalized.
	if _, err := core.CanonicalizeJSON(bytes.TrimSpace(data)); err != nil {
		return nil, fmt.Errorf("%s: %w", file, err)
	}
	var raw any
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := dec.Decode(&raw); err != nil {
		return nil, fmt.Errorf("%s: %w", file, err)
	}
	vectors, err := vectorsFromRaw(raw)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", file, err)
	}
	out := make([]LoadedVector, len(vectors))
	for i := range vectors {
		out[i] = LoadedVector{Vector: vectors[i], File: file}
	}
	return out, nil
}

func loadVectorJSONL(file string, data []byte) ([]LoadedVector, error) {
	lines := bytes.Split(data, []byte{'\n'})
	out := make([]LoadedVector, 0, len(lines))
	for i, line := range lines {
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			continue
		}
		if _, err := core.CanonicalizeJSON(line); err != nil {
			return nil, fmt.Errorf("%s:%d: %w", file, i+1, err)
		}
		var raw any
		dec := json.NewDecoder(bytes.NewReader(line))
		dec.UseNumber()
		if err := dec.Decode(&raw); err != nil {
			return nil, fmt.Errorf("%s:%d: %w", file, i+1, err)
		}
		vectors, err := vectorsFromRaw(raw)
		if err != nil {
			return nil, fmt.Errorf("%s:%d: %w", file, i+1, err)
		}
		for _, vector := range vectors {
			out = append(out, LoadedVector{Vector: vector, File: fmt.Sprintf("%s:%d", file, i+1)})
		}
	}
	return out, nil
}

func vectorsFromRaw(raw any) ([]Vector, error) {
	if arr, ok := raw.([]any); ok {
		out := make([]Vector, 0, len(arr))
		for _, item := range arr {
			v, err := vectorFromRaw(item)
			if err != nil {
				return nil, err
			}
			out = append(out, v)
		}
		return out, nil
	}
	obj, ok := raw.(map[string]any)
	if !ok {
		return nil, errors.New("vector JSON must be an object or array")
	}
	if nested, exists := obj["vectors"]; exists {
		return vectorsFromRaw(nested)
	}
	v, err := vectorFromRaw(obj)
	if err != nil {
		return nil, err
	}
	return []Vector{v}, nil
}

func vectorFromRaw(raw any) (Vector, error) {
	obj, ok := raw.(map[string]any)
	if !ok {
		return Vector{}, errors.New("vector entry must be an object")
	}
	v := Vector{
		ID:        stringValue(firstPresent(obj, "id", "stableId", "name")),
		Operation: stringValue(firstPresent(obj, "operation", "op", "kind")),
		Version:   intValue(firstPresent(obj, "version")),
	}
	v.Capability = stringValue(firstPresent(obj, "capability"))
	v.Mode = stringValue(firstPresent(obj, "mode"))
	v.Backend = stringValue(firstPresent(obj, "backend"))
	v.DeploymentProfile = stringValue(firstPresent(obj, "deploymentProfile", "profile"))
	if arr, ok := firstPresent(obj, "languages").([]any); ok {
		for _, item := range arr {
			v.Languages = append(v.Languages, stringValue(item))
		}
	}
	if input, ok := firstPresent(obj, "input").(map[string]any); ok {
		v.Input = input
	} else {
		v.Input = map[string]any{}
	}
	if expect, ok := firstPresent(obj, "expect").(map[string]any); ok {
		v.Expect = expect
	} else if expect, ok := firstPresent(obj, "expected").(map[string]any); ok {
		v.Expect = expect
	} else {
		v.Expect = map[string]any{}
	}
	if metadata, ok := firstPresent(obj, "metadata").(map[string]any); ok {
		v.Metadata = metadata
	}
	if app, ok := firstPresent(obj, "applicability").(map[string]any); ok {
		if v.Capability == "" {
			v.Capability = stringValue(firstPresent(app, "capability"))
		}
		if v.Mode == "" {
			v.Mode = stringValue(firstPresent(app, "mode"))
		}
		if v.Backend == "" {
			v.Backend = stringValue(firstPresent(app, "backend"))
		}
		if v.DeploymentProfile == "" {
			v.DeploymentProfile = stringValue(firstPresent(app, "deploymentProfile", "profile"))
		}
		if len(v.Languages) == 0 {
			switch languages := firstPresent(app, "languages", "language").(type) {
			case []any:
				for _, item := range languages {
					v.Languages = append(v.Languages, stringValue(item))
				}
			case string:
				v.Languages = []string{languages}
			}
		}
	}
	if capabilities, ok := firstPresent(obj, "capabilities").([]any); ok && v.Capability == "" {
		parts := make([]string, 0, len(capabilities))
		for _, item := range capabilities {
			parts = append(parts, stringValue(item))
		}
		v.Capability = strings.Join(parts, ",")
	}
	if v.ID == "" {
		return Vector{}, errors.New("vector missing stable id")
	}
	if v.Operation == "" {
		return Vector{}, fmt.Errorf("vector %s missing operation", v.ID)
	}
	return v, nil
}

func firstPresent(obj map[string]any, keys ...string) any {
	for _, key := range keys {
		if value, ok := obj[key]; ok {
			return value
		}
	}
	return nil
}

func stringValue(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

func intValue(v any) int {
	switch n := v.(type) {
	case json.Number:
		i, _ := n.Int64()
		return int(i)
	case float64:
		return int(n)
	default:
		return 0
	}
}

func appliesToGoCore0(v Vector) bool {
	if len(v.Languages) != 0 {
		found := false
		for _, language := range v.Languages {
			if language == "go" || language == "all" || language == "*" {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	if v.Capability == "" {
		return true
	}
	for _, capability := range strings.Split(v.Capability, ",") {
		capability = strings.TrimSpace(capability)
		if capability == "core-0" || capability == "core" || capability == "all" {
			return true
		}
	}
	return false
}

func compareExpectation(vector Vector, actual any, evalErr error) (bool, any) {
	if expectedCode := stringValue(firstPresent(vector.Expect, "errorCode", "code")); expectedCode != "" {
		if evalErr == nil {
			return false, vector.Expect
		}
		code, ok := core.CodeOf(evalErr)
		return ok && string(code) == expectedCode, vector.Expect
	}
	if contains := stringValue(firstPresent(vector.Expect, "errorContains")); contains != "" {
		return evalErr != nil && strings.Contains(evalErr.Error(), contains), vector.Expect
	}
	if evalErr != nil {
		return false, vector.Expect
	}
	var expected any
	if value := firstPresent(vector.Expect, "actual", "value", "result", "outcome", "canonicalJson"); value != nil {
		expected = value
	} else if len(vector.Expect) == 0 {
		return actual == nil, vector.Expect
	} else {
		expected = vector.Expect
	}
	return canonicalDeepEqual(actual, expected), expected
}

func canonicalDeepEqual(a, b any) bool {
	ab, err := core.MarshalCanonical(a)
	if err != nil {
		return false
	}
	bb, err := core.MarshalCanonical(b)
	if err != nil {
		return false
	}
	return bytes.Equal(ab, bb)
}

func canonicalOutcomeValue(v any) any {
	if v == nil {
		return nil
	}
	data, err := core.MarshalCanonical(v)
	if err != nil {
		return map[string]any{"serializationError": err.Error()}
	}
	var out any
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := dec.Decode(&out); err != nil {
		return string(data)
	}
	return out
}

// CoreVectorEvaluator implements the small Phase 0 core operation vocabulary.
// Additional operation families are registered/wired as shared vector schema
// categories land; unsupported operations fail explicitly rather than passing.
type CoreVectorEvaluator struct{}

func (CoreVectorEvaluator) Evaluate(ctx context.Context, vector Vector) (any, error) {
	if err := core.ContextError("tck.vector", ctx.Err()); err != nil {
		return nil, err
	}
	switch normalizeOperation(vector.Operation) {
	case "canonical-json.encode":
		return marshalCanonicalString(vector.Input["value"])
	case "canonical-json.roundtrip":
		input, ok := vector.Input["json"].(string)
		if !ok {
			return nil, errors.New("canonical-json.roundtrip requires input.json string")
		}
		out, err := core.CanonicalizeJSON([]byte(input))
		if err != nil {
			return nil, err
		}
		return string(out), nil
	case "hash.compute-virtual-shard", "compute-virtual-shard":
		return evaluateVirtualShard(vector.Input)
	case "timestamp.parse-format", "timestamp.roundtrip":
		input, ok := vector.Input["timestamp"].(string)
		if !ok {
			return nil, errors.New("timestamp operation requires input.timestamp string")
		}
		parsed, err := core.ParseCanonicalTimestamp(input)
		if err != nil {
			return nil, err
		}
		return core.FormatCanonicalTimestamp(parsed)
	case "error.wire-roundtrip", "error-wire-roundtrip":
		return evaluateErrorRoundTrip(vector.Input)
	default:
		return nil, fmt.Errorf("unsupported core-0 vector operation %q", vector.Operation)
	}
}

func normalizeOperation(operation string) string {
	return strings.ToLower(strings.ReplaceAll(operation, "_", "-"))
}

func marshalCanonicalString(value any) (string, error) {
	data, err := core.MarshalCanonical(value)
	if err != nil {
		return "", err
	}
	return string(data), nil
}

func evaluateVirtualShard(input map[string]any) (any, error) {
	tenantText, ok := input["tenantId"].(string)
	if !ok {
		return nil, errors.New("compute-virtual-shard requires input.tenantId")
	}
	tenant, err := core.ParseTenantId(tenantText)
	if err != nil {
		return nil, err
	}
	v, err := numberToUint32(input["virtualShardCount"])
	if err != nil {
		return nil, err
	}
	shard, err := core.ComputeVirtualShard(tenant, v)
	if err != nil {
		return nil, err
	}
	result := map[string]any{"shardId": shard}
	if groupRaw, exists := input["queryPhysicalShardGroupSize"]; exists {
		group, err := numberToUint32(groupRaw)
		if err != nil {
			return nil, err
		}
		physical, err := core.ComputePhysicalShardIndex(shard, group)
		if err != nil {
			return nil, err
		}
		result["physicalShardIndex"] = physical
		result["databaseId"] = string(core.SQLiteQueryDatabaseId(physical))
	}
	return result, nil
}

func numberToUint32(v any) (uint32, error) {
	n, ok := v.(json.Number)
	if !ok {
		return 0, fmt.Errorf("expected JSON number, got %T", v)
	}
	value, err := n.Int64()
	if err != nil || value < 0 || value > 4096 {
		return 0, fmt.Errorf("number outside uint32 shard bounds")
	}
	return uint32(value), nil
}

func evaluateErrorRoundTrip(input map[string]any) (any, error) {
	var data []byte
	switch value := input["error"].(type) {
	case string:
		data = []byte(value)
	default:
		var err error
		data, err = core.MarshalCanonical(value)
		if err != nil {
			return nil, err
		}
	}
	var typed core.Error
	if err := core.UnmarshalCanonical(data, &typed); err != nil {
		return nil, err
	}
	out, err := core.MarshalCanonical(typed)
	if err != nil {
		return nil, err
	}
	return string(out), nil
}

// WriteReportJSON writes a deterministic machine-readable report.
func WriteReportJSON(w io.Writer, report *Report) error {
	data, err := core.MarshalCanonical(report)
	if err != nil {
		return err
	}
	_, err = w.Write(append(data, '\n'))
	return err
}

// FindCoreVectorFiles returns sorted core vector JSON/JSONL files in dir. It is
// separated so tests can distinguish an absent shared-spec checkout from an
// empty executable suite.
func FindCoreVectorFiles(dir string) ([]string, error) {
	matches := make([]string, 0)
	if err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() && path != dir {
			return filepath.SkipDir
		}
		if !entry.IsDir() && (strings.HasSuffix(entry.Name(), ".json") || strings.HasSuffix(entry.Name(), ".jsonl")) {
			matches = append(matches, path)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	sort.Strings(matches)
	return matches, nil
}
