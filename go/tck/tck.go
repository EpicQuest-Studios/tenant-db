// Package tck provides the Go conformance-vector runner and deterministic
// concurrency/time/failure-injection hooks. It may depend on implementation
// packages for testing; production packages must never depend on tck.
package tck

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/klauspost/compress/zstd"
)

// Vector is the runner's Phase 0 vector envelope. It accepts both the original
// embedded single-operation fixture shape and the merged language-neutral
// operations/expected.results schema used by spec/conformance/vectors/core.
type Vector struct {
	ID                string           `json:"id"`
	SpecRef           string           `json:"specRef,omitempty"`
	Phase             string           `json:"phase,omitempty"`
	Version           int              `json:"version,omitempty"`
	Capability        string           `json:"capability,omitempty"`
	Mode              string           `json:"mode,omitempty"`
	Backend           string           `json:"backend,omitempty"`
	DeploymentProfile string           `json:"deploymentProfile,omitempty"`
	Languages         []string         `json:"languages,omitempty"`
	Setup             map[string]any   `json:"setup,omitempty"`
	Operations        []map[string]any `json:"operations,omitempty"`
	Operation         string           `json:"operation,omitempty"`
	Input             map[string]any   `json:"input,omitempty"`
	Expect            map[string]any   `json:"expect,omitempty"`
	Metadata          map[string]any   `json:"metadata,omitempty"`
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

// OperationResult is the normalized machine-readable outcome for one operation
// inside a vector. Actual and Expected use the language-neutral
// {"status","value"|"error"} result envelope for shared-schema core-0 vectors.
type OperationResult struct {
	Index     int           `json:"index"`
	Operation string        `json:"operation"`
	Status    OutcomeStatus `json:"status"`
	Actual    any           `json:"actual"`
	Expected  any           `json:"expected,omitempty"`
	Error     string        `json:"-"`
}

// VectorResult is the normalized machine-readable outcome for one vector.
type VectorResult struct {
	VectorID   string            `json:"vectorId"`
	Status     OutcomeStatus     `json:"status"`
	Operations []OperationResult `json:"operations"`
	Error      string            `json:"-"`
	ErrorCode  string            `json:"-"`
	File       string            `json:"-"`
}

// Report is the normalized, deterministic machine-readable core-0 conformance
// report shared with TypeScript. It intentionally excludes timing data, local
// file paths, language labels, and other environment diagnostics.
type Report struct {
	ReportVersion int            `json:"reportVersion"`
	Phase         string         `json:"phase"`
	Status        OutcomeStatus  `json:"status"`
	VectorCount   int            `json:"vectorCount"`
	Passed        int            `json:"passed"`
	Failed        int            `json:"failed"`
	Skipped       int            `json:"skipped"`
	Outcomes      []VectorResult `json:"outcomes"`
}

func (r *Report) add(result VectorResult) {
	switch result.Status {
	case OutcomePass:
		r.Passed++
	case OutcomeFail:
		r.Failed++
	}
	r.Outcomes = append(r.Outcomes, result)
	r.VectorCount = len(r.Outcomes)
}

func (r *Report) finish() {
	sort.Slice(r.Outcomes, func(i, j int) bool { return r.Outcomes[i].VectorID < r.Outcomes[j].VectorID })
	if r.Failed == 0 {
		r.Status = OutcomePass
	} else {
		r.Status = OutcomeFail
	}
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
	report := &Report{ReportVersion: 1, Phase: "core-0", Status: OutcomePass, Outcomes: make([]VectorResult, 0, len(vectors))}
	for _, item := range vectors {
		result := VectorResult{VectorID: item.Vector.ID, File: item.File}
		if !appliesToGoCore0(item.Vector) {
			report.Skipped++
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
		var actual any
		var expectation any
		var evalErr error
		var pass bool
		if usesOperationsSchema(item.Vector) {
			pass, result.Operations, actual, expectation = evaluateOperationsVector(ctx, item.Vector, options.Evaluator)
		} else {
			actual, evalErr = options.Evaluator.Evaluate(ctx, item.Vector)
			pass, expectation = compareExpectation(item.Vector, actual, evalErr)
		}
		if err := inject(options.Failures, "vector/"+item.Vector.ID+"/after"); err != nil && evalErr == nil {
			evalErr = err
			pass = false
		}
		_ = options.Clock.Now().Sub(start)
		actual = canonicalOutcomeValue(actual)
		if len(result.Operations) == 0 {
			operationStatus := OutcomeFail
			if pass {
				operationStatus = OutcomePass
			}
			result.Operations = []OperationResult{{
				Index: 0, Operation: vectorOperationLabel(item.Vector), Status: operationStatus,
				Actual: actual, Expected: expectation,
			}}
		}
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
			for i := range result.Operations {
				if result.Operations[i].Status == OutcomeFail {
					result.Operations[i].Error = result.Error
				}
			}
		}
		report.add(result)
	}
	report.finish()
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
	// schema-tolerant decoding used for legacy embedded fixtures.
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
		SpecRef:   stringValue(firstPresent(obj, "specRef")),
		Phase:     stringValue(firstPresent(obj, "phase")),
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
	if setup, ok := firstPresent(obj, "setup").(map[string]any); ok {
		v.Setup = setup
	}
	if operations, ok := firstPresent(obj, "operations").([]any); ok {
		v.Operations = make([]map[string]any, 0, len(operations))
		for i, item := range operations {
			operation, ok := item.(map[string]any)
			if !ok {
				return Vector{}, fmt.Errorf("vector %s operation %d is not an object", v.ID, i)
			}
			v.Operations = append(v.Operations, operation)
			if v.Operation == "" {
				v.Operation = stringValue(operation["op"])
			}
		}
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
	if v.Operation == "" && len(v.Operations) == 0 {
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
	if v.Phase != "" && v.Phase != "core-0" {
		return false
	}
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
	if v.Phase == "core-0" {
		return true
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
	if err := dec.Decode(&out); err != nil {
		return string(data)
	}
	return out
}

// CoreVectorEvaluator implements the small Phase 0 core operation vocabulary.
// Additional operation families are registered/wired as shared vector schema
// categories land; unsupported operations fail explicitly rather than passing.
type CoreVectorEvaluator struct {
	assertOperationCanStart func(context.Context, core.CallOptions, time.Time) error
}

func (e CoreVectorEvaluator) assertCanStart(ctx context.Context, options core.CallOptions, now time.Time) error {
	if e.assertOperationCanStart != nil {
		return e.assertOperationCanStart(ctx, options, now)
	}
	return core.AssertOperationCanStart(ctx, options, now)
}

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

func usesOperationsSchema(v Vector) bool { return len(v.Operations) != 0 }

func vectorOperationLabel(v Vector) string {
	if len(v.Operations) == 0 {
		return v.Operation
	}
	names := make([]string, 0, len(v.Operations))
	for _, operation := range v.Operations {
		names = append(names, stringValue(operation["op"]))
	}
	if len(names) == 1 {
		return names[0]
	}
	return names[0] + "+" + strconv.Itoa(len(names)-1)
}

type sharedOperationEvaluator interface {
	EvaluateOperation(ctx context.Context, vector Vector, operation map[string]any, index int) (any, error)
}

func evaluateOperationsVector(ctx context.Context, vector Vector, evaluator VectorEvaluator) (bool, []OperationResult, any, any) {
	expectedResults, _ := vector.Expect["results"].([]any)
	count := len(vector.Operations)
	if len(expectedResults) > count {
		count = len(expectedResults)
	}
	outcomes := make([]OperationResult, 0, count)
	actualResults := make([]any, 0, count)
	shared, supportsShared := evaluator.(sharedOperationEvaluator)
	pass := true
	for index := 0; index < count; index++ {
		var expected any
		if index < len(expectedResults) {
			expected = expectedResults[index]
		}
		outcome := OperationResult{Index: index, Operation: "<missing>", Expected: expected}
		var actual any
		if index >= len(vector.Operations) {
			actual = errorEnvelope(map[string]any{"kind": "missing-operation"})
		} else {
			operation := vector.Operations[index]
			if name := stringValue(operation["op"]); name != "" {
				outcome.Operation = name
			} else {
				outcome.Operation = "<invalid>"
			}
			if !supportsShared {
				actual = errorEnvelope(map[string]any{"kind": "unexpected-error"})
			} else {
				value, err := shared.EvaluateOperation(ctx, vector, operation, index)
				actual = resultEnvelope(value, err)
			}
		}
		outcome.Actual = actual
		actualResults = append(actualResults, actual)
		if expected != nil && canonicalDeepEqual(actual, expected) {
			outcome.Status = OutcomePass
		} else {
			outcome.Status = OutcomeFail
			outcome.Error = "actual operation outcome does not match expectation"
			pass = false
		}
		outcomes = append(outcomes, outcome)
	}
	return pass, outcomes, actualResults, expectedResults
}

func resultEnvelope(value any, err error) map[string]any {
	if err != nil {
		return errorEnvelope(normalizeOperationError(err))
	}
	return map[string]any{"status": "ok", "value": value}
}

func errorEnvelope(errorObject map[string]any) map[string]any {
	return map[string]any{"status": "error", "error": errorObject}
}

type kindError struct {
	kind    string
	message string
}

func (e *kindError) Error() string { return e.message }

func newKindError(kind, message string) error {
	return &kindError{kind: kind, message: message}
}

func normalizeOperationError(err error) map[string]any {
	if code, ok := core.CodeOf(err); ok {
		return map[string]any{"code": string(code)}
	}
	var kindErr *kindError
	if errors.As(err, &kindErr) {
		return map[string]any{"kind": kindErr.kind}
	}
	return map[string]any{"kind": "unexpected-error"}
}

func requiredOperationString(operation map[string]any, key string) (string, error) {
	value, ok := operation[key].(string)
	if !ok {
		return "", fmt.Errorf("operation field %s must be a string", key)
	}
	return value, nil
}

func requiredOperationObject(operation map[string]any, key string) (map[string]any, error) {
	value, ok := operation[key].(map[string]any)
	if !ok {
		return nil, fmt.Errorf("operation field %s must be an object", key)
	}
	return value, nil
}

func operationInt64(value any, label string) (int64, error) {
	switch n := value.(type) {
	case json.Number:
		if i, err := strconv.ParseInt(n.String(), 10, 64); err == nil {
			return i, nil
		}
		f, err := strconv.ParseFloat(n.String(), 64)
		if err != nil || f != float64(int64(f)) {
			return 0, fmt.Errorf("%s must be an integer JSON number", label)
		}
		return int64(f), nil
	case float64:
		if n != float64(int64(n)) {
			return 0, fmt.Errorf("%s must be an integer JSON number", label)
		}
		return int64(n), nil
	case int:
		return int64(n), nil
	case int64:
		return n, nil
	case uint32:
		return int64(n), nil
	default:
		return 0, fmt.Errorf("%s must be an integer JSON number", label)
	}
}

func requiredOperationInt64(operation map[string]any, key string) (int64, error) {
	value, exists := operation[key]
	if !exists {
		return 0, fmt.Errorf("operation field %s is required", key)
	}
	return operationInt64(value, key)
}

func optionalOperationBool(operation map[string]any, key string) bool {
	value, _ := operation[key].(bool)
	return value
}

func decodeHexField(operation map[string]any, key string) ([]byte, error) {
	text, err := requiredOperationString(operation, key)
	if err != nil {
		return nil, err
	}
	decoded, err := hex.DecodeString(text)
	if err != nil {
		return nil, fmt.Errorf("%s must be lowercase hexadecimal bytes: %w", key, err)
	}
	return decoded, nil
}

func operationMaxEncryptedPayloadBytes(operation map[string]any) (int64, error) {
	raw, exists := operation["maxEncryptedPayloadBytes"]
	if !exists {
		return 0, nil
	}
	text, ok := raw.(string)
	if !ok || !canonicalNonnegativeDecimalString(text) {
		return 0, errors.New("maxEncryptedPayloadBytes must be a canonical nonnegative decimal string")
	}
	value, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return int64(9223372036854775807), nil
	}
	if value == 0 {
		return 0, core.NewError(core.ErrorCodeArtifactFormatUnsupported, "tdba1.options", "maxEncryptedPayloadBytes test seam must include the 16-byte GCM tag", false)
	}
	return value, nil
}

func canonicalNonnegativeDecimalString(text string) bool {
	if text == "" {
		return false
	}
	if len(text) > 1 && text[0] == '0' {
		return false
	}
	for i := 0; i < len(text); i++ {
		if text[i] < '0' || text[i] > '9' {
			return false
		}
	}
	return true
}

func tdba1WriteOptions(operation map[string]any) (core.EnvelopeWriteOptions, error) {
	options := core.EnvelopeWriteOptions{}
	var err error
	if _, exists := operation["dataKeyHex"]; exists {
		options.DataKey, err = decodeHexField(operation, "dataKeyHex")
		if err != nil {
			return options, err
		}
		options.Nonce, err = decodeHexField(operation, "nonceHex")
		if err != nil {
			return options, err
		}
	}
	options.MaxEncryptedPayloadBytes, err = operationMaxEncryptedPayloadBytes(operation)
	if err != nil {
		return options, err
	}
	return options, nil
}

func tdba1ReadOptions(operation map[string]any) (core.EnvelopeReadOptions, error) {
	options := core.EnvelopeReadOptions{}
	var err error
	if _, exists := operation["dataKeyHex"]; exists {
		options.DataKey, err = decodeHexField(operation, "dataKeyHex")
		if err != nil {
			return options, err
		}
	}
	options.MaxEncryptedPayloadBytes, err = operationMaxEncryptedPayloadBytes(operation)
	if err != nil {
		return options, err
	}
	return options, nil
}

// EvaluateOperation implements every operation in the language-neutral core-0
// shared-vector schema. Operations return the value member of the language-neutral
// result envelope; errors are normalized by the runner into stable code/kind objects.
func (evaluator CoreVectorEvaluator) EvaluateOperation(ctx context.Context, vector Vector, operation map[string]any, index int) (any, error) {
	_ = vector
	_ = index
	if err := core.ContextError("tck.vector.operation", ctx.Err()); err != nil {
		return nil, err
	}
	op, err := requiredOperationString(operation, "op")
	if err != nil {
		return nil, err
	}
	switch op {
	case "canonicalize-json":
		return evaluateSharedCanonicalizeJSON(operation)
	case "parse-canonical-json":
		return evaluateSharedParseCanonicalJSON(operation)
	case "validate-record":
		return evaluateSharedValidateRecord(operation)
	case "validate-timestamp":
		return evaluateSharedValidateTimestamp(operation)
	case "hash-virtual-shard":
		return evaluateSharedHashVirtualShard(operation)
	case "derive-physical-shard":
		return evaluateSharedDerivePhysicalShard(operation)
	case "serialize-error":
		return evaluateSharedSerializeError(operation)
	case "deserialize-error":
		return evaluateSharedDeserializeError(operation)
	case "simulate-prestart":
		return evaluatorEvaluateSharedSimulatePrestart(ctx, evaluator, operation)
	case "deadline-check":
		return evaluateSharedDeadlineCheck(operation)
	case "encode-tdba1":
		return evaluateSharedEncodeTDBA1(ctx, operation)
	case "decode-tdba1":
		return evaluateSharedDecodeTDBA1(ctx, operation)
	case "roundtrip-tdba1":
		return evaluateSharedRoundtripTDBA1(ctx, operation)
	case "validate-tdbtar1":
		return evaluateSharedValidateTDBTAR1(operation)
	default:
		return nil, fmt.Errorf("unknown TCK operation %q", op)
	}
}

func evaluateSharedCanonicalizeJSON(operation map[string]any) (any, error) {
	input, exists := operation["input"]
	if !exists {
		return nil, errors.New("canonicalize-json requires input")
	}
	data, err := core.MarshalCanonical(input)
	if err != nil {
		return nil, err
	}
	return map[string]any{"json": string(data)}, nil
}

func evaluateSharedParseCanonicalJSON(operation map[string]any) (any, error) {
	text, err := requiredOperationString(operation, "text")
	if err != nil {
		return nil, err
	}
	value, err := parseStrictCanonicalJSON(text)
	if err != nil {
		return nil, err
	}
	return map[string]any{"value": value}, nil
}

func parseStrictCanonicalJSON(text string) (any, error) {
	canonical, err := core.CanonicalizeJSON([]byte(text))
	if err != nil {
		kind := "invalid-json"
		if strings.Contains(err.Error(), "duplicate object key") {
			kind = "duplicate-key"
		} else if strings.Contains(strings.ToLower(err.Error()), "surrogate") {
			kind = "invalid-unicode"
		}
		return nil, newKindError(kind, err.Error())
	}
	if string(canonical) != text {
		return nil, newKindError("non-canonical-json", "JSON input is valid but is not canonical")
	}
	var value any
	dec := json.NewDecoder(bytes.NewReader(canonical))
	if err := dec.Decode(&value); err != nil {
		return nil, newKindError("invalid-json", err.Error())
	}
	return value, nil
}

func evaluateSharedValidateRecord(operation map[string]any) (any, error) {
	recordType, err := requiredOperationString(operation, "recordType")
	if err != nil {
		return nil, err
	}
	document, exists := operation["document"]
	if !exists {
		return nil, errors.New("validate-record requires document")
	}
	switch recordType {
	case "TenantRecord":
		return validateSharedRecord[core.TenantRecord](document)
	case "LifecycleOperationRecord":
		return validateSharedRecord[core.LifecycleOperationRecord](document)
	case "RetentionPolicy":
		return validateSharedRecord[core.RetentionPolicy](document)
	case "LegalHold":
		return validateSharedRecord[core.LegalHold](document)
	case "ArtifactRecord":
		return validateSharedRecord[core.ArtifactRecord](document)
	case "TenantArtifactManifestHeader":
		return validateSharedTenantArtifactManifestHeader(document)
	case "TenantArtifactManifest":
		return validateSharedRecord[core.TenantArtifactManifest](document)
	case "DownloadGrant":
		return validateSharedRecord[core.DownloadGrant](document)
	case "TenantDataInventory":
		return validateSharedRecord[core.TenantDataInventory](document)
	case "ErasureRecord":
		return validateSharedRecord[core.ErasureRecord](document)
	case "PlacementNamespace":
		return validateSharedRecord[core.PlacementNamespace](document)
	case "PhysicalShardRecord":
		return validateSharedRecord[core.PhysicalShardRecord](document)
	case "InstanceRecord":
		return validateSharedRecord[core.InstanceRecord](document)
	case "ShardAssignment":
		return validateSharedRecord[core.ShardAssignment](document)
	case "PlacementRecord":
		return validateSharedRecord[core.PlacementRecord](document)
	case "MovementRecord":
		return validateSharedRecord[core.MovementRecord](document)
	case "RedistributionPlan":
		return validateSharedRecord[core.RedistributionPlan](document)
	case "ShardMovementBatch":
		return validateSharedRecord[core.ShardMovementBatch](document)
	case "SchemaUnitRecord":
		return validateSharedRecord[core.SchemaUnitRecord](document)
	case "AttestationEvidence":
		return validateSharedRecord[core.AttestationEvidence](document)
	case "AuditEvent":
		return validateSharedRecord[core.AuditEvent](document)
	default:
		return nil, fmt.Errorf("unknown recordType %q", recordType)
	}
}

func validateSharedTenantArtifactManifestHeader(document any) (any, error) {
	obj, ok := document.(map[string]any)
	if !ok {
		return nil, newKindError("invalid-document", "wire document must be an object")
	}
	if _, exists := obj["storedByteLength"]; exists {
		return nil, newKindError("unknown-field", "unknown field storedByteLength")
	}
	if _, exists := obj["storedSha256"]; exists {
		return nil, newKindError("unknown-field", "unknown field storedSha256")
	}
	withCatalogFields := make(map[string]any, len(obj)+2)
	for key, value := range obj {
		withCatalogFields[key] = value
	}
	withCatalogFields["storedByteLength"] = "0"
	withCatalogFields["storedSha256"] = "0000000000000000000000000000000000000000000000000000000000000000"
	result, err := validateSharedRecord[core.TenantArtifactManifest](withCatalogFields)
	if err != nil {
		return nil, err
	}
	resultObject := result.(map[string]any)
	wire := resultObject["wire"].(map[string]any)
	delete(wire, "storedByteLength")
	delete(wire, "storedSha256")
	canonical, err := core.MarshalCanonical(wire)
	if err != nil {
		return nil, err
	}
	resultObject["canonical"] = string(canonical)
	return resultObject, nil
}

func validateSharedRecord[T any](document any) (any, error) {
	documentBytes, err := core.MarshalCanonical(document)
	if err != nil {
		return nil, recordValidationError(err)
	}
	var record T
	if err := core.UnmarshalCanonical(documentBytes, &record); err != nil {
		return nil, recordValidationError(err)
	}
	wireBytes, err := core.MarshalCanonical(record)
	if err != nil {
		return nil, recordValidationError(err)
	}
	var wire any
	dec := json.NewDecoder(bytes.NewReader(wireBytes))
	if err := dec.Decode(&wire); err != nil {
		return nil, err
	}
	return map[string]any{"wire": wire, "canonical": string(wireBytes)}, nil
}

func recordValidationError(err error) error {
	message := err.Error()
	switch {
	case strings.HasPrefix(message, "$: expected object"):
		return newKindError("invalid-document", message)
	case strings.Contains(message, "null is not permitted"):
		return newKindError("invalid-field-type", message)
	case strings.Contains(message, "outside the exact IEEE-754 safe-integer range"):
		return newKindError("invalid-field-type", message)
	case strings.Contains(message, "unknown field"):
		return newKindError("unknown-field", message)
	case strings.Contains(message, "missing required field"),
		strings.Contains(message, "tenantId is required"),
		strings.Contains(message, "databaseId is required"),
		strings.Contains(message, "physicalShardIndex is required"),
		strings.Contains(message, "unencrypted artifact headers must include payloadSha256"):
		return newKindError("missing-field", message)
	case strings.Contains(message, "value out of range"):
		return newKindError("invalid-field-value", message)
	case strings.Contains(message, "leading zero"),
		strings.Contains(message, "negative zero"),
		strings.Contains(message, "int64 must be"),
		strings.Contains(message, "duration must be a decimal nanosecond string"),
		strings.Contains(message, "timestamp must be a string"),
		strings.Contains(message, "timestamp must be a string"),
		strings.Contains(message, "duration must be a decimal nanosecond string"),
		strings.Contains(message, "timestamp must be a string"),
		strings.Contains(message, "timestamp must be a string"),
		strings.Contains(message, "int64 decimal string"),
		strings.Contains(message, "expected string"),
		strings.Contains(message, "expected object"),
		strings.Contains(message, "expected array"),
		strings.Contains(message, "expected boolean"),
		strings.Contains(message, "expected integer"),
		strings.Contains(message, "expected unsigned integer"),
		strings.Contains(message, "expected number"):
		return newKindError("invalid-field-type", message)
	default:
		return newKindError("invalid-field-value", message)
	}
}

func evaluateSharedValidateTimestamp(operation map[string]any) (any, error) {
	input, err := requiredOperationString(operation, "input")
	if err != nil {
		return nil, newKindError("invalid-timestamp", "timestamp input must be a string")
	}
	parsed, err := core.ParseCanonicalTimestamp(input)
	if err != nil {
		return nil, newKindError("invalid-timestamp", err.Error())
	}
	formatted, err := core.FormatCanonicalTimestamp(parsed)
	if err != nil {
		return nil, newKindError("invalid-timestamp", err.Error())
	}
	return map[string]any{"valid": true, "timestamp": formatted}, nil
}

func evaluateSharedHashVirtualShard(operation map[string]any) (any, error) {
	virtualShardCount64, err := requiredOperationInt64(operation, "virtualShardCount")
	if err != nil {
		return nil, err
	}
	if virtualShardCount64 < 0 || virtualShardCount64 > 4096 {
		return nil, newKindError("invalid-identifier", "virtualShardCount outside core bounds")
	}
	virtualShardCount := uint32(virtualShardCount64)
	kind, err := requiredOperationString(operation, "inputKind")
	if err != nil {
		return nil, err
	}
	var canonicalInput string
	if kind == "TenantId" {
		input, err := requiredOperationString(operation, "input")
		if err != nil {
			return nil, err
		}
		tenant, err := core.ParseTenantId(input)
		if err != nil {
			return nil, newKindError("invalid-identifier", err.Error())
		}
		canonicalInput = string(tenant)
	} else {
		switch kind {
		case "TenantKey":
			input, err := requiredOperationString(operation, "input")
			if err != nil {
				return nil, err
			}
			parsed, err := core.ParseTenantKey(input)
			if err != nil {
				return nil, newKindError("invalid-identifier", err.Error())
			}
			canonicalInput = string(parsed)
		case "DatabaseId":
			input, err := requiredOperationString(operation, "input")
			if err != nil {
				return nil, err
			}
			parsed, err := core.ParseDatabaseId(input)
			if err != nil {
				return nil, newKindError("invalid-identifier", err.Error())
			}
			canonicalInput = string(parsed)
		case "SchemaFingerprint":
			input, err := requiredOperationString(operation, "input")
			if err != nil {
				return nil, err
			}
			parsed, err := core.ParseSchemaFingerprint(input)
			if err != nil {
				return nil, newKindError("invalid-identifier", err.Error())
			}
			canonicalInput = string(parsed)
		case "VirtualShardId":
			input, err := operationInt64(operation["input"], "input")
			if err != nil {
				return nil, newKindError("invalid-identifier", err.Error())
			}
			if input < 0 || input >= virtualShardCount64 {
				return nil, newKindError("invalid-identifier", "VirtualShardId outside namespace bounds")
			}
			canonicalInput = strconv.FormatInt(input, 10)
		default:
			return nil, fmt.Errorf("unsupported inputKind %q", kind)
		}
	}
	shard, err := sha256First8beModV([]byte(canonicalInput), virtualShardCount)
	if err != nil {
		return nil, newKindError("invalid-identifier", err.Error())
	}
	return map[string]any{"shardId": shard}, nil
}

func sha256First8beModV(input []byte, virtualShardCount uint32) (uint32, error) {
	if err := core.ValidateVirtualShardCount(virtualShardCount); err != nil {
		return 0, err
	}
	digest := sha256.Sum256(input)
	value := binary.BigEndian.Uint64(digest[:8])
	return uint32(value % uint64(virtualShardCount)), nil
}

func evaluateSharedDerivePhysicalShard(operation map[string]any) (any, error) {
	shardID64, err := requiredOperationInt64(operation, "shardId")
	if err != nil {
		return nil, err
	}
	group64, err := requiredOperationInt64(operation, "queryPhysicalShardGroupSize")
	if err != nil {
		return nil, err
	}
	if shardID64 < 0 || shardID64 > 4095 || group64 < 0 || group64 > 64 {
		return nil, newKindError("invalid-identifier", "shard derivation inputs outside core bounds")
	}
	physical, err := core.ComputePhysicalShardIndex(uint32(shardID64), uint32(group64))
	if err != nil {
		return nil, newKindError("invalid-identifier", err.Error())
	}
	return map[string]any{
		"physicalShardIndex": physical,
		"databaseId":         string(core.SQLiteQueryDatabaseId(physical)),
		"firstShardId":       physical * uint32(group64),
	}, nil
}

func evaluateSharedSerializeError(operation map[string]any) (any, error) {
	_, wire, err := sharedErrorWire(operation["error"])
	if err != nil {
		return nil, err
	}
	return map[string]any{"wire": wire}, nil
}

func evaluateSharedDeserializeError(operation map[string]any) (any, error) {
	typed, wire, err := sharedErrorWire(operation["error"])
	if err != nil {
		return nil, err
	}
	return map[string]any{"wire": wire, "code": string(typed.Code), "retryable": typed.Retryable}, nil
}

func sharedErrorWire(document any) (*core.Error, any, error) {
	documentBytes, err := core.MarshalCanonical(document)
	if err != nil {
		return nil, nil, invalidErrorWire(err.Error())
	}
	var typed core.Error
	if err := core.UnmarshalCanonical(documentBytes, &typed); err != nil {
		return nil, nil, invalidErrorWire(err.Error())
	}
	wireBytes, err := core.MarshalCanonical(typed)
	if err != nil {
		return nil, nil, invalidErrorWire(err.Error())
	}
	var wire any
	dec := json.NewDecoder(bytes.NewReader(wireBytes))
	if err := dec.Decode(&wire); err != nil {
		return nil, nil, invalidErrorWire(err.Error())
	}
	return &typed, wire, nil
}

func invalidErrorWire(message string) error {
	return newKindError("invalid-error-wire", message)
}

func evaluatorEvaluateSharedSimulatePrestart(ctx context.Context, evaluator CoreVectorEvaluator, operation map[string]any) (any, error) {
	callCtx := ctx
	if optionalOperationBool(operation, "signalAborted") {
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		callCtx = cancelled
	}
	options := core.CallOptions{Context: callCtx}
	if deadlineValue, exists := operation["deadlineMs"]; exists {
		deadlineMS, err := operationInt64(deadlineValue, "deadlineMs")
		if err != nil {
			return nil, err
		}
		deadline := time.Duration(deadlineMS) * time.Millisecond
		options.Deadline = &deadline
	}
	sideEffectCount := 0
	if err := evaluator.assertCanStart(callCtx, options, time.UnixMilli(0).UTC()); err != nil {
		if code, ok := core.CodeOf(err); ok {
			return map[string]any{"outcome": "error", "code": string(code), "sideEffectCount": sideEffectCount}, nil
		}
		return nil, err
	}
	sideEffectCount++
	return map[string]any{"outcome": "completed", "sideEffectCount": sideEffectCount}, nil
}

func evaluateSharedDeadlineCheck(operation map[string]any) (any, error) {
	start, err := requiredOperationInt64(operation, "startMs")
	if err != nil {
		// TypeScript defaults a missing startMs to zero.
		start = 0
	}
	deadlineMS, err := requiredOperationInt64(operation, "deadlineMs")
	if err != nil {
		return nil, err
	}
	advance, err := requiredOperationInt64(operation, "advanceMs")
	if err != nil {
		return nil, err
	}
	startTime := time.UnixMilli(start).UTC()
	deadline, err := core.NewOperationDeadline(time.Duration(deadlineMS)*time.Millisecond, startTime)
	if err != nil {
		return nil, err
	}
	check := func(now time.Time) string {
		if err := deadline.Check("tck.deadlineCheck", now); err != nil {
			if code, ok := core.CodeOf(err); ok {
				return string(code)
			}
			return "unexpected-error"
		}
		return "ok"
	}
	return map[string]any{"before": check(startTime), "advanceMs": int(advance), "after": check(startTime.Add(time.Duration(advance) * time.Millisecond))}, nil
}

func evaluateSharedEncodeTDBA1(ctx context.Context, operation map[string]any) (any, error) {
	if err := ensureConformanceZstdCodec(); err != nil {
		return nil, err
	}
	manifest, err := operationManifest(operation)
	if err != nil {
		return nil, err
	}
	payload, err := decodeHexField(operation, "payloadHex")
	if err != nil {
		return nil, err
	}
	options, err := tdba1WriteOptions(operation)
	if err != nil {
		return nil, err
	}
	var envelope bytes.Buffer
	written, err := core.WriteEnvelope(ctx, &envelope, manifest, bytes.NewReader(payload), options)
	if err != nil {
		return nil, err
	}
	header, err := core.CanonicalManifestHeader(written.Manifest)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"envelopeHex":         hex.EncodeToString(envelope.Bytes()),
		"headerCanonicalJson": string(header),
		"headerByteLength":    len(header),
		"storedByteLength":    strconv.FormatInt(written.StoredByteLength, 10),
		"storedSha256":        written.StoredSha256,
	}, nil
}

const maxGeneratedHeaderStringBytes = 4 * core.MaxTDBA1HeaderBytes

func expandedOperationHeader(operation map[string]any) (map[string]any, error) {
	header, err := requiredOperationObject(operation, "header")
	if err != nil {
		return nil, err
	}
	if _, exists := operation["expandHeaderStrings"]; !exists {
		return header, nil
	}
	directives, ok := operation["expandHeaderStrings"].(map[string]any)
	if !ok {
		return nil, errors.New("operation field expandHeaderStrings must be an object")
	}
	expanded := make(map[string]any, len(header)+len(directives))
	for key, value := range header {
		expanded[key] = value
	}
	for field, rawDirective := range directives {
		if _, exists := expanded[field]; exists {
			return nil, fmt.Errorf("expandHeaderStrings.%s conflicts with an explicit header field", field)
		}
		directive, ok := rawDirective.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("expandHeaderStrings.%s must be an object", field)
		}
		for key := range directive {
			if key != "prefix" && key != "repeat" && key != "repeatCount" {
				return nil, fmt.Errorf("expandHeaderStrings.%s has unknown member %s", field, key)
			}
		}
		prefix, ok := directive["prefix"].(string)
		if !ok {
			return nil, fmt.Errorf("expandHeaderStrings.%s.prefix must be a string", field)
		}
		repeat, ok := directive["repeat"].(string)
		if !ok || repeat == "" {
			return nil, fmt.Errorf("expandHeaderStrings.%s.repeat must be a non-empty string", field)
		}
		rawCount, exists := directive["repeatCount"]
		if !exists {
			return nil, fmt.Errorf("expandHeaderStrings.%s.repeatCount is required", field)
		}
		repeatCount, err := operationInt64(rawCount, "repeatCount")
		if err != nil {
			return nil, err
		}
		if repeatCount < 0 || repeatCount > int64(maxGeneratedHeaderStringBytes/len(repeat)) {
			return nil, fmt.Errorf("expandHeaderStrings.%s must generate at most %d repeated bytes", field, maxGeneratedHeaderStringBytes)
		}
		expanded[field] = prefix + strings.Repeat(repeat, int(repeatCount))
	}
	return expanded, nil
}

func operationManifest(operation map[string]any) (core.TenantArtifactManifest, error) {
	header, err := expandedOperationHeader(operation)
	if err != nil {
		return core.TenantArtifactManifest{}, err
	}
	document := make(map[string]any, len(header)+2)
	for key, value := range header {
		document[key] = value
	}
	// The shared operation supplies the wire header projection. Go's typed
	// manifest contains the two catalog-only members as required struct fields;
	// WriteEnvelope immediately zeroes them before producing the actual header.
	document["storedByteLength"] = "0"
	document["storedSha256"] = "0000000000000000000000000000000000000000000000000000000000000000"
	data, err := core.MarshalCanonical(document)
	if err != nil {
		return core.TenantArtifactManifest{}, err
	}
	var manifest core.TenantArtifactManifest
	if err := core.UnmarshalCanonical(data, &manifest); err != nil {
		return core.TenantArtifactManifest{}, err
	}
	return manifest, nil
}

func evaluateSharedDecodeTDBA1(ctx context.Context, operation map[string]any) (any, error) {
	if err := ensureConformanceZstdCodec(); err != nil {
		return nil, err
	}
	envelope, err := decodeHexField(operation, "envelopeHex")
	if err != nil {
		return nil, err
	}
	options, err := tdba1ReadOptions(operation)
	if err != nil {
		return nil, err
	}
	var plaintext bytes.Buffer
	if _, err := core.ReadEnvelope(ctx, bytes.NewReader(envelope), &plaintext, options); err != nil {
		return nil, err
	}
	if len(envelope) < len(core.TDBA1Magic)+4 {
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, "tdba1.read", "truncated artifact envelope", false)
	}
	headerLength := int(binary.BigEndian.Uint32(envelope[len(core.TDBA1Magic) : len(core.TDBA1Magic)+4]))
	headerStart := len(core.TDBA1Magic) + 4
	if headerLength < 0 || headerStart+headerLength > len(envelope) {
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, "tdba1.read", "truncated artifact canonical header", false)
	}
	header := envelope[headerStart : headerStart+headerLength]
	return map[string]any{
		"payloadHex":          hex.EncodeToString(plaintext.Bytes()),
		"headerCanonicalJson": string(header),
		"headerByteLength":    headerLength,
		"storedByteLength":    strconv.Itoa(len(envelope)),
		"storedSha256":        core.SHA256Hex(envelope),
	}, nil
}

func evaluateSharedRoundtripTDBA1(ctx context.Context, operation map[string]any) (any, error) {
	if err := ensureConformanceZstdCodec(); err != nil {
		return nil, err
	}
	manifest, err := operationManifest(operation)
	if err != nil {
		return nil, err
	}
	payload, err := decodeHexField(operation, "payloadHex")
	if err != nil {
		return nil, err
	}
	writeOptions, err := tdba1WriteOptions(operation)
	if err != nil {
		return nil, err
	}
	var envelope bytes.Buffer
	written, err := core.WriteEnvelope(ctx, &envelope, manifest, bytes.NewReader(payload), writeOptions)
	if err != nil {
		return nil, err
	}
	header, err := core.CanonicalManifestHeader(written.Manifest)
	if err != nil {
		return nil, err
	}
	payloadStart := len(core.TDBA1Magic) + 4 + len(header)
	if payloadStart > envelope.Len() {
		return nil, core.NewError(core.ErrorCodeArtifactCorrupt, "tdba1.roundtrip", "encoded artifact is truncated inside its canonical header", false)
	}
	usesCompressedZstdBlock := false
	if written.Manifest.Compression == core.ArtifactCompressionZstd && written.Manifest.Encryption == nil {
		blockTypes, err := inspectZstdFrameBlockTypes(envelope.Bytes()[payloadStart:])
		if err != nil {
			return nil, err
		}
		for _, blockType := range blockTypes {
			if blockType == "compressed" {
				usesCompressedZstdBlock = true
				break
			}
		}
	}
	readOptions, err := tdba1ReadOptions(operation)
	if err != nil {
		return nil, err
	}
	var plaintext bytes.Buffer
	if _, err := core.ReadEnvelope(ctx, bytes.NewReader(envelope.Bytes()), &plaintext, readOptions); err != nil {
		return nil, err
	}
	return map[string]any{
		"payloadHex":              hex.EncodeToString(plaintext.Bytes()),
		"usesCompressedZstdBlock": usesCompressedZstdBlock,
	}, nil
}

func inspectZstdFrameBlockTypes(frame []byte) ([]string, error) {
	corrupt := func(message string) error {
		return core.NewError(core.ErrorCodeArtifactCorrupt, "tdba1.zstd", message, false)
	}
	if len(frame) < 4 || frame[0] != 0x28 || frame[1] != 0xb5 || frame[2] != 0x2f || frame[3] != 0xfd {
		return nil, corrupt("zstd payload does not start with the zstd data-frame magic number")
	}
	offset := 4
	if len(frame) == offset {
		return nil, corrupt("zstd payload is truncated before the frame header descriptor")
	}
	descriptor := frame[offset]
	offset++
	if descriptor&0x08 != 0 {
		return nil, corrupt("zstd frame header reserved bit is nonzero")
	}
	frameContentSizeFlag := descriptor >> 6
	singleSegment := descriptor&0x20 != 0
	contentChecksum := descriptor&0x04 != 0
	dictionaryIDFlag := descriptor & 0x03
	dictionaryIDLength := 0
	switch dictionaryIDFlag {
	case 1:
		dictionaryIDLength = 1
	case 2:
		dictionaryIDLength = 2
	case 3:
		dictionaryIDLength = 4
	}
	frameContentSizeLength := 0
	switch frameContentSizeFlag {
	case 0:
		if singleSegment {
			frameContentSizeLength = 1
		}
	case 1:
		frameContentSizeLength = 2
	case 2:
		frameContentSizeLength = 4
	case 3:
		frameContentSizeLength = 8
	}
	windowDescriptorLength := 1
	if singleSegment {
		windowDescriptorLength = 0
	}
	remainingHeaderLength := windowDescriptorLength + dictionaryIDLength + frameContentSizeLength
	if len(frame)-offset < remainingHeaderLength {
		return nil, corrupt("zstd payload is truncated inside the frame header")
	}
	offset += remainingHeaderLength
	blockTypes := make([]string, 0, 1)
	for {
		if len(frame)-offset < 3 {
			return nil, corrupt("zstd payload is truncated before a block header")
		}
		blockHeader := uint32(frame[offset]) | uint32(frame[offset+1])<<8 | uint32(frame[offset+2])<<16
		offset += 3
		lastBlock := blockHeader&1 != 0
		blockType := (blockHeader >> 1) & 0x03
		blockSize := int(blockHeader >> 3)
		if blockType == 3 {
			return nil, corrupt("zstd block type is reserved")
		}
		switch blockType {
		case 0:
			blockTypes = append(blockTypes, "raw")
		case 1:
			blockTypes = append(blockTypes, "rle")
		case 2:
			blockTypes = append(blockTypes, "compressed")
		}
		contentLength := blockSize
		if blockType == 1 {
			contentLength = 1
		}
		if len(frame)-offset < contentLength {
			return nil, corrupt("zstd payload is truncated inside block content")
		}
		offset += contentLength
		if lastBlock {
			break
		}
	}
	if contentChecksum {
		if len(frame)-offset < 4 {
			return nil, corrupt("zstd payload is truncated before its content checksum")
		}
		offset += 4
	}
	if offset != len(frame) {
		return nil, corrupt("zstd payload has trailing bytes after its single data frame")
	}
	return blockTypes, nil
}

func evaluateSharedValidateTDBTAR1(operation map[string]any) (any, error) {
	archiveText, err := requiredOperationString(operation, "archiveBase64")
	if err != nil {
		return nil, err
	}
	archive, err := base64.StdEncoding.DecodeString(archiveText)
	if err != nil {
		return nil, err
	}
	members, err := core.ValidateTDBTAR1(bytes.NewReader(archive))
	if err != nil {
		return nil, err
	}
	entries := make([]any, 0, len(members))
	offset := 512
	for _, member := range members {
		entries = append(entries, map[string]any{
			"name":       member.Name,
			"byteLength": int(member.Size),
			"dataOffset": offset,
		})
		padded := int((member.Size + 511) / 512 * 512)
		offset += 512 + padded
	}
	return map[string]any{"valid": true, "byteLength": len(archive), "entries": entries}, nil
}

// conformanceZstdCodec is the real streaming zstd adapter used by the Go TCK.
// It lives outside core so core retains zero external dependencies while the
// conformance harness verifies ordinary compressed zstd frames, not merely a
// raw/RLE subset.
type conformanceZstdCodec struct{}

var conformanceZstdOnce sync.Once
var conformanceZstdErr error

func ensureConformanceZstdCodec() error {
	conformanceZstdOnce.Do(func() {
		conformanceZstdErr = core.RegisterCompressionCodec("zstd", conformanceZstdCodec{})
		// transfer.EnsureZstdCodec installs the same byte-compatible transformer in
		// control-plane integration tests. Codec registration is process-global, so
		// an already-registered compatible zstd hook is success for conformance.
		if conformanceZstdErr != nil && strings.Contains(conformanceZstdErr.Error(), "already registered") {
			conformanceZstdErr = nil
		}
	})
	return conformanceZstdErr
}

func (conformanceZstdCodec) NewWriter(dst io.Writer) (io.WriteCloser, error) {
	transformed := newZstdCompressedBlockWriter(dst)
	encoder, err := zstd.NewWriter(transformed, zstd.WithEncoderConcurrency(1))
	if err != nil {
		return nil, err
	}
	return &conformanceZstdWriter{encoder: encoder, transformed: transformed}, nil
}

type conformanceZstdWriter struct {
	encoder     *zstd.Encoder
	transformed *zstdCompressedBlockWriter
}

func (w *conformanceZstdWriter) Write(p []byte) (int, error) {
	return w.encoder.Write(p)
}

func (w *conformanceZstdWriter) Close() error {
	closeErr := w.encoder.Close()
	if err := w.transformed.finish(); closeErr == nil && err != nil {
		closeErr = err
	}
	return closeErr
}

type zstdCompressedBlockState uint8

const (
	zstdCompressedStateMagic zstdCompressedBlockState = iota
	zstdCompressedStateDescriptor
	zstdCompressedStateFrameHeader
	zstdCompressedStateBlockHeader
	zstdCompressedStateBlockContent
	zstdCompressedStateChecksum
	zstdCompressedStateDone
)

type zstdCompressedBlockWriter struct {
	dst                   io.Writer
	state                 zstdCompressedBlockState
	small                 [18]byte
	smallLength           int
	smallNeeded           int
	remainingBlockContent int
	lastBlock             bool
	contentChecksum       bool
	rleBlock              bool
	err                   error
}

func newZstdCompressedBlockWriter(dst io.Writer) *zstdCompressedBlockWriter {
	return &zstdCompressedBlockWriter{dst: dst, state: zstdCompressedStateMagic, smallNeeded: 4}
}

func (w *zstdCompressedBlockWriter) Write(p []byte) (int, error) {
	if w.err != nil {
		return 0, w.err
	}
	consumed := 0
	for consumed < len(p) {
		if w.state == zstdCompressedStateDone {
			w.err = errors.New("zstd payload has trailing bytes after its single data frame")
			return consumed, w.err
		}
		if w.state == zstdCompressedStateBlockContent {
			count := min(w.remainingBlockContent, len(p)-consumed)
			chunk := p[consumed : consumed+count]
			if w.rleBlock {
				for _, value := range chunk {
					if err := w.writeAll([]byte{value, 0}); err != nil {
						w.err = err
						return consumed, err
					}
					consumed++
					w.remainingBlockContent--
				}
			} else {
				if err := w.writeAll(chunk); err != nil {
					w.err = err
					return consumed, err
				}
				consumed += count
				w.remainingBlockContent -= count
			}
			if w.remainingBlockContent == 0 {
				w.finishBlock()
			}
			continue
		}

		count := min(w.smallNeeded-w.smallLength, len(p)-consumed)
		copy(w.small[w.smallLength:], p[consumed:consumed+count])
		w.smallLength += count
		consumed += count
		if w.smallLength == w.smallNeeded {
			if err := w.processSmallInput(); err != nil {
				w.err = err
				return consumed, err
			}
		}
	}
	return consumed, nil
}

func (w *zstdCompressedBlockWriter) finish() error {
	if w.err != nil {
		return w.err
	}
	if w.state != zstdCompressedStateDone {
		return errors.New("zstd payload is truncated before the end of its single data frame")
	}
	return nil
}

func (w *zstdCompressedBlockWriter) resetSmallInput(state zstdCompressedBlockState, needed int) {
	w.state = state
	w.smallLength = 0
	w.smallNeeded = needed
}

func (w *zstdCompressedBlockWriter) processSmallInput() error {
	switch w.state {
	case zstdCompressedStateMagic:
		if w.small[0] != 0x28 || w.small[1] != 0xb5 || w.small[2] != 0x2f || w.small[3] != 0xfd {
			return errors.New("zstd payload does not start with the zstd data-frame magic number")
		}
		if err := w.writeAll(w.small[:w.smallLength]); err != nil {
			return err
		}
		w.resetSmallInput(zstdCompressedStateDescriptor, 1)
		return nil
	case zstdCompressedStateDescriptor:
		descriptor := w.small[0]
		if descriptor&0x08 != 0 {
			return errors.New("zstd frame header reserved bit is nonzero")
		}
		frameContentSizeFlag := descriptor >> 6
		singleSegment := descriptor&0x20 != 0
		w.contentChecksum = descriptor&0x04 != 0
		dictionaryIDFlag := descriptor & 0x03
		dictionaryIDLength := 0
		switch dictionaryIDFlag {
		case 1:
			dictionaryIDLength = 1
		case 2:
			dictionaryIDLength = 2
		case 3:
			dictionaryIDLength = 4
		}
		frameContentSizeLength := 0
		switch frameContentSizeFlag {
		case 0:
			if singleSegment {
				frameContentSizeLength = 1
			}
		case 1:
			frameContentSizeLength = 2
		case 2:
			frameContentSizeLength = 4
		case 3:
			frameContentSizeLength = 8
		}
		windowDescriptorLength := 1
		if singleSegment {
			windowDescriptorLength = 0
		}
		if err := w.writeAll(w.small[:w.smallLength]); err != nil {
			return err
		}
		remainingHeaderLength := windowDescriptorLength + dictionaryIDLength + frameContentSizeLength
		if remainingHeaderLength == 0 {
			w.resetSmallInput(zstdCompressedStateBlockHeader, 3)
		} else {
			w.resetSmallInput(zstdCompressedStateFrameHeader, remainingHeaderLength)
		}
		return nil
	case zstdCompressedStateFrameHeader:
		if err := w.writeAll(w.small[:w.smallLength]); err != nil {
			return err
		}
		w.resetSmallInput(zstdCompressedStateBlockHeader, 3)
		return nil
	case zstdCompressedStateBlockHeader:
		return w.processBlockHeader()
	case zstdCompressedStateChecksum:
		if err := w.writeAll(w.small[:w.smallLength]); err != nil {
			return err
		}
		w.state = zstdCompressedStateDone
		return nil
	default:
		return errors.New("invalid strict zstd transformer state")
	}
}

func (w *zstdCompressedBlockWriter) processBlockHeader() error {
	blockHeader := uint32(w.small[0]) | uint32(w.small[1])<<8 | uint32(w.small[2])<<16
	w.lastBlock = blockHeader&1 != 0
	blockType := (blockHeader >> 1) & 0x03
	blockSize := int(blockHeader >> 3)
	if blockType == 3 {
		return errors.New("zstd block type is reserved")
	}
	w.rleBlock = blockType == 1
	if !w.rleBlock {
		if err := w.writeAll(w.small[:w.smallLength]); err != nil {
			return err
		}
		w.remainingBlockContent = blockSize
	} else {
		literalsHeader := rleZstdLiteralsHeader(blockSize)
		contentLength := len(literalsHeader) + 2
		last := uint32(0)
		if w.lastBlock {
			last = 1
		}
		transformedHeader := uint32(contentLength)<<3 | uint32(2)<<1 | last
		out := []byte{byte(transformedHeader), byte(transformedHeader >> 8), byte(transformedHeader >> 16)}
		out = append(out, literalsHeader...)
		if err := w.writeAll(out); err != nil {
			return err
		}
		w.remainingBlockContent = 1
	}
	w.smallLength = 0
	w.smallNeeded = 3
	if w.remainingBlockContent == 0 {
		w.finishBlock()
	} else {
		w.state = zstdCompressedStateBlockContent
	}
	return nil
}

func (w *zstdCompressedBlockWriter) finishBlock() {
	w.rleBlock = false
	if !w.lastBlock {
		w.resetSmallInput(zstdCompressedStateBlockHeader, 3)
		return
	}
	if w.contentChecksum {
		w.resetSmallInput(zstdCompressedStateChecksum, 4)
	} else {
		w.state = zstdCompressedStateDone
	}
}

func (w *zstdCompressedBlockWriter) writeAll(p []byte) error {
	for len(p) > 0 {
		n, err := w.dst.Write(p)
		if n > 0 {
			p = p[n:]
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

func rleZstdLiteralsHeader(size int) []byte {
	const literalsBlockRLE = 1
	switch {
	case size < 16:
		return []byte{byte(literalsBlockRLE | size<<3)}
	case size < 4096:
		value := literalsBlockRLE | 1<<2 | size<<4
		return []byte{byte(value), byte(value >> 8)}
	default:
		value := literalsBlockRLE | 3<<2 | size<<4
		return []byte{byte(value), byte(value >> 8), byte(value >> 16)}
	}
}

func (conformanceZstdCodec) NewReader(src io.Reader) (io.ReadCloser, error) {
	decoder, err := zstd.NewReader(src, zstd.WithDecoderConcurrency(1))
	if err != nil {
		return nil, err
	}
	return decoder.IOReadCloser(), nil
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
