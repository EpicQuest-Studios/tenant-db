package core

import (
	"context"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"
)

const privacyRedactionReplacement = "[redacted]"

// PrivacyRedactor redacts deployment/application supplied sensitive values
// (normally raw TenantId values and application secret references) from
// observability strings. It deliberately does not attempt natural-language PII
// inference: callers must classify privacy-sensitive values at the trust
// boundary. Keys are filtered independently for machine labels/fields whose
// names indicate SQL, bind values, row payloads, secrets, or raw tenant IDs.
type PrivacyRedactor struct {
	sensitive     []string
	forbiddenKeys map[string]bool
}

// NewPrivacyRedactor constructs a redactor. Empty sensitive values are ignored.
// The replacement is fixed so tests can prove that the original value is not
// even partially preserved.
func NewPrivacyRedactor(sensitiveValues ...string) *PrivacyRedactor {
	unique := make(map[string]bool)
	for _, value := range sensitiveValues {
		if value != "" {
			unique[value] = true
		}
	}
	sensitive := make([]string, 0, len(unique))
	for value := range unique {
		sensitive = append(sensitive, value)
	}
	// Replace longest first so overlapping IDs cannot leave a suffix of the
	// longer sensitive value behind.
	sort.Slice(sensitive, func(i, j int) bool { return len(sensitive[i]) > len(sensitive[j]) })
	return &PrivacyRedactor{sensitive: sensitive, forbiddenKeys: defaultForbiddenObservabilityKeys()}
}

func defaultForbiddenObservabilityKeys() map[string]bool {
	keys := []string{
		"tenantid", "tenant_id", "rawtenantid", "raw_tenant_id",
		"sql", "sqltext", "query", "querysql", "statement",
		"bind", "binds", "bindvalue", "bindvalues", "parameter", "parameters",
		"row", "rows", "rowpayload", "payload", "exportcontents", "backupcontents",
		"secret", "secretkey", "password", "privatekey", "keymaterial", "datakey", "plaintextdatakey",
	}
	out := make(map[string]bool, len(keys))
	for _, key := range keys {
		out[key] = true
	}
	return out
}

func normalizeObservabilityKey(key string) string {
	key = strings.ToLower(strings.TrimSpace(key))
	key = strings.ReplaceAll(key, "-", "")
	key = strings.ReplaceAll(key, ".", "")
	return key
}

// AllowObservabilityKey reports whether a metric/log/audit field key is safe
// under the default privacy classification. tenantKey, keyId, artifactId, and
// operationId are allowed because they are pseudonymous/custody references.
func (r *PrivacyRedactor) AllowObservabilityKey(key string) bool {
	normalized := normalizeObservabilityKey(key)
	if normalized == "tenantkey" || normalized == "keyid" || normalized == "artifactid" || normalized == "operationid" {
		return true
	}
	if r != nil && len(r.forbiddenKeys) != 0 {
		return !r.forbiddenKeys[normalized]
	}
	return !defaultForbiddenObservabilityKeys()[normalized]
}

// RedactString replaces every configured sensitive value. The input is returned
// unchanged when no sensitive value is present.
func (r *PrivacyRedactor) RedactString(input string) string {
	if r == nil {
		return input
	}
	out := input
	for _, sensitive := range r.sensitive {
		out = strings.ReplaceAll(out, sensitive, privacyRedactionReplacement)
	}
	return out
}

// ContainsSensitiveValue reports whether input contains any configured exact
// sensitive value. It never returns or logs the sensitive value itself.
func (r *PrivacyRedactor) ContainsSensitiveValue(input string) bool {
	if r == nil {
		return false
	}
	for _, sensitive := range r.sensitive {
		if strings.Contains(input, sensitive) {
			return true
		}
	}
	return false
}

// ScanObservability returns privacy violation paths without including the
// offending sensitive values. It scans keys and string values recursively and
// is used by audit/log/metric conformance tests.
func (r *PrivacyRedactor) ScanObservability(value any) []string {
	violations := make([]string, 0)
	var walk func(path string, v any)
	walk = func(path string, v any) {
		switch typed := v.(type) {
		case string:
			if r != nil && r.ContainsSensitiveValue(typed) {
				violations = append(violations, path+":sensitive-value")
			}
		case map[string]string:
			keys := make([]string, 0, len(typed))
			for key := range typed {
				keys = append(keys, key)
			}
			sort.Strings(keys)
			for _, key := range keys {
				child := path + "." + key
				if r != nil && !r.AllowObservabilityKey(key) {
					violations = append(violations, child+":forbidden-key")
				}
				walk(child, typed[key])
			}
		case map[string]any:
			keys := make([]string, 0, len(typed))
			for key := range typed {
				keys = append(keys, key)
			}
			sort.Strings(keys)
			for _, key := range keys {
				child := path + "." + key
				if r != nil && !r.AllowObservabilityKey(key) {
					violations = append(violations, child+":forbidden-key")
				}
				walk(child, typed[key])
			}
		case JSONObject:
			walk(path, map[string]any(typed))
		case []string:
			for i, item := range typed {
				walk(fmt.Sprintf("%s[%d]", path, i), item)
			}
		case []any:
			for i, item := range typed {
				walk(fmt.Sprintf("%s[%d]", path, i), item)
			}
		default:
			valueOf := reflect.ValueOf(v)
			if !valueOf.IsValid() {
				return
			}
			for valueOf.Kind() == reflect.Pointer || valueOf.Kind() == reflect.Interface {
				if valueOf.IsNil() {
					return
				}
				valueOf = valueOf.Elem()
			}
			switch valueOf.Kind() {
			case reflect.Struct:
				typeOf := valueOf.Type()
				for i := 0; i < valueOf.NumField(); i++ {
					fieldInfo := typeOf.Field(i)
					if fieldInfo.PkgPath != "" {
						continue
					}
					name := strings.Split(fieldInfo.Tag.Get("json"), ",")[0]
					if name == "" || name == "-" {
						name = fieldInfo.Name
					}
					child := path + "." + name
					if r != nil && !r.AllowObservabilityKey(name) {
						// A nil/raw-absent optional field is not a violation; a populated
						// forbidden key is. Struct scanning is evidence-only and never
						// includes the value in the violation path.
						field := valueOf.Field(i)
						populated := true
						if field.Kind() == reflect.Pointer || field.Kind() == reflect.Interface || field.Kind() == reflect.Slice || field.Kind() == reflect.Map {
							populated = !field.IsNil()
						} else if field.Kind() == reflect.String {
							populated = field.String() != ""
						}
						if populated {
							violations = append(violations, child+":forbidden-key")
						}
					}
					walk(child, valueOf.Field(i).Interface())
				}
			case reflect.Slice, reflect.Array:
				for i := 0; i < valueOf.Len(); i++ {
					walk(fmt.Sprintf("%s[%d]", path, i), valueOf.Index(i).Interface())
				}
			}
		}
	}
	walk("$", value)
	return violations
}

// RedactingAuditSink redacts configured sensitive values before delegating to
// another append-oriented sink. Forbidden observability keys in nested values
// cause an error rather than silent emission; string fields themselves are
// redacted because raw tenant IDs are sometimes operationally necessary in a
// caller's input but never permissible in the stored audit event.
type RedactingAuditSink struct {
	Delegate AuditSink
	Redactor *PrivacyRedactor
}

func (s RedactingAuditSink) AppendAuditEvent(ctx context.Context, event AuditEvent) error {
	redactor := s.Redactor
	if redactor == nil {
		redactor = NewPrivacyRedactor()
	}
	clone := event
	if clone.Reason != nil {
		redacted := redactor.RedactString(*clone.Reason)
		clone.Reason = &redacted
	}
	if clone.EvidenceHash != nil {
		redacted := redactor.RedactString(*clone.EvidenceHash)
		clone.EvidenceHash = &redacted
	}
	if violations := redactor.ScanObservability(clone); len(violations) != 0 {
		// The scan above intentionally sees the redacted clone. A violation here
		// means structural/key leakage rather than a raw exact token.
		return fmt.Errorf("audit event violates privacy redaction policy")
	}
	if s.Delegate == nil {
		return nil
	}
	return s.Delegate.AppendAuditEvent(ctx, clone)
}

func (s RedactingAuditSink) Flush(ctx context.Context) error {
	if s.Delegate != nil {
		return s.Delegate.Flush(ctx)
	}
	return nil
}

func (s RedactingAuditSink) Close(ctx context.Context) error {
	if s.Delegate != nil {
		return s.Delegate.Close(ctx)
	}
	return nil
}

// RedactingLogHook applies the same key/value privacy policy to ordinary logs.
type RedactingLogHook struct {
	Delegate LogHook
	Redactor *PrivacyRedactor
}

func (h RedactingLogHook) Log(ctx context.Context, level, message string, fields map[string]string) {
	redactor := h.Redactor
	if redactor == nil {
		redactor = NewPrivacyRedactor()
	}
	redactedFields := make(map[string]string, len(fields))
	for key, value := range fields {
		if !redactor.AllowObservabilityKey(key) {
			continue
		}
		redactedFields[key] = redactor.RedactString(value)
	}
	if h.Delegate != nil {
		h.Delegate.Log(ctx, level, redactor.RedactString(message), redactedFields)
	}
}

// RedactingMetricsHook applies the same key/value privacy policy to metrics.
type RedactingMetricsHook struct {
	Delegate MetricsHook
	Redactor *PrivacyRedactor
}

func (h RedactingMetricsHook) redactLabels(labels map[string]string) map[string]string {
	redactor := h.Redactor
	if redactor == nil {
		redactor = NewPrivacyRedactor()
	}
	out := make(map[string]string, len(labels))
	for key, value := range labels {
		if !redactor.AllowObservabilityKey(key) {
			continue
		}
		out[key] = redactor.RedactString(value)
	}
	return out
}

func (h RedactingMetricsHook) Observe(ctx context.Context, name string, value float64, labels map[string]string) {
	if h.Delegate != nil {
		h.Delegate.Observe(ctx, name, value, h.redactLabels(labels))
	}
}

func (h RedactingMetricsHook) Increment(ctx context.Context, name string, labels map[string]string) {
	if h.Delegate != nil {
		h.Delegate.Increment(ctx, name, h.redactLabels(labels))
	}
}

// MemoryAuditSink is a concurrency-safe test/embedded audit sink. It stores
// only the structured events handed to it and never serializes unsafe causes or
// row payloads.
type MemoryAuditSink struct {
	mu     sync.Mutex
	events []AuditEvent
	closed bool
}

func NewMemoryAuditSink() *MemoryAuditSink { return &MemoryAuditSink{} }

func (s *MemoryAuditSink) AppendAuditEvent(ctx context.Context, event AuditEvent) error {
	if err := ContextError("audit.memory.append", contextOrNil(ctx).Err()); err != nil {
		return err
	}
	if err := event.Validate(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return NewError(ErrorCodeDatabaseClosed, "audit.memory.append", "audit sink is closed", false)
	}
	s.events = append(s.events, event)
	return nil
}

func (s *MemoryAuditSink) Flush(ctx context.Context) error {
	return ContextError("audit.memory.flush", contextOrNil(ctx).Err())
}

func (s *MemoryAuditSink) Close(ctx context.Context) error {
	if err := ContextError("audit.memory.close", contextOrNil(ctx).Err()); err != nil {
		return err
	}
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	return nil
}

func (s *MemoryAuditSink) Events() []AuditEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]AuditEvent(nil), s.events...)
}

func contextOrNil(ctx context.Context) context.Context {
	if ctx != nil {
		return ctx
	}
	return context.Background()
}

// NewAuditEvent constructs a validated privacy-minimized audit event with a
// UUIDv7 event identifier and millisecond-precision UTC timestamp.
func NewAuditEvent(eventType, actorRef string, outcome AuditOutcome, privacyClass AuditPrivacyClass, now time.Time) (AuditEvent, error) {
	id, err := NewUUIDv7()
	if err != nil {
		return AuditEvent{}, err
	}
	event := AuditEvent{
		EventId: id, EventType: eventType, ActorRef: actorRef, Outcome: outcome,
		PrivacyClass: privacyClass, CreatedAt: now.UTC().Truncate(time.Millisecond),
	}
	if err := event.Validate(); err != nil {
		return AuditEvent{}, err
	}
	if err := outcome.Validate(); err != nil {
		return AuditEvent{}, err
	}
	if err := privacyClass.Validate(); err != nil {
		return AuditEvent{}, err
	}
	return event, nil
}
