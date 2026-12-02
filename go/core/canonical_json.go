package core

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

var (
	timeType     = reflect.TypeOf(time.Time{})
	durationType = reflect.TypeOf(time.Duration(0))
	numberType   = reflect.TypeOf(json.Number(""))
)

type canonicalJSONDecodable interface {
	decodeCanonicalJSON(any) error
}

// MarshalCanonical serializes v using the tenant-db canonical JSON profile:
// UTF-8, no insignificant whitespace, lexicographically sorted object keys,
// decimal-string int64/duration values, and millisecond UTC timestamps.
func MarshalCanonical(v any) ([]byte, error) {
	var buf bytes.Buffer
	if err := appendCanonicalValue(&buf, reflect.ValueOf(v), true); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// UnmarshalCanonical parses JSON, rejects duplicate object keys, strictly
// rejects unknown fields in typed v1 records, and decodes canonical scalar
// representations into out. Out must be a non-nil pointer.
func UnmarshalCanonical(data []byte, out any) error {
	if out == nil {
		return errors.New("canonical json: output must be a non-nil pointer")
	}
	rv := reflect.ValueOf(out)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return errors.New("canonical json: output must be a non-nil pointer")
	}
	root, err := parseJSONValueTree(data)
	if err != nil {
		return err
	}
	if decoder, ok := out.(canonicalJSONDecodable); ok {
		return decoder.decodeCanonicalJSON(root)
	}
	return decodeCanonicalValue(root, rv.Elem(), "$")
}

// CanonicalizeJSON parses JSON and emits its canonical representation. Object
// input order and whitespace do not affect equality; duplicate keys are rejected.
func CanonicalizeJSON(data []byte) ([]byte, error) {
	root, err := parseJSONValueTree(data)
	if err != nil {
		return nil, err
	}
	return MarshalCanonical(root)
}

// CanonicalEqual reports whether two values have identical canonical JSON.
func CanonicalEqual(a, b any) (bool, error) {
	ab, err := MarshalCanonical(a)
	if err != nil {
		return false, err
	}
	bb, err := MarshalCanonical(b)
	if err != nil {
		return false, err
	}
	return bytes.Equal(ab, bb), nil
}

// FormatCanonicalTimestamp formats an instant in UTC with exactly three
// fractional digits. Sub-millisecond precision is rejected rather than silently
// truncated because canonical equality must not hide distinct instants.
func FormatCanonicalTimestamp(t time.Time) (string, error) {
	if t.Nanosecond()%int(time.Millisecond) != 0 {
		return "", fmt.Errorf("canonical timestamp has non-millisecond precision")
	}
	if year := t.UTC().Year(); year < 0 || year > 9999 {
		return "", fmt.Errorf("canonical timestamp year %d is outside [0,9999]", year)
	}
	return t.UTC().Format("2006-01-02T15:04:05.000Z"), nil
}

// ParseCanonicalTimestamp parses the exact YYYY-MM-DDTHH:MM:SS.sssZ profile.
func ParseCanonicalTimestamp(value string) (time.Time, error) {
	if len(value) != len("2006-01-02T15:04:05.000Z") {
		return time.Time{}, fmt.Errorf("canonical timestamp %q has invalid length", value)
	}
	t, err := time.Parse("2006-01-02T15:04:05.000Z", value)
	if err != nil {
		return time.Time{}, fmt.Errorf("invalid canonical timestamp: %w", err)
	}
	return t, nil
}

// FormatCanonicalDuration formats a duration as a decimal string of signed
// nanoseconds. This is the binding-defined language-neutral representation for
// SPEC.md duration fields in canonical JSON v1.
func FormatCanonicalDuration(d time.Duration) string {
	return strconv.FormatInt(int64(d), 10)
}

// ParseCanonicalDuration parses a canonical decimal nanosecond string.
func ParseCanonicalDuration(value string) (time.Duration, error) {
	n, err := parseCanonicalInt64String(value)
	if err != nil {
		return 0, fmt.Errorf("invalid canonical duration: %w", err)
	}
	return time.Duration(n), nil
}

func parseJSONValueTree(data []byte) (any, error) {
	if !utf8.Valid(data) {
		return nil, errors.New("canonical json: input is not valid UTF-8")
	}
	if err := validateJSONUnicodeEscapes(data); err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	tok, err := dec.Token()
	if err != nil {
		return nil, fmt.Errorf("canonical json parse: %w", err)
	}
	v, err := parseJSONTokenValue(dec, tok)
	if err != nil {
		return nil, err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return nil, errors.New("canonical json: trailing top-level value")
		}
		return nil, fmt.Errorf("canonical json trailing input: %w", err)
	}
	return v, nil
}

// validateJSONUnicodeEscapes rejects lone surrogate escape pairs before
// encoding/json normalizes them to U+FFFD. UTF-8 validity is checked separately;
// this scanner is concerned only with the six-byte \uXXXX escape form inside
// JSON strings. Escape-syntax errors are left to the JSON parser.
func validateJSONUnicodeEscapes(data []byte) error {
	inString := false
	for i := 0; i < len(data); i++ {
		c := data[i]
		if !inString {
			if c == '"' {
				inString = true
			}
			continue
		}
		if c == '"' {
			inString = false
			continue
		}
		if c != '\\' || i+1 >= len(data) {
			continue
		}
		if data[i+1] != 'u' {
			i++
			continue
		}
		if i+6 > len(data) {
			return nil
		}
		first, ok := parseHexCodeUnit(data[i+2 : i+6])
		if !ok {
			i++
			continue
		}
		end := i + 6
		if first >= 0xd800 && first <= 0xdbff {
			if end+6 <= len(data) && data[end] == '\\' && data[end+1] == 'u' {
				second, secondOK := parseHexCodeUnit(data[end+2 : end+6])
				if secondOK && second >= 0xdc00 && second <= 0xdfff {
					i = end + 5
					continue
				}
			}
			return errors.New("canonical json: JSON string contains a lone high Unicode surrogate escape")
		}
		if first >= 0xdc00 && first <= 0xdfff {
			return errors.New("canonical json: JSON string contains a lone low Unicode surrogate escape")
		}
		i = end - 1
	}
	return nil
}

func parseHexCodeUnit(text []byte) (int, bool) {
	if len(text) != 4 {
		return 0, false
	}
	value := 0
	for _, c := range text {
		value <<= 4
		switch {
		case c >= '0' && c <= '9':
			value += int(c - '0')
		case c >= 'a' && c <= 'f':
			value += int(c-'a') + 10
		case c >= 'A' && c <= 'F':
			value += int(c-'A') + 10
		default:
			return 0, false
		}
	}
	return value, true
}

func parseJSONTokenValue(dec *json.Decoder, tok json.Token) (any, error) {
	switch t := tok.(type) {
	case json.Delim:
		switch t {
		case '{':
			obj := make(map[string]any)
			for dec.More() {
				ktok, err := dec.Token()
				if err != nil {
					return nil, fmt.Errorf("canonical json object key: %w", err)
				}
				key, ok := ktok.(string)
				if !ok {
					return nil, errors.New("canonical json: object key is not a string")
				}
				if _, exists := obj[key]; exists {
					return nil, fmt.Errorf("canonical json: duplicate object key %q", key)
				}
				vtok, err := dec.Token()
				if err != nil {
					return nil, fmt.Errorf("canonical json object value: %w", err)
				}
				val, err := parseJSONTokenValue(dec, vtok)
				if err != nil {
					return nil, err
				}
				obj[key] = val
			}
			end, err := dec.Token()
			if err != nil {
				return nil, fmt.Errorf("canonical json object end: %w", err)
			}
			if end != json.Delim('}') {
				return nil, errors.New("canonical json: malformed object end")
			}
			return obj, nil
		case '[':
			arr := make([]any, 0)
			for dec.More() {
				vtok, err := dec.Token()
				if err != nil {
					return nil, fmt.Errorf("canonical json array value: %w", err)
				}
				val, err := parseJSONTokenValue(dec, vtok)
				if err != nil {
					return nil, err
				}
				arr = append(arr, val)
			}
			end, err := dec.Token()
			if err != nil {
				return nil, fmt.Errorf("canonical json array end: %w", err)
			}
			if end != json.Delim(']') {
				return nil, errors.New("canonical json: malformed array end")
			}
			return arr, nil
		default:
			return nil, fmt.Errorf("canonical json: unexpected delimiter %q", t)
		}
	case string:
		if !utf8.ValidString(t) {
			return nil, errors.New("canonical json: string is not valid UTF-8")
		}
		return t, nil
	case json.Number:
		f, err := parseBinary64JSONNumber(t.String())
		if err != nil {
			return nil, fmt.Errorf("canonical json number %q: %w", t.String(), err)
		}
		return f, nil
	case bool, nil:
		return t, nil
	default:
		return nil, fmt.Errorf("canonical json: unsupported token %T", tok)
	}
}

func appendCanonicalValue(buf *bytes.Buffer, rv reflect.Value, allowNull bool) error {
	if !rv.IsValid() {
		if !allowNull {
			return errors.New("canonical json: null is not permitted here")
		}
		buf.WriteString("null")
		return nil
	}
	if rv.Kind() == reflect.Interface {
		if rv.IsNil() {
			if !allowNull {
				return errors.New("canonical json: null is not permitted here")
			}
			buf.WriteString("null")
			return nil
		}
		return appendCanonicalValue(buf, rv.Elem(), allowNull)
	}
	if rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			if !allowNull {
				return errors.New("canonical json: null is not permitted here")
			}
			buf.WriteString("null")
			return nil
		}
		return appendCanonicalValue(buf, rv.Elem(), allowNull)
	}

	if rv.CanInterface() {
		if converter, ok := rv.Interface().(interface{ canonicalWire() any }); ok {
			return appendCanonicalValue(buf, reflect.ValueOf(converter.canonicalWire()), allowNull)
		}
		if validator, ok := rv.Interface().(interface{ Validate() error }); ok {
			if err := validator.Validate(); err != nil {
				return fmt.Errorf("canonical json validation for %s: %w", rv.Type(), err)
			}
		}
	}

	t := rv.Type()
	if t == timeType {
		s, err := FormatCanonicalTimestamp(rv.Interface().(time.Time))
		if err != nil {
			return err
		}
		appendJSONString(buf, s)
		return nil
	}
	if t == durationType {
		appendJSONString(buf, FormatCanonicalDuration(rv.Interface().(time.Duration)))
		return nil
	}
	if t == numberType {
		f, err := parseBinary64JSONNumber(rv.Interface().(json.Number).String())
		if err != nil {
			return err
		}
		n, err := formatBinary64JSONNumber(f)
		if err != nil {
			return err
		}
		buf.WriteString(n)
		return nil
	}

	switch rv.Kind() {
	case reflect.Struct:
		return appendCanonicalStruct(buf, rv)
	case reflect.Map:
		return appendCanonicalMap(buf, rv)
	case reflect.Slice, reflect.Array:
		if rv.Kind() == reflect.Slice && rv.IsNil() {
			if !allowNull {
				return errors.New("canonical json: null slice is not permitted here")
			}
			buf.WriteString("null")
			return nil
		}
		buf.WriteByte('[')
		for i := 0; i < rv.Len(); i++ {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := appendCanonicalValue(buf, rv.Index(i), true); err != nil {
				return fmt.Errorf("canonical json array index %d: %w", i, err)
			}
		}
		buf.WriteByte(']')
		return nil
	case reflect.String:
		s := rv.String()
		if !utf8.ValidString(s) {
			return errors.New("canonical json: invalid UTF-8 string")
		}
		appendJSONString(buf, s)
		return nil
	case reflect.Bool:
		if rv.Bool() {
			buf.WriteString("true")
		} else {
			buf.WriteString("false")
		}
		return nil
	case reflect.Int64:
		appendJSONString(buf, strconv.FormatInt(rv.Int(), 10))
		return nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32:
		buf.WriteString(strconv.FormatInt(rv.Int(), 10))
		return nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		u := rv.Uint()
		if u > (1<<53)-1 {
			return fmt.Errorf("canonical json: unsigned integer %d exceeds exact JSON range", u)
		}
		buf.WriteString(strconv.FormatUint(u, 10))
		return nil
	case reflect.Float32, reflect.Float64:
		n, err := formatBinary64JSONNumber(rv.Float())
		if err != nil {
			return err
		}
		buf.WriteString(n)
		return nil
	default:
		return fmt.Errorf("canonical json: unsupported Go type %s", rv.Type())
	}
}

type canonicalStructField struct {
	name      string
	index     int
	omitEmpty bool
}

func canonicalStructFields(t reflect.Type) ([]canonicalStructField, error) {
	if t.Kind() != reflect.Struct {
		return nil, fmt.Errorf("%s is not a struct", t)
	}
	fields := make([]canonicalStructField, 0, t.NumField())
	seen := make(map[string]bool, t.NumField())
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if f.PkgPath != "" {
			return nil, fmt.Errorf("canonical json: struct %s has unexported field %s", t, f.Name)
		}
		if f.Anonymous {
			return nil, fmt.Errorf("canonical json: embedded field %s in %s is unsupported", f.Name, t)
		}
		tag := f.Tag.Get("json")
		if tag == "-" {
			continue
		}
		name := tag
		omit := false
		if comma := strings.IndexByte(name, ','); comma >= 0 {
			opts := name[comma+1:]
			name = name[:comma]
			for _, opt := range strings.Split(opts, ",") {
				if opt == "omitempty" {
					omit = true
				}
			}
		}
		if name == "" {
			name = lowerCamel(f.Name)
		}
		if seen[name] {
			return nil, fmt.Errorf("canonical json: duplicate field name %q in %s", name, t)
		}
		seen[name] = true
		fields = append(fields, canonicalStructField{name: name, index: i, omitEmpty: omit})
	}
	return fields, nil
}

func lowerCamel(s string) string {
	if s == "" {
		return s
	}
	return strings.ToLower(s[:1]) + s[1:]
}

func appendCanonicalStruct(buf *bytes.Buffer, rv reflect.Value) error {
	fields, err := canonicalStructFields(rv.Type())
	if err != nil {
		return err
	}
	type pair struct {
		name string
		val  reflect.Value
	}
	pairs := make([]pair, 0, len(fields))
	for _, f := range fields {
		fv := rv.Field(f.index)
		if f.omitEmpty && isEmptyCanonicalValue(fv) {
			continue
		}
		if isNilLike(fv) && !f.omitEmpty {
			return fmt.Errorf("canonical json: required field %q in %s is nil", f.name, rv.Type())
		}
		pairs = append(pairs, pair{name: f.name, val: fv})
	}
	sort.Slice(pairs, func(i, j int) bool { return pairs[i].name < pairs[j].name })
	buf.WriteByte('{')
	for i, p := range pairs {
		if i > 0 {
			buf.WriteByte(',')
		}
		appendJSONString(buf, p.name)
		buf.WriteByte(':')
		if err := appendCanonicalValue(buf, p.val, false); err != nil {
			return fmt.Errorf("canonical json field %q: %w", p.name, err)
		}
	}
	buf.WriteByte('}')
	return nil
}

func appendCanonicalMap(buf *bytes.Buffer, rv reflect.Value) error {
	if rv.Type().Key().Kind() != reflect.String {
		return fmt.Errorf("canonical json: map key type %s is not string", rv.Type().Key())
	}
	if rv.IsNil() {
		buf.WriteString("null")
		return nil
	}
	keys := rv.MapKeys()
	sort.Slice(keys, func(i, j int) bool { return keys[i].String() < keys[j].String() })
	buf.WriteByte('{')
	for i, key := range keys {
		if i > 0 {
			buf.WriteByte(',')
		}
		appendJSONString(buf, key.String())
		buf.WriteByte(':')
		if err := appendCanonicalValue(buf, rv.MapIndex(key), true); err != nil {
			return fmt.Errorf("canonical json object key %q: %w", key.String(), err)
		}
	}
	buf.WriteByte('}')
	return nil
}

func isNilLike(v reflect.Value) bool {
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Map, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}

func isEmptyCanonicalValue(v reflect.Value) bool {
	switch v.Kind() {
	case reflect.Map, reflect.Slice:
		// Presence is significant in canonical control-plane documents. A nil
		// map/slice means the optional member is absent, while a non-nil empty
		// map/slice is explicit empty data and must round-trip as {} or [].
		return v.IsNil()
	case reflect.Array, reflect.String:
		return v.Len() == 0
	case reflect.Bool:
		return !v.Bool()
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return v.Int() == 0
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return v.Uint() == 0
	case reflect.Float32, reflect.Float64:
		return v.Float() == 0
	case reflect.Interface, reflect.Pointer:
		return v.IsNil()
	case reflect.Struct:
		return v.IsZero()
	}
	return false
}

func appendJSONString(buf *bytes.Buffer, s string) {
	const hexDigits = "0123456789abcdef"
	buf.WriteByte('"')
	for _, r := range s {
		switch r {
		case '"':
			buf.WriteString(`\"`)
		case '\\':
			buf.WriteString(`\\`)
		case '\b':
			buf.WriteString(`\b`)
		case '\f':
			buf.WriteString(`\f`)
		case '\n':
			buf.WriteString(`\n`)
		case '\r':
			buf.WriteString(`\r`)
		case '\t':
			buf.WriteString(`\t`)
		default:
			if r < 0x20 {
				buf.WriteString(`\u00`)
				buf.WriteByte(hexDigits[byte(r)>>4])
				buf.WriteByte(hexDigits[byte(r)&0xf])
			} else {
				var tmp [utf8.UTFMax]byte
				n := utf8.EncodeRune(tmp[:], r)
				buf.Write(tmp[:n])
			}
		}
	}
	buf.WriteByte('"')
}

const maxExactJSONInteger = float64((int64(1) << 53) - 1)

func validJSONNumberSyntax(s string) bool {
	if s == "" {
		return false
	}
	i := 0
	if s[i] == '-' {
		i++
		if i == len(s) {
			return false
		}
	}
	if s[i] == '0' {
		i++
	} else if s[i] >= '1' && s[i] <= '9' {
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
	} else {
		return false
	}
	if i < len(s) && s[i] == '.' {
		i++
		start := i
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
		if i == start {
			return false
		}
	}
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		i++
		if i < len(s) && (s[i] == '+' || s[i] == '-') {
			i++
		}
		start := i
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
		if i == start {
			return false
		}
	}
	return i == len(s)
}

func validateBinary64JSONNumber(f float64) error {
	if math.IsInf(f, 0) || math.IsNaN(f) {
		return errors.New("JSON numbers must be finite IEEE-754 binary64 values")
	}
	if f == 0 && math.Signbit(f) {
		return errors.New("JSON numbers must not be negative zero")
	}
	if math.Trunc(f) == f && math.Abs(f) > maxExactJSONInteger {
		return errors.New("integer JSON numbers outside the exact IEEE-754 safe-integer range are not canonical control-plane values")
	}
	return nil
}

// parseBinary64JSONNumber converts a JSON number token to the same finite
// IEEE-754 binary64 value TypeScript observes. Decimal input may round or
// underflow exactly as JavaScript number parsing does; overflow outside the
// finite binary64 range and negative zero are rejected.
func parseBinary64JSONNumber(s string) (float64, error) {
	if !validJSONNumberSyntax(s) {
		return 0, errors.New("invalid JSON number syntax")
	}
	f, parseErr := strconv.ParseFloat(s, 64)
	if parseErr != nil {
		var numErr *strconv.NumError
		if !errors.As(parseErr, &numErr) || !errors.Is(numErr.Err, strconv.ErrRange) {
			return 0, parseErr
		}
		// ParseFloat returns the rounded zero/subnormal boundary value for
		// underflow even when it reports ErrRange. TypeScript observes the same
		// IEEE-754 rounding. Overflow produces an infinity and is rejected below.
	}
	if err := validateBinary64JSONNumber(f); err != nil {
		return 0, err
	}
	return f, nil
}

// formatBinary64JSONNumber emits the ECMAScript JSON.stringify/Number::toString
// decimal representation used by TypeScript. It uses fixed notation for decimal
// exponents in (-6,21] and exponential notation outside that range, then proves
// the emitted text round-trips to the identical binary64 bit pattern.
func formatBinary64JSONNumber(f float64) (string, error) {
	if err := validateBinary64JSONNumber(f); err != nil {
		return "", err
	}
	if f == 0 {
		return "0", nil
	}
	sign := ""
	magnitude := f
	if f < 0 {
		sign = "-"
		magnitude = -f
	}
	scientific := strconv.FormatFloat(magnitude, 'e', -1, 64)
	eIndex := strings.IndexByte(scientific, 'e')
	if eIndex < 0 {
		return "", fmt.Errorf("cannot format binary64 JSON number %g", f)
	}
	mantissa := scientific[:eIndex]
	exponent, err := strconv.Atoi(scientific[eIndex+1:])
	if err != nil {
		return "", err
	}
	digits := strings.ReplaceAll(mantissa, ".", "")
	point := exponent + 1
	var out string
	if point > -6 && point <= 21 {
		switch {
		case point <= 0:
			out = "0." + strings.Repeat("0", -point) + digits
		case point >= len(digits):
			out = digits + strings.Repeat("0", point-len(digits))
		default:
			out = digits[:point] + "." + digits[point:]
		}
	} else {
		var mantissaOut string
		if len(digits) == 1 {
			mantissaOut = digits
		} else {
			mantissaOut = digits[:1] + "." + digits[1:]
		}
		exponentSign := "+"
		exponentValue := exponent
		if exponentValue < 0 {
			exponentSign = "-"
			exponentValue = -exponentValue
		}
		out = mantissaOut + "e" + exponentSign + strconv.Itoa(exponentValue)
	}
	formatted := sign + out
	roundTrip, err := strconv.ParseFloat(formatted, 64)
	if err != nil || math.Float64bits(roundTrip) != math.Float64bits(f) {
		return "", fmt.Errorf("binary64 JSON number %g does not exactly round-trip through %q", f, formatted)
	}
	return formatted, nil
}

func decodeCanonicalValue(src any, dst reflect.Value, path string) error {
	if !dst.CanSet() {
		return fmt.Errorf("%s: destination is not settable", path)
	}
	decoderType := reflect.TypeOf((*canonicalJSONDecodable)(nil)).Elem()
	if dst.Kind() == reflect.Pointer && dst.Type().Implements(decoderType) {
		if src == nil {
			return fmt.Errorf("%s: null is not permitted by canonical v1 records", path)
		}
		decoded := reflect.New(dst.Type().Elem())
		if err := decoded.Interface().(canonicalJSONDecodable).decodeCanonicalJSON(src); err != nil {
			return err
		}
		dst.Set(decoded)
		return nil
	}
	if dst.CanAddr() {
		if decoder, ok := dst.Addr().Interface().(canonicalJSONDecodable); ok {
			return decoder.decodeCanonicalJSON(src)
		}
	}
	if dst.Kind() == reflect.Pointer {
		if src == nil {
			return fmt.Errorf("%s: null is not permitted by canonical v1 records", path)
		}
		dst.Set(reflect.New(dst.Type().Elem()))
		if err := decodeCanonicalValue(src, dst.Elem(), path); err != nil {
			return err
		}
		return validateDecoded(dst.Elem(), path)
	}
	if dst.Kind() == reflect.Interface {
		if dst.NumMethod() != 0 {
			return fmt.Errorf("%s: non-empty interface target %s unsupported", path, dst.Type())
		}
		normalized := normalizeGenericJSONValue(src)
		if normalized == nil {
			dst.SetZero()
		} else {
			dst.Set(reflect.ValueOf(normalized))
		}
		return nil
	}

	t := dst.Type()
	if t == timeType {
		s, ok := src.(string)
		if !ok {
			return fmt.Errorf("%s: timestamp must be a string", path)
		}
		v, err := ParseCanonicalTimestamp(s)
		if err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		dst.Set(reflect.ValueOf(v))
		return nil
	}
	if t == durationType {
		s, ok := src.(string)
		if !ok {
			return fmt.Errorf("%s: duration must be a decimal nanosecond string", path)
		}
		v, err := ParseCanonicalDuration(s)
		if err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		dst.SetInt(int64(v))
		return nil
	}
	if t == numberType {
		f, ok := src.(float64)
		if !ok {
			return fmt.Errorf("%s: expected JSON number", path)
		}
		n, err := formatBinary64JSONNumber(f)
		if err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		dst.Set(reflect.ValueOf(json.Number(n)))
		return nil
	}

	switch dst.Kind() {
	case reflect.Struct:
		obj, ok := src.(map[string]any)
		if !ok {
			return fmt.Errorf("%s: expected object for %s", path, t)
		}
		return decodeCanonicalStruct(obj, dst, path)
	case reflect.Map:
		obj, ok := src.(map[string]any)
		if !ok {
			return fmt.Errorf("%s: expected object for map", path)
		}
		if dst.Type().Key().Kind() != reflect.String {
			return fmt.Errorf("%s: map key type %s unsupported", path, dst.Type().Key())
		}
		m := reflect.MakeMapWithSize(dst.Type(), len(obj))
		for key, val := range obj {
			ev := reflect.New(dst.Type().Elem()).Elem()
			if dst.Type().Elem().Kind() == reflect.Interface && dst.Type().Elem().NumMethod() == 0 {
				if normalized := normalizeGenericJSONValue(val); normalized != nil {
					ev.Set(reflect.ValueOf(normalized))
				}
			} else {
				if val == nil {
					return fmt.Errorf("%s.%s: null is not permitted in typed object", path, key)
				}
				if err := decodeCanonicalValue(val, ev, path+"."+key); err != nil {
					return err
				}
			}
			m.SetMapIndex(reflect.ValueOf(key), ev)
		}
		dst.Set(m)
		return validateDecoded(dst, path)
	case reflect.Slice:
		arr, ok := src.([]any)
		if !ok {
			return fmt.Errorf("%s: expected array", path)
		}
		s := reflect.MakeSlice(dst.Type(), len(arr), len(arr))
		for i, val := range arr {
			if val == nil {
				return fmt.Errorf("%s[%d]: null is not permitted in typed array", path, i)
			}
			if err := decodeCanonicalValue(val, s.Index(i), fmt.Sprintf("%s[%d]", path, i)); err != nil {
				return err
			}
		}
		dst.Set(s)
		return validateDecoded(dst, path)
	case reflect.Array:
		arr, ok := src.([]any)
		if !ok || len(arr) != dst.Len() {
			return fmt.Errorf("%s: expected array of length %d", path, dst.Len())
		}
		for i, val := range arr {
			if err := decodeCanonicalValue(val, sIndex(dst, i), fmt.Sprintf("%s[%d]", path, i)); err != nil {
				return err
			}
		}
		return validateDecoded(dst, path)
	case reflect.String:
		s, ok := src.(string)
		if !ok {
			return fmt.Errorf("%s: expected string", path)
		}
		dst.SetString(s)
		return validateDecoded(dst, path)
	case reflect.Bool:
		b, ok := src.(bool)
		if !ok {
			return fmt.Errorf("%s: expected boolean", path)
		}
		dst.SetBool(b)
		return nil
	case reflect.Int64:
		s, ok := src.(string)
		if !ok {
			return fmt.Errorf("%s: int64 must be a decimal string", path)
		}
		n, err := parseCanonicalInt64String(s)
		if err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		dst.SetInt(n)
		return validateDecoded(dst, path)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32:
		n, err := canonicalJSONInteger(src, 64)
		if err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		if dst.OverflowInt(n) {
			return fmt.Errorf("%s: integer overflows %s", path, dst.Type())
		}
		dst.SetInt(n)
		return validateDecoded(dst, path)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		n, err := canonicalJSONUnsigned(src)
		if err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		if dst.OverflowUint(n) {
			return fmt.Errorf("%s: unsigned integer overflows %s", path, dst.Type())
		}
		dst.SetUint(n)
		return validateDecoded(dst, path)
	case reflect.Float32, reflect.Float64:
		f, ok := src.(float64)
		if !ok {
			return fmt.Errorf("%s: expected number", path)
		}
		if _, err := formatBinary64JSONNumber(f); err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		if dst.Type().Bits() == 32 {
			f32 := float32(f)
			if float64(f32) != f {
				return fmt.Errorf("%s: number does not round-trip exactly through float32", path)
			}
			dst.SetFloat(float64(f32))
		} else {
			dst.SetFloat(f)
		}
		return nil
	default:
		return fmt.Errorf("%s: unsupported Go type %s", path, dst.Type())
	}
}

func sIndex(v reflect.Value, i int) reflect.Value { return v.Index(i) }

func decodeCanonicalStruct(obj map[string]any, dst reflect.Value, path string) error {
	fields, err := canonicalStructFields(dst.Type())
	if err != nil {
		return err
	}
	byName := make(map[string]canonicalStructField, len(fields))
	for _, f := range fields {
		byName[f.name] = f
	}
	for key := range obj {
		if _, ok := byName[key]; !ok {
			return fmt.Errorf("%s: unknown field %q", path, key)
		}
	}
	for _, f := range fields {
		val, present := obj[f.name]
		if !present {
			if !f.omitEmpty {
				return fmt.Errorf("%s: missing required field %q", path, f.name)
			}
			continue
		}
		if val == nil {
			return fmt.Errorf("%s.%s: null is not permitted; omit optional fields", path, f.name)
		}
		if err := decodeCanonicalValue(val, dst.Field(f.index), path+"."+f.name); err != nil {
			return err
		}
	}
	return validateDecoded(dst, path)
}

func normalizeGenericJSONValue(v any) any {
	switch x := v.(type) {
	case map[string]any:
		m := make(map[string]any, len(x))
		for k, val := range x {
			m[k] = normalizeGenericJSONValue(val)
		}
		return m
	case []any:
		arr := make([]any, len(x))
		for i, val := range x {
			arr[i] = normalizeGenericJSONValue(val)
		}
		return arr
	default:
		return x
	}
}

func validateDecoded(v reflect.Value, path string) error {
	if !v.IsValid() {
		return nil
	}
	if v.CanAddr() {
		if validator, ok := v.Addr().Interface().(interface{ Validate() error }); ok {
			if err := validator.Validate(); err != nil {
				return fmt.Errorf("%s: %w", path, err)
			}
		}
	}
	return nil
}

func canonicalJSONInteger(src any, bits int) (int64, error) {
	f, ok := src.(float64)
	if !ok {
		return 0, errors.New("expected integer JSON number")
	}
	if err := validateBinary64JSONNumber(f); err != nil {
		return 0, err
	}
	if math.Trunc(f) != f {
		return 0, errors.New("expected integer JSON number")
	}
	v := int64(f)
	if bits < 64 {
		min := -(int64(1) << (bits - 1))
		max := int64(1)<<(bits-1) - 1
		if v < min || v > max {
			return 0, errors.New("integer JSON number outside requested range")
		}
	}
	return v, nil
}

func canonicalJSONUnsigned(src any) (uint64, error) {
	f, ok := src.(float64)
	if !ok {
		return 0, errors.New("expected unsigned integer JSON number")
	}
	if err := validateBinary64JSONNumber(f); err != nil {
		return 0, err
	}
	if math.Trunc(f) != f {
		return 0, errors.New("expected unsigned integer JSON number")
	}
	if f < 0 {
		return 0, errors.New("unsigned integer JSON number outside valid range")
	}
	return uint64(f), nil
}

func parseCanonicalInt64String(s string) (int64, error) {
	if s == "" {
		return 0, errors.New("empty int64 decimal string")
	}
	if s == "-0" {
		return 0, errors.New("int64 decimal string must not be negative zero")
	}
	digits := s
	if strings.HasPrefix(s, "-") {
		digits = s[1:]
		if digits == "" {
			return 0, errors.New("int64 sign without digits")
		}
	}
	if len(digits) > 1 && digits[0] == '0' {
		return 0, errors.New("int64 decimal string has leading zero")
	}
	for i := 0; i < len(digits); i++ {
		if digits[i] < '0' || digits[i] > '9' {
			return 0, errors.New("int64 decimal string contains non-digit")
		}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, err
	}
	return n, nil
}
