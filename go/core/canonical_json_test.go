package core

import (
	"bytes"
	"encoding/json"
	"math"
	"strings"
	"testing"
	"time"
)

type canonicalFixture struct {
	Zed    int64         `json:"zed"`
	Alpha  string        `json:"alpha"`
	When   time.Time     `json:"when"`
	Delay  time.Duration `json:"delay"`
	Shard  uint32        `json:"shard"`
	Option *string       `json:"option,omitempty"`
	Extra  JSONObject    `json:"extra,omitempty"`
}

func TestCanonicalJSONDeterministicEncoding(t *testing.T) {
	when := time.Date(2026, 12, 2, 3, 4, 5, 678000000, time.FixedZone("offset", 3600))
	fixture := canonicalFixture{
		Zed:   -9223372036854775808,
		Alpha: "snowman ☃ and ",
		When:  when,
		Delay: 24*time.Hour + 3*time.Nanosecond,
		Shard: 17,
		Extra: JSONObject{"z": json.Number("1.2300e2"), "a": []any{json.Number("1e-3"), true, nil}},
	}
	got, err := MarshalCanonical(fixture)
	if err != nil {
		t.Fatalf("MarshalCanonical: %v", err)
	}
	utcWhen, _ := FormatCanonicalTimestamp(when)
	want := `{"alpha":"snowman ☃ and ","delay":"86400000000003","extra":{"a":[0.001,true,null],"z":123},"shard":17,"when":"` + utcWhen + `","zed":"-9223372036854775808"}`
	if string(got) != want {
		t.Fatalf("canonical bytes mismatch\n got: %s\nwant: %s", got, want)
	}
	if bytes.Contains(got, []byte("insignificant")) {
		t.Fatal("impossible whitespace sentinel")
	}

	canonicalAgain, err := CanonicalizeJSON([]byte(` { "zed":"-9223372036854775808", "alpha":"snowman ☃ and ", "when":"` + utcWhen + `", "delay":"86400000000003", "shard":17, "extra":{"z":1.2300e2,"a":[1e-3,true,null]} } `))
	if err != nil {
		t.Fatalf("CanonicalizeJSON: %v", err)
	}
	if !bytes.Equal(got, canonicalAgain) {
		t.Fatalf("canonicalization unstable\nfirst:  %s\nsecond: %s", got, canonicalAgain)
	}
}

func TestCanonicalJSONRoundTrip(t *testing.T) {
	option := "present"
	in := canonicalFixture{
		Zed: math.MaxInt64, Alpha: "x\n\u0001", When: time.Date(2027, 1, 2, 3, 4, 5, 6e6, time.UTC),
		Delay: -time.Nanosecond * 9223372036854775807, Shard: 4095, Option: &option,
	}
	data, err := MarshalCanonical(in)
	if err != nil {
		t.Fatalf("MarshalCanonical: %v", err)
	}
	var out canonicalFixture
	if err := UnmarshalCanonical(data, &out); err != nil {
		t.Fatalf("UnmarshalCanonical: %v", err)
	}
	if out.Zed != in.Zed || out.Alpha != in.Alpha || !out.When.Equal(in.When) || out.Delay != in.Delay || out.Shard != in.Shard || out.Option == nil || *out.Option != option {
		t.Fatalf("round trip mismatch: %#v", out)
	}
}

func TestCanonicalJSONRejectsDuplicateKeys(t *testing.T) {
	var out canonicalFixture
	err := UnmarshalCanonical([]byte(`{"alpha":"x","when":"2026-01-02T03:04:05.000Z","delay":"0","shard":0,"zed":"0","alpha":"duplicate"}`), &out)
	if err == nil || !strings.Contains(err.Error(), "duplicate object key") {
		t.Fatalf("expected duplicate key rejection, got %v", err)
	}
}

func TestCanonicalJSONRejectsLoneUnicodeSurrogates(t *testing.T) {
	for _, input := range []string{`"\ud800"`, `"\udc00"`, `"\ud800x"`, `"\ud800\ud800"`} {
		if _, err := CanonicalizeJSON([]byte(input)); err == nil || !strings.Contains(strings.ToLower(err.Error()), "surrogate") {
			t.Fatalf("%s: expected lone-surrogate rejection, got %v", input, err)
		}
	}
	if _, err := CanonicalizeJSON([]byte(`"\ud83d\ude42"`)); err != nil {
		t.Fatalf("valid surrogate pair rejected: %v", err)
	}
}

func TestCanonicalJSONRejectsUnknownMissingAndNullFields(t *testing.T) {
	base := `"when":"2026-01-02T03:04:05.000Z","delay":"0","shard":0,"zed":"0"`
	for name, input := range map[string]string{
		"unknown": `{"alpha":"x",` + base + `,"surprise":1}`,
		"missing": `{"when":"2026-01-02T03:04:05.000Z","delay":"0","shard":0,"zed":"0"}`,
		"null":    `{"alpha":"x",` + base + `,"option":null}`,
	} {
		var out canonicalFixture
		err := UnmarshalCanonical([]byte(input), &out)
		if err == nil {
			t.Fatalf("%s: expected rejection", name)
		}
	}
}

func TestCanonicalJSONRejectsMalformedInt64AndPrecisionLoss(t *testing.T) {
	valid := `"when":"2026-01-02T03:04:05.000Z","delay":"0","shard":0"`
	for _, zed := range []string{`0`, `01`, `"+1"`, `"1.0"`, `"-0"`} {
		input := []byte(`{"alpha":"x",` + valid + `,"zed":` + zed + `}`)
		var out canonicalFixture
		if err := UnmarshalCanonical(input, &out); err == nil {
			t.Fatalf("zed %s: expected rejection", zed)
		}
	}
	_, err := MarshalCanonical(canonicalFixture{
		Alpha: "x", When: time.Date(2026, 1, 2, 3, 4, 5, 1001, time.UTC), Shard: 0,
	})
	if err == nil || !strings.Contains(err.Error(), "non-millisecond") {
		t.Fatalf("expected sub-millisecond timestamp rejection, got %v", err)
	}
}

func TestCanonicalNumberNormalization(t *testing.T) {
	for input, want := range map[string]string{
		`{"n":1.2300e2}`:             `{"n":123}`,
		`{"n":12.3400}`:              `{"n":12.34}`,
		`{"n":1e+5}`:                 `{"n":100000}`,
		`{"n":1e-5}`:                 `{"n":0.00001}`,
		`{"n":1e-6}`:                 `{"n":0.000001}`,
		`{"n":1e-7}`:                 `{"n":1e-7}`,
		`{"n":-12e-2}`:               `{"n":-0.12}`,
		`{"n":0.000001230}`:          `{"n":0.00000123}`,
		`{"n":0.300000000000000041}`: `{"n":0.30000000000000004}`,
		`{"n":1e-999}`:               `{"n":0}`,
		`{"n":9007199254740991}`:     `{"n":9007199254740991}`,
		`{"n":5e-324}`:               `{"n":5e-324}`,
	} {
		got, err := CanonicalizeJSON([]byte(input))
		if err != nil {
			t.Fatalf("%s: %v", input, err)
		}
		if string(got) != want {
			t.Fatalf("%s: got %s want %s", input, got, want)
		}
	}
}

func TestCanonicalJSONRejectsNonCanonicalBinary64Numbers(t *testing.T) {
	for _, input := range []string{
		`{"n":-0}`,
		`{"n":-0.000e-4}`,
		`{"n":1e999}`,
		`{"n":-1e999}`,
		`{"n":9007199254740992}`,
		`{"n":1e20}`,
		`{"n":1e21}`,
		`{"n":1.7976931348623157e308}`,
		`{"n":01}`,
	} {
		if got, err := CanonicalizeJSON([]byte(input)); err == nil {
			t.Fatalf("%s: expected rejection, got %s", input, got)
		}
	}
	if _, err := formatBinary64JSONNumber(math.NaN()); err == nil {
		t.Fatal("NaN accepted")
	}
	if _, err := formatBinary64JSONNumber(math.Inf(1)); err == nil {
		t.Fatal("positive infinity accepted")
	}
	if _, err := formatBinary64JSONNumber(math.Copysign(0, -1)); err == nil {
		t.Fatal("negative zero accepted")
	}
	for value, want := range map[float64]string{
		math.SmallestNonzeroFloat64: "5e-324",
		1e-6:                        "0.000001",
		1e-7:                        "1e-7",
	} {
		got, err := formatBinary64JSONNumber(value)
		if err != nil || got != want {
			t.Fatalf("formatBinary64JSONNumber(%g) = %q, %v; want %q", value, got, err, want)
		}
	}
}

func TestCanonicalTimestampExactness(t *testing.T) {
	valid := "2026-12-02T03:04:05.006Z"
	parsed, err := ParseCanonicalTimestamp(valid)
	if err != nil {
		t.Fatalf("ParseCanonicalTimestamp: %v", err)
	}
	formatted, err := FormatCanonicalTimestamp(parsed)
	if err != nil || formatted != valid {
		t.Fatalf("format mismatch %q %v", formatted, err)
	}
	for _, invalid := range []string{
		"2026-12-02T03:04:05Z", "2026-12-02T03:04:05.000+00:00", "2026-12-02 03:04:05.000Z",
		"2026-02-30T03:04:05.000Z", "2026-12-02T03:04:05.000z",
	} {
		if _, err := ParseCanonicalTimestamp(invalid); err == nil {
			t.Fatalf("%s: expected rejection", invalid)
		}
	}
}

func TestCanonicalTimestampRejectsOutOfRangeYear(t *testing.T) {
	if _, err := FormatCanonicalTimestamp(time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)); err == nil {
		t.Fatal("year 10000 accepted")
	}
}
