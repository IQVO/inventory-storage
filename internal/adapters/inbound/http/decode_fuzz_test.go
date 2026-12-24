package http

import (
	"encoding/json"
	"strings"
	"testing"
)

// FuzzContainsNUL: for any bytes containsNUL never panics, and for a JSON string it
// agrees with the string itself: NUL is detected, whether the encoder wrote the raw byte
// or the \u0000 escape, and an escaped backslash followed by "u0000" is not a NUL.
func FuzzContainsNUL(f *testing.F) {
	for _, s := range []string{"", "a", "a\x00b", `\u0000`, `\\u0000`, "\\\\\\u0000"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		_ = containsNUL([]byte(s)) // arbitrary bytes: no panic
		doc, err := json.Marshal(s)
		if err != nil {
			t.Skip()
		}
		if got, want := containsNUL(doc), strings.ContainsRune(s, 0); got != want {
			t.Fatalf("containsNUL(%s) = %v, string contains NUL = %v", doc, got, want)
		}
	})
}

// FuzzCycleCountRequestDecode: the optional-field decoders never panic on any body;
// an explicit null for `lines` is always a decode error (never a silently empty list).
func FuzzCycleCountRequestDecode(f *testing.F) {
	for _, s := range []string{
		`{"countedQuantity":3}`, `{"countedQuantity":3,"lines":null}`, `{"lines":[{"sku":"A","counted":1}]}`,
		`{"lines":{}}`, `{"countedQuantity":"x"}`, `[`, ``, `{"lines":[null]}`,
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, body []byte) {
		var req cycleCountRequest
		err := json.Unmarshal(body, &req)
		var raw map[string]json.RawMessage
		if json.Unmarshal(body, &raw) == nil && strings.TrimSpace(string(raw["lines"])) == "null" && err == nil {
			t.Fatalf("explicit null lines accepted: %s", body)
		}
		var c casesField
		_ = c.UnmarshalJSON(body)
		if strings.TrimSpace(string(body)) == "null" && c.UnmarshalJSON(body) == nil {
			t.Fatalf("null cases accepted")
		}
	})
}
