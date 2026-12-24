package a2a

import (
	"bytes"
	"encoding/json"
	"testing"
)

// FuzzDecodeStrict: any document either decodes into a skill request or is rejected; a
// document that is accepted is exactly one JSON value (trailing data is never accepted), or empty.
func FuzzDecodeStrict(f *testing.F) {
	for _, s := range []string{``, `{}`, `{"skill":"x","arguments":{}}`, `{"skill":"x"} {}`, `{"nope":1}`, `[1]`, `null`, `{"skill":`} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		var req skillRequest
		if err := decodeStrict(raw, &req); err != nil {
			return
		}
		// Documented: an absent document (nothing but whitespace, as bytes.TrimSpace sees it) decodes
		// as the empty object. Anything else that is accepted must be valid JSON.
		if !json.Valid(raw) && len(bytes.TrimSpace(raw)) != 0 {
			t.Fatalf("decodeStrict accepted invalid JSON %q", raw)
		}
	})
}
