package a2a

import (
	"encoding/json"
	"testing"
)

// FuzzDecodeStrict: any document either decodes into a skill request or is rejected; a
// document that is accepted is exactly one JSON value (trailing data is never accepted).
func FuzzDecodeStrict(f *testing.F) {
	for _, s := range []string{``, `{}`, `{"skill":"x","arguments":{}}`, `{"skill":"x"} {}`, `{"nope":1}`, `[1]`, `null`, `{"skill":`} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		var req skillRequest
		if err := decodeStrict(raw, &req); err != nil {
			return
		}
		if len(raw) > 0 && !json.Valid(raw) {
			// an all-whitespace document decodes as {}; anything else must be valid JSON
			for _, b := range raw {
				if b != ' ' && b != '\t' && b != '\n' && b != '\r' {
					t.Fatalf("decodeStrict accepted invalid JSON %q", raw)
				}
			}
		}
	})
}
