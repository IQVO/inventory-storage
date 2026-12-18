package http

import (
	"testing"

	"pgregory.net/rapid"
)

// TestIdempotencyKeyShapeProp: 1..128 printable ASCII characters are valid; an empty
// key, one longer than 128, or any key with a control, space-below, DEL or non-ASCII
// byte is not.
func TestIdempotencyKeyShapeProp(t *testing.T) {
	printable := rapid.RuneFrom(rapidPrintable())
	rapid.Check(t, func(t *rapid.T) {
		valid := rapid.StringOfN(printable, 1, maxIdempotencyKeyLength, -1).Draw(t, "valid")
		if !validIdempotencyKey(valid) {
			t.Fatalf("%q must be valid", valid)
		}
		tooLong := valid + rapid.StringOfN(printable, maxIdempotencyKeyLength, maxIdempotencyKeyLength+5, -1).Draw(t, "tail")
		if validIdempotencyKey(tooLong) {
			t.Fatalf("%d-byte key must be invalid", len(tooLong))
		}
		bad := rapid.RuneFrom([]rune{0x00, 0x09, 0x0a, 0x1f, 0x7f, 0x80, 'é', '界'}).Draw(t, "bad")
		cut := rapid.IntRange(0, len(valid)).Draw(t, "cut")
		polluted := valid[:cut] + string(bad) + valid[cut:]
		if len(polluted) <= maxIdempotencyKeyLength && validIdempotencyKey(polluted) {
			t.Fatalf("%q carries %U and must be invalid", polluted, bad)
		}
	})
	if validIdempotencyKey("") {
		t.Fatal("empty key must be invalid")
	}
}

func rapidPrintable() []rune {
	var rs []rune
	for r := rune(0x20); r <= 0x7e; r++ {
		rs = append(rs, r)
	}
	return rs
}
