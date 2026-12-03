package container

import "testing"

// upper is the ASCII-only case fold behind ParseHandlingUnit: every lowercase
// ASCII letter, a and z included, becomes its uppercase; anything else (digits,
// punctuation, non-ASCII letters) is left as it is.
func TestUpper_FoldsEveryAsciiLowercaseLetterOnly(t *testing.T) {
	cases := map[string]string{
		"each": "EACH", "case": "CASE", "pallet": "PALLET",
		"a": "A", "z": "Z", "az": "AZ", "azZa": "AZZA",
		"9._-": "9._-", "": "", "EACH": "EACH", "é": "é",
	}
	for in, want := range cases {
		if got := upper(in); got != want {
			t.Errorf("upper(%q) = %q, want %q", in, got, want)
		}
	}
}
