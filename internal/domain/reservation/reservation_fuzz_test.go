package reservation

import "testing"

// FuzzValidLineNo: ValidLineNo must agree with its documented range for any int.
func FuzzValidLineNo(f *testing.F) {
	for _, n := range []int{-1, 0, 1, MaxLineNo, MaxLineNo + 1} {
		f.Add(n)
	}
	f.Fuzz(func(t *testing.T, n int) {
		if got, want := ValidLineNo(n), n >= 1 && n <= MaxLineNo; got != want {
			t.Fatalf("ValidLineNo(%d)=%v want %v", n, got, want)
		}
	})
}
