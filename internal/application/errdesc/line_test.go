package errdesc

import (
	"errors"
	"testing"
)

func TestLineDropsLineBreaks(t *testing.T) {
	if got := Line(errors.New("a\r\nlevel=ERROR b")); got != "alevel=ERROR b" {
		t.Fatalf("Line = %q", got)
	}
}
