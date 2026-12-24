package reservation

import (
	"cmp"
	"fmt"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"
)

// TestPageAfterAdmitsProp compares Admits with a reference oracle: sort the rows by
// (createdAt, id); the cursor at row k admits exactly the rows after k. Paging with it
// therefore never repeats or skips a row, whatever the ties on createdAt.
func TestPageAfterAdmitsProp(t *testing.T) {
	base := time.Date(2026, 10, 6, 12, 0, 0, 0, time.UTC)
	rapid.Check(t, func(t *rapid.T) {
		n := rapid.IntRange(1, 10).Draw(t, "n")
		rows := make([]PageAfter, n)
		for i := range rows {
			rows[i] = PageAfter{CreatedAt: base.Add(time.Duration(rapid.IntRange(0, 3).Draw(t, "at")) * time.Nanosecond), ID: fmt.Sprintf("res-%d", i)}
		}
		slices.SortFunc(rows, func(a, b PageAfter) int {
			return cmp.Or(a.CreatedAt.Compare(b.CreatedAt), cmp.Compare(a.ID, b.ID))
		})
		k := rapid.IntRange(0, n-1).Draw(t, "cursor")
		for i, r := range rows {
			if got := rows[k].Admits(r.CreatedAt, r.ID); got != (i > k) {
				t.Fatalf("cursor %+v admits %+v = %v, want %v", rows[k], r, got, i > k)
			}
		}
	})
}
