package reservation

import (
	"testing"
	"time"
)

// The page cursor: a reservation belongs to the page AFTER p when it sorts
// strictly after p on (created_at, id); anything at or before p does not.
func TestPageAfter_Admits(t *testing.T) {
	at := time.Date(2026, 10, 6, 12, 0, 0, 0, time.UTC)
	p := PageAfter{CreatedAt: at, ID: "res-7"}
	cases := []struct {
		name      string
		createdAt time.Time
		id        string
		want      bool
	}{
		{"created later is on the next page whatever the id", at.Add(time.Second), "res-0", true},
		{"created earlier is on a previous page whatever the id", at.Add(-time.Second), "res-9", false},
		{"same instant, greater id is on the next page", at, "res-8", true},
		{"same instant, lesser id is on a previous page", at, "res-6", false},
		{"same instant, same id is the cursor itself, not the next page", at, "res-7", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := p.Admits(tc.createdAt, tc.id); got != tc.want {
				t.Fatalf("Admits(%v, %q) = %v, want %v", tc.createdAt, tc.id, got, tc.want)
			}
		})
	}
}
