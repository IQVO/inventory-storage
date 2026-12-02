package allocation_test

import (
	"errors"
	"testing"
	"time"

	"github.com/claudioed/inventory-storage/internal/domain/allocation"
)

var approvedAt = time.Date(2026, 10, 6, 12, 0, 0, 0, time.UTC)

func TestNewSiteMap_BuildsTheMapFromTheApprovedPlan(t *testing.T) {
	m, err := allocation.NewSiteMap("WH1", "plan-9", approvedAt, []allocation.RawAssignment{
		{SKU: "SKU-1", Slot: "BIN-A"}, {SKU: "SKU-2", Slot: "BIN-B"},
	})
	if err != nil {
		t.Fatalf("NewSiteMap: %v", err)
	}
	if m.SiteID != "WH1" || m.PlanID != "plan-9" || !m.ApprovedAt.Equal(approvedAt) {
		t.Fatalf("map = %s/%s/%v", m.SiteID, m.PlanID, m.ApprovedAt)
	}
	want := []allocation.Assignment{{SKU: "SKU-1", Bin: "BIN-A"}, {SKU: "SKU-2", Bin: "BIN-B"}}
	if len(m.Assignments) != len(want) {
		t.Fatalf("%d assignments, want %d", len(m.Assignments), len(want))
	}
	for i, a := range want {
		if m.Assignments[i] != a {
			t.Fatalf("assignment %d = %+v, want %+v", i, m.Assignments[i], a)
		}
	}
}

// A plan with no assignments is the valid, empty map: it clears the site's
// forward faces (a SKU absent from the plan has none).
func TestNewSiteMap_AnEmptyPlanIsValid(t *testing.T) {
	m, err := allocation.NewSiteMap("WH1", "plan-9", approvedAt, nil)
	if err != nil {
		t.Fatalf("NewSiteMap: %v", err)
	}
	if len(m.Assignments) != 0 {
		t.Fatalf("%d assignments, want none", len(m.Assignments))
	}
}

func TestNewSiteMap_RejectsAMalformedPlan(t *testing.T) {
	valid := []allocation.RawAssignment{{SKU: "SKU-1", Slot: "BIN-A"}}
	cases := []struct {
		name       string
		siteID     string
		planID     string
		approvedAt time.Time
		assign     []allocation.RawAssignment
	}{
		{"missing site", "", "plan-9", approvedAt, valid},
		{"missing plan id", "WH1", "", approvedAt, valid},
		{"no approved_at", "WH1", "plan-9", time.Time{}, valid},
		{"an assignment without a sku", "WH1", "plan-9", approvedAt, []allocation.RawAssignment{{SKU: "", Slot: "BIN-A"}}},
		{"an assignment without a slot", "WH1", "plan-9", approvedAt, []allocation.RawAssignment{{SKU: "SKU-1", Slot: ""}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := allocation.NewSiteMap(tc.siteID, tc.planID, tc.approvedAt, tc.assign); !errors.Is(err, allocation.ErrMalformedSiteMap) {
				t.Fatalf("err = %v, want ErrMalformedSiteMap", err)
			}
		})
	}
}

// Strictly later approval wins; on an equal instant the higher plan id wins,
// so two consumers converge on one map whatever the delivery order.
func TestSiteMap_Supersedes(t *testing.T) {
	later := approvedAt.Add(time.Second)
	cases := []struct {
		name     string
		m        allocation.SiteMap
		heldPlan string
		heldAt   time.Time
		want     bool
	}{
		{"a later approval supersedes an older map", allocation.SiteMap{PlanID: "plan-1", ApprovedAt: later}, "plan-9", approvedAt, true},
		{"an earlier approval never supersedes", allocation.SiteMap{PlanID: "plan-9", ApprovedAt: approvedAt}, "plan-1", later, false},
		{"the same instant: the higher plan id wins", allocation.SiteMap{PlanID: "plan-2", ApprovedAt: approvedAt}, "plan-1", approvedAt, true},
		{"the same instant: the lower plan id loses", allocation.SiteMap{PlanID: "plan-1", ApprovedAt: approvedAt}, "plan-2", approvedAt, false},
		{"the same instant and plan: a redelivery does not supersede", allocation.SiteMap{PlanID: "plan-1", ApprovedAt: approvedAt}, "plan-1", approvedAt, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.m.Supersedes(tc.heldPlan, tc.heldAt); got != tc.want {
				t.Fatalf("Supersedes(%s, %v) = %v, want %v", tc.heldPlan, tc.heldAt, got, tc.want)
			}
		})
	}
}
