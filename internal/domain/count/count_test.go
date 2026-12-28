package count_test

import (
	"errors"
	"testing"
	"time"

	"github.com/claudioed/inventory-storage/internal/domain/count"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

var at = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func TestNewTask_RequiresItsIdentity(t *testing.T) {
	full := count.Record{ID: "ct-1", SiteID: "WH1", BinID: "B1", Reason: count.ReasonManual, DueAt: at}
	for name, clear := range map[string]func(*count.Record){
		"id":     func(r *count.Record) { r.ID = "" },
		"site":   func(r *count.Record) { r.SiteID = "" },
		"bin":    func(r *count.Record) { r.BinID = "" },
		"reason": func(r *count.Record) { r.Reason = "" },
		"due":    func(r *count.Record) { r.DueAt = time.Time{} },
	} {
		r := full
		clear(&r)
		if _, err := count.NewTask(r); !errors.Is(err, count.ErrInvalidTask) {
			t.Errorf("without %s: err = %v", name, err)
		}
	}
}

func TestTask_CompletesOnce(t *testing.T) {
	task, err := count.NewTask(count.Record{ID: "ct-1", SiteID: "WH1", BinID: "B1", Reason: count.ReasonManual, DueAt: at,
		State: count.StateCompleted, Outcome: count.OutcomeOver, ClosedAt: at, Version: 9})
	if err != nil {
		t.Fatal(err)
	}
	if r := task.Record(); r.State != count.StateOpen || r.Outcome != "" || !r.ClosedAt.IsZero() || r.Version != 1 {
		t.Fatalf("a new task is OPEN at version 1: %+v", r)
	}
	if err := task.Complete(count.OutcomeShort, at); err != nil {
		t.Fatal(err)
	}
	if r := task.Record(); r.State != count.StateCompleted || r.Outcome != count.OutcomeShort || !r.ClosedAt.Equal(at) {
		t.Fatalf("completed task: %+v", r)
	}
	if err := task.Complete(count.OutcomeMatch, at); !errors.Is(err, count.ErrTaskClosed) {
		t.Fatalf("second completion: %v", err)
	}
}

func TestOutcomeOfAndParseState(t *testing.T) {
	for counted, want := range map[int]count.Outcome{4: count.OutcomeShort, 5: count.OutcomeMatch, 6: count.OutcomeOver} {
		if got := count.OutcomeOf(shared.Quantity(counted), 5); got != want {
			t.Errorf("counted %d of 5 = %s, want %s", counted, got, want)
		}
	}
	for _, v := range []string{"OPEN", "COMPLETED"} {
		if s, err := count.ParseState(v); err != nil || string(s) != v {
			t.Errorf("ParseState(%q) = %q, %v", v, s, err)
		}
	}
	if _, err := count.ParseState("open"); !errors.Is(err, count.ErrInvalidState) {
		t.Errorf("err = %v", err)
	}
}

func TestPolicy_Validate(t *testing.T) {
	p := count.DefaultPolicy("WH1")
	if err := p.Validate(); err != nil || p.Automatic() || !p.Blind || p.DueWithinMinutes != 1440 {
		t.Fatalf("default policy: %+v %v", p, err)
	}
	neg, zero := -1, 0
	for name, c := range map[string]struct {
		change func(*count.Policy)
		ok     bool
	}{
		"no site":          {func(p *count.Policy) { p.SiteID = "" }, false},
		"negative low":     {func(p *count.Policy) { p.LowAfterPickThreshold = &neg }, false},
		"zero low":         {func(p *count.Policy) { p.LowAfterPickThreshold = &zero }, true},
		"negative cadence": {func(p *count.Policy) { p.CadenceIntervalHours = -1 }, false},
		"cadence max":      {func(p *count.Policy) { p.CadenceIntervalHours = 8760 }, true},
		"cadence over":     {func(p *count.Policy) { p.CadenceIntervalHours = 8761 }, false},
		"due zero":         {func(p *count.Policy) { p.DueWithinMinutes = 0 }, false},
		"due one":          {func(p *count.Policy) { p.DueWithinMinutes = 1 }, true},
		"due max":          {func(p *count.Policy) { p.DueWithinMinutes = 43200 }, true},
		"due over":         {func(p *count.Policy) { p.DueWithinMinutes = 43201 }, false},
	} {
		q := p
		c.change(&q)
		if err := q.Validate(); (err == nil) != c.ok || (err != nil && !errors.Is(err, count.ErrInvalidPolicy)) {
			t.Errorf("%s: err = %v, want ok=%v", name, err, c.ok)
		}
	}
}

func TestPolicy_TriggersAndDeadline(t *testing.T) {
	two := 2
	p := count.DefaultPolicy("WH1")
	if p.LowAfterPick(0) {
		t.Error("the trigger is off by default")
	}
	for name, on := range map[string]count.Policy{
		"low": {LowAfterPickThreshold: &two}, "overage": {OverageRecount: true},
		"observation": {ObservationRecount: true}, "cadence": {CadenceIntervalHours: 1},
		"short pick": {ShortPickRecount: true},
	} {
		if !on.Automatic() {
			t.Errorf("%s is an automatic trigger", name)
		}
	}
	p.LowAfterPickThreshold = &two
	if !p.LowAfterPick(2) || p.LowAfterPick(3) {
		t.Error("the threshold is inclusive")
	}
	if got := p.DueAt(at); !got.Equal(at.Add(24 * time.Hour)) {
		t.Errorf("DueAt = %v", got)
	}
}
