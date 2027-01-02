package usecases_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/events"
	"github.com/claudioed/inventory-storage/internal/adapters/outbound/memory"
	"github.com/claudioed/inventory-storage/internal/application/usecases"
	countdom "github.com/claudioed/inventory-storage/internal/domain/count"
	"github.com/claudioed/inventory-storage/internal/domain/location"
	"github.com/claudioed/inventory-storage/internal/domain/shared"
)

type shorting struct {
	uc        *usecases.ApplyPickShort
	tasks     *memory.CountTaskRepo
	policies  *memory.CountPolicyRepo
	published *events.BufferedPublisher
}

func newShorting(t *testing.T, policy *countdom.Policy, exact bool) shorting {
	t.Helper()
	ctx := context.Background()
	locations, published, policies := memory.NewLocationRepo(), events.NewBufferedPublisher(), memory.NewCountPolicyRepo()
	bin, err := location.NewBin(bookBin, 100)
	if err != nil {
		t.Fatal(err)
	}
	if err := locations.Save(ctx, bin); err != nil {
		t.Fatal(err)
	}
	if policy != nil {
		policy.SiteID = bin.EffectiveSite()
		if err := policies.Save(ctx, *policy); err != nil {
			t.Fatal(err)
		}
	}
	tasks := memory.NewCountTaskRepo(locations)
	return shorting{tasks: tasks, policies: policies, published: published, uc: &usecases.ApplyPickShort{
		Tasks: &usecases.CountTasks{
			Tasks: tasks, Policies: policies, Locations: locations, Stock: memory.NewStockRepo(),
			Events: published, Clock: memory.NewFixedClock(time.Date(2026, 8, 1, 0, 0, 0, 0, time.UTC)), ExactShortfall: exact,
		},
		ProcessedEvents: memory.NewProcessedEventRepo(),
	}}
}

func shortPolicy(on bool) *countdom.Policy {
	p := countdom.DefaultPolicy("")
	p.ShortPickRecount = on
	return &p
}

func TestApplyPickShort_RaisesOneTaskForTheBinAndSKU(t *testing.T) {
	s := newShorting(t, shortPolicy(true), true)
	ctx := context.Background()
	in := usecases.PickShort{EventID: "e1", Bin: bookBin.String(), SKU: "SKU-A"}
	for _, step := range []struct {
		event string
		want  usecases.PickShortOutcome
	}{{"e1", usecases.ShortRaised}, {"e1", usecases.ShortDuplicate}, {"e2", usecases.ShortNotRaised}} {
		in.EventID = step.event
		got, err := s.uc.Execute(ctx, in)
		if err != nil || got.Outcome != step.want {
			t.Fatalf("event %s: %s %v, want %s", step.event, got.Outcome, err, step.want)
		}
	}
	task, err := s.tasks.FindOpenByBin(ctx, bookBin)
	if err != nil || task == nil {
		t.Fatal(task, err)
	}
	if r := task.Record(); r.SKU != shared.SKU("SKU-A") || r.Reason != countdom.ReasonShortPick {
		t.Fatalf("task = %+v", r)
	}
	if n := len(s.published.Events()); n != 1 {
		t.Fatalf("%d events, want 1", n)
	}
}

func TestApplyPickShort_RaisesNothingUnlessTheTriggerMayFire(t *testing.T) {
	for name, tc := range map[string]struct {
		policy *countdom.Policy
		exact  bool
		bin    string
	}{
		"no policy":   {exact: true, bin: bookBin.String()},
		"flag off":    {policy: shortPolicy(false), exact: true, bin: bookBin.String()},
		"unit mode":   {policy: shortPolicy(true), bin: bookBin.String()},
		"unknown bin": {policy: shortPolicy(true), exact: true, bin: "NOWHERE"},
	} {
		t.Run(name, func(t *testing.T) {
			s := newShorting(t, tc.policy, tc.exact)
			got, err := s.uc.Execute(context.Background(), usecases.PickShort{EventID: "e1", Bin: tc.bin, SKU: "SKU-A"})
			if err != nil || got.Outcome != usecases.ShortNotRaised || len(s.published.Events()) != 0 {
				t.Fatalf("%s %v, events %d", got.Outcome, err, len(s.published.Events()))
			}
		})
	}
}

func TestApplyPickShort_ABlankBinOrSKUIsMalformed(t *testing.T) {
	s := newShorting(t, shortPolicy(true), true)
	for _, in := range []usecases.PickShort{{EventID: "e1", SKU: "SKU-A"}, {EventID: "e2", Bin: bookBin.String()}} {
		if _, err := s.uc.Execute(context.Background(), in); !errors.Is(err, usecases.ErrMalformedPickShort) {
			t.Fatalf("%+v: %v", in, err)
		}
	}
}

func TestSetPolicy_ShortPickRecountNeedsExactShortfall(t *testing.T) {
	s := newShorting(t, nil, false)
	p := *shortPolicy(true)
	p.SiteID = "WH1"
	if err := s.uc.Tasks.SetPolicy(context.Background(), p); !errors.Is(err, usecases.ErrCountShortfallModeUnit) {
		t.Fatalf("err = %v", err)
	}
}
