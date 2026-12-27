package main

import (
	"testing"

	"github.com/claudioed/inventory-storage/internal/adapters/outbound/system"
)

// The report of label text stock could not take is optional on the use cases
// (nil = silent), so a field dropped from the composition root would hide it.
func TestBuildServer_ReportsUnusableContainerLabelText(t *testing.T) {
	report, err := newUnusableLotDates(quietLogger())
	if err != nil || report.Logger == nil || report.Metrics == nil {
		t.Fatalf("report = %+v, %v, want a logger and a counter", report, err)
	}
	set := stagedAdapters()
	set.unusableLotDates = report
	s := buildServer(set, system.Clock{}, nil, noHandlingUnits{}, noLocationTypes{}, noServices{}, nil, nil)
	if s.StowContainer.LotDates != report || s.BreakCase.LotDates != report {
		t.Fatal("a container stow and a case break must report the label text stock could not take")
	}
}
