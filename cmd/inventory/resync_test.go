package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/claudioed/inventory-storage/internal/application/usecases"
)

// stubResyncer records the command it ran and returns a canned result.
type stubResyncer struct {
	mu    sync.Mutex
	calls []usecases.ResyncBinLevelsCommand
	res   usecases.ResyncResult
	err   error
	block bool
}

func (s *stubResyncer) Execute(ctx context.Context, cmd usecases.ResyncBinLevelsCommand) (usecases.ResyncResult, error) {
	s.mu.Lock()
	s.calls = append(s.calls, cmd)
	s.mu.Unlock()
	if s.block {
		<-ctx.Done()
		return s.res, ctx.Err()
	}
	return s.res, s.err
}

func (s *stubResyncer) commands() []usecases.ResyncBinLevelsCommand {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]usecases.ResyncBinLevelsCommand(nil), s.calls...)
}

func bufferLogger() (*slog.Logger, *bytes.Buffer) {
	var buf bytes.Buffer
	return slog.New(slog.NewTextHandler(&buf, nil)), &buf
}

func TestBinLevelResyncOnStart_DefaultsToFalse(t *testing.T) {
	logger, _ := bufferLogger()
	for raw, want := range map[string]bool{"": false, "false": false, "true": true, "1": true, "nonsense": false} {
		t.Setenv("BIN_LEVEL_RESYNC_ON_START", raw)
		if got := binLevelResyncOnStart(logger); got != want {
			t.Errorf("BIN_LEVEL_RESYNC_ON_START=%q -> %v, want %v", raw, got, want)
		}
	}
}

func TestStartupResync_DisabledRunsNothing(t *testing.T) {
	logger, _ := bufferLogger()
	uc := &stubResyncer{}
	startBinLevelResync(context.Background(), logger, false, uc)()
	if n := len(uc.commands()); n != 0 {
		t.Fatalf("disabled startup resync ran %d times", n)
	}
}

func TestStartupResync_EnabledRunsOnceBoundedAndAllSites(t *testing.T) {
	logger, buf := bufferLogger()
	uc := &stubResyncer{res: usecases.ResyncResult{Emitted: 7, Batches: 1}}
	stop := startBinLevelResync(context.Background(), logger, true, uc)
	waitForCalls(t, uc, 1)
	stop()
	cmds := uc.commands()
	if len(cmds) != 1 || cmds[0].Site != "" || cmds[0].MaxPairs != startupResyncMaxPairs {
		t.Fatalf("commands = %+v, want one all-site run capped at %d", cmds, startupResyncMaxPairs)
	}
	if !strings.Contains(buf.String(), "level=INFO") || !strings.Contains(buf.String(), "emitted=7") {
		t.Fatalf("log = %q, want an INFO summary", buf.String())
	}
}

func TestStartupResync_TruncationAndFailureLogAtErrorAndNeverFailTheBoot(t *testing.T) {
	for name, uc := range map[string]*stubResyncer{
		"truncated": {res: usecases.ResyncResult{Emitted: startupResyncMaxPairs, Truncated: true}},
		"failed":    {err: errors.New("db down")},
	} {
		t.Run(name, func(t *testing.T) {
			logger, buf := bufferLogger()
			stop := startBinLevelResync(context.Background(), logger, true, uc)
			waitForCalls(t, uc, 1)
			stop()
			if !strings.Contains(buf.String(), "level=ERROR") {
				t.Fatalf("log = %q, want an ERROR", buf.String())
			}
		})
	}
}

func TestStartupResync_StopCancelsARunningResync(t *testing.T) {
	logger, _ := bufferLogger()
	uc := &stubResyncer{block: true}
	stop := startBinLevelResync(context.Background(), logger, true, uc)
	waitForCalls(t, uc, 1)
	stop() // must return: the blocked Execute sees its ctx cancelled
}

func waitForCalls(t *testing.T, uc *stubResyncer, n int) {
	t.Helper()
	for i := 0; i < 2000; i++ {
		if len(uc.commands()) >= n {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("resync not called %d time(s)", n)
}

func TestParseResyncArgs(t *testing.T) {
	cmd, err := parseResyncArgs([]string{"--site", "WH1"})
	if err != nil || cmd.Site != "WH1" || cmd.MaxPairs != 0 {
		t.Fatalf("--site WH1 -> %+v, %v; want site WH1, no cap", cmd, err)
	}
	if cmd, err := parseResyncArgs(nil); err != nil || cmd.Site != "" {
		t.Fatalf("no args -> %+v, %v; want every site", cmd, err)
	}
	if _, err := parseResyncArgs([]string{"--bogus"}); err == nil {
		t.Fatal("an unknown flag was accepted")
	}
	if _, err := parseResyncArgs([]string{"extra"}); err == nil {
		t.Fatal("a positional argument was accepted")
	}
}

func TestRunResyncCommand_RequiresDatabaseURL(t *testing.T) {
	err := runResyncCommand(context.Background(), nil, func(string) string { return "" }, quietLogger())
	if err == nil || !strings.Contains(err.Error(), "DATABASE_URL") {
		t.Fatalf("err = %v, want a DATABASE_URL error", err)
	}
}
