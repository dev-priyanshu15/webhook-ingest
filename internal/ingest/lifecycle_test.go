package ingest_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/convin/webhook-ingest/internal/ingest"
	"github.com/convin/webhook-ingest/internal/stats"
	"github.com/convin/webhook-ingest/internal/testutil"
)

func testEvent(eventID, callID, accountID string) ingest.Event {
	return ingest.Event{
		EventID:      eventID,
		CallID:       callID,
		AccountID:    accountID,
		Status:       "completed",
		DurationSec:  143,
		RecordingURL: "https://recordings.example.com/" + callID + ".wav",
		OccurredAt:   time.Date(2026, 8, 13, 9, 12, 0, 0, time.UTC),
	}
}

// TestShutdownDrainsInFlightRecordingWork covers "every time we deploy,
// whatever was in flight seems to just disappear": the recording goroutine was
// untracked, so shutdown returned while it was still running and the process
// exited mid-work.
func TestShutdownDrainsInFlightRecordingWork(t *testing.T) {
	svc, st := testutil.NewService(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	if err := svc.Ingest(ctx, testEvent(eventID, callID, accountID)); err != nil {
		t.Fatalf("Ingest: %v", err)
	}

	shutdownCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := svc.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	// Shutdown returned, so the recording work must already be finished.
	var processed bool
	row := st.Pool().QueryRow(ctx,
		`SELECT recording_processed FROM calls WHERE call_id = $1`, callID)
	if err := row.Scan(&processed); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if !processed {
		t.Fatal("shutdown returned before the in-flight recording finished")
	}
}

// TestIngestAfterShutdownIsRejected asserts a draining instance refuses new
// deliveries rather than accepting work it will not finish. The provider
// retries a non-2xx, so nothing is lost.
func TestIngestAfterShutdownIsRejected(t *testing.T) {
	svc, st := testutil.NewService(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	if err := svc.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	err := svc.Ingest(ctx, testEvent(eventID, callID, accountID))
	if !errors.Is(err, ingest.ErrShuttingDown) {
		t.Fatalf("got %v, want ErrShuttingDown", err)
	}
}

// TestWarmCacheRestoresTotalsAfterRestart stands in for a deploy: a fresh
// process with an empty cache must serve the durable totals, not zeroes.
func TestWarmCacheRestoresTotalsAfterRestart(t *testing.T) {
	svc, st := testutil.NewService(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	if err := svc.Ingest(ctx, testEvent(eventID, callID, accountID)); err != nil {
		t.Fatalf("Ingest: %v", err)
	}

	// A new Service with a new cache is what a restarted process looks like.
	restarted := ingest.New(st, stats.NewCache(), nil, testutil.Logger())
	if got := restarted.Stats(accountID); got.CallCount != 0 {
		t.Fatalf("a fresh cache should start empty, got %+v", got)
	}
	if err := restarted.WarmCache(ctx); err != nil {
		t.Fatalf("WarmCache: %v", err)
	}

	got := restarted.Stats(accountID)
	if got.CallCount != 1 || got.TotalDurationSec != 143 {
		t.Fatalf("got %+v, want CallCount=1 TotalDurationSec=143", got)
	}
}
