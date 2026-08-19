// Package ingest accepts call-completion webhooks and processes them.
package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/convin/webhook-ingest/internal/stats"
	"github.com/convin/webhook-ingest/internal/store"
)

const (
	// recordingWork stands in for downloading and transcoding a recording.
	recordingWork = 50 * time.Millisecond

	// recordingTimeout bounds the detached recording step. It runs on its own
	// context, so without a deadline a stuck call would block shutdown.
	recordingTimeout = 30 * time.Second
)

// ErrShuttingDown is returned once the service has stopped accepting work, so
// the handler answers 503 and the provider redelivers to the next instance.
var ErrShuttingDown = errors.New("service is shutting down")

// Service ingests webhook deliveries.
type Service struct {
	store *store.Store
	cache *stats.Cache
	rdb   *redis.Client
	log   *slog.Logger

	// wg tracks detached recording work so shutdown can wait for it.
	wg sync.WaitGroup

	mu      sync.Mutex
	closing bool
}

// New builds a Service.
func New(s *store.Store, c *stats.Cache, rdb *redis.Client, log *slog.Logger) *Service {
	return &Service{store: s, cache: c, rdb: rdb, log: log}
}

// Stats returns the cached totals for an account.
func (s *Service) Stats(accountID string) stats.AccountStats {
	return s.cache.Get(accountID)
}

// WarmCache seeds the in-memory totals from the durable aggregate. The cache
// is process-local, so without this a deploy resets every account to zero
// until new traffic arrives.
func (s *Service) WarmCache(ctx context.Context) error {
	totals, err := s.store.AllAccountStats(ctx)
	if err != nil {
		return err
	}
	s.cache.Hydrate(toCacheStats(totals))
	s.log.Info("stats cache warmed", "accounts", len(totals))
	return nil
}

func toCacheStats(totals map[string]store.Stats) map[string]stats.AccountStats {
	out := make(map[string]stats.AccountStats, len(totals))
	for id, st := range totals {
		out[id] = stats.AccountStats{
			CallCount:        st.CallCount,
			TotalDurationSec: st.TotalDurationSec,
		}
	}
	return out
}

// Ingest applies one delivery. It is idempotent on evt.EventID: a redelivery,
// including one racing another copy of itself, moves no counter twice.
//
// Deduplication is decided entirely by Postgres. Redis is deliberately not in
// this path — see SOLUTION.md for why a positive "already seen" cache is not
// safe to trust ahead of the write.
func (s *Service) Ingest(ctx context.Context, evt Event) error {
	if s.isClosing() {
		return ErrShuttingDown
	}

	payload, err := json.Marshal(evt)
	if err != nil {
		return err
	}

	rec := store.Event{
		EventID:      evt.EventID,
		CallID:       evt.CallID,
		AccountID:    evt.AccountID,
		Status:       evt.Status,
		DurationSec:  evt.DurationSec,
		RecordingURL: evt.RecordingURL,
		OccurredAt:   evt.OccurredAt,
		Payload:      payload,
	}

	applied, err := s.store.RecordDelivery(ctx, rec)
	if err != nil {
		return err
	}
	if !applied {
		s.log.Info("duplicate delivery ignored", "event_id", evt.EventID)
		return nil
	}

	s.cache.Record(rec.AccountID, rec.DurationSec)

	// Recordings are slow to fetch, so that part does not block the provider.
	if rec.RecordingURL != "" {
		s.startRecordingWork(rec)
	}

	return nil
}

// startRecordingWork runs the recording step detached from the request. It
// gets its own context — the request context is cancelled the moment the
// handler returns — and is registered with the wait group so a deploy drains
// it instead of dropping it.
func (s *Service) startRecordingWork(rec store.Event) {
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		s.log.Warn("recording work skipped, shutting down", "call_id", rec.CallID)
		return
	}
	s.wg.Add(1)
	s.mu.Unlock()

	go func() {
		defer s.wg.Done()

		ctx, cancel := context.WithTimeout(context.WithoutCancel(context.Background()), recordingTimeout)
		defer cancel()

		if err := s.processRecording(ctx, rec); err != nil {
			s.log.Error("process recording",
				"call_id", rec.CallID, "event_id", rec.EventID, "err", err)
		}
	}()
}

// Shutdown stops accepting new work and waits for in-flight recording work to
// finish, or for ctx to expire.
func (s *Service) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	s.closing = true
	s.mu.Unlock()

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Service) isClosing() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closing
}

// processRecording downloads and transcodes the call recording, then marks
// the call as done.
func (s *Service) processRecording(ctx context.Context, rec store.Event) error {
	select {
	case <-time.After(recordingWork):
	case <-ctx.Done():
		return ctx.Err()
	}
	return s.store.MarkRecordingProcessed(ctx, rec.CallID)
}
