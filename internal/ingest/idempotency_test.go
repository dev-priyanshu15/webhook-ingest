package ingest_test

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/convin/webhook-ingest/internal/store"
	"github.com/convin/webhook-ingest/internal/testutil"
)

// countEvents returns how many event rows exist for an event_id.
func countEvents(t *testing.T, s *store.Store, eventID string) int {
	t.Helper()
	var n int
	row := s.Pool().QueryRow(context.Background(),
		`SELECT count(*) FROM events WHERE event_id = $1`, eventID)
	if err := row.Scan(&n); err != nil {
		t.Fatalf("count events: %v", err)
	}
	return n
}

// TestConcurrentDuplicateDeliveriesCountOnce reproduces the operations report:
// the provider redelivers, the deliveries overlap in time, and the
// check-then-insert in Ingest lets several of them past the duplicate guard.
// Before the fix this stores several event rows and inflates call_count.
func TestConcurrentDuplicateDeliveriesCountOnce(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	const deliveries = 32
	body := eventJSON(eventID, callID, accountID)

	start := make(chan struct{})
	var wg sync.WaitGroup
	codes := make([]int, deliveries)
	for i := 0; i < deliveries; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			codes[i] = post(t, srv.URL+"/webhooks/calls", body).StatusCode
		}(i)
	}
	close(start)
	wg.Wait()

	for i, code := range codes {
		if code != http.StatusOK {
			t.Fatalf("delivery %d: got %d, want 200", i, code)
		}
	}

	if n := countEvents(t, st, eventID); n != 1 {
		t.Fatalf("stored %d copies of %s, want 1", n, eventID)
	}

	durable, err := st.AccountStats(ctx, accountID)
	if err != nil {
		t.Fatalf("AccountStats: %v", err)
	}
	if durable.CallCount != 1 || durable.TotalDurationSec != 143 {
		t.Fatalf("durable stats %+v, want CallCount=1 TotalDurationSec=143", durable)
	}

	cached := getStats(t, srv.URL, accountID)
	if cached.CallCount != 1 || cached.TotalDurationSec != 143 {
		t.Fatalf("cached stats %+v, want CallCount=1 TotalDurationSec=143", cached)
	}
}

// TestSequentialRedeliveryDoesNotDoubleCount covers the plain at-least-once
// case: the same event arriving again after a 200 must not move any counter.
func TestSequentialRedeliveryDoesNotDoubleCount(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	body := eventJSON(eventID, callID, accountID)
	for i := 0; i < 3; i++ {
		if resp := post(t, srv.URL+"/webhooks/calls", body); resp.StatusCode != http.StatusOK {
			t.Fatalf("delivery %d: got %d, want 200", i, resp.StatusCode)
		}
	}

	if n := countEvents(t, st, eventID); n != 1 {
		t.Fatalf("stored %d copies of %s, want 1", n, eventID)
	}

	durable, err := st.AccountStats(ctx, accountID)
	if err != nil {
		t.Fatalf("AccountStats: %v", err)
	}
	if durable.CallCount != 1 || durable.TotalDurationSec != 143 {
		t.Fatalf("durable stats %+v, want CallCount=1 TotalDurationSec=143", durable)
	}
	if cached := getStats(t, srv.URL, accountID); cached.CallCount != 1 {
		t.Fatalf("cached stats %+v, want CallCount=1", cached)
	}
}

// TestRecordingIsMarkedProcessed reproduces "calls land but their recordings
// never get marked processed, and nothing shows up in the logs". The recording
// goroutine inherits the request context, which is cancelled the moment the
// handler returns, so the UPDATE never runs and its error is discarded.
func TestRecordingIsMarkedProcessed(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	if resp := post(t, srv.URL+"/webhooks/calls", eventJSON(eventID, callID, accountID)); resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d, want 200", resp.StatusCode)
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		var processed bool
		row := st.Pool().QueryRow(ctx,
			`SELECT recording_processed FROM calls WHERE call_id = $1`, callID)
		if err := row.Scan(&processed); err != nil {
			t.Fatalf("scan: %v", err)
		}
		if processed {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("recording was never marked processed")
		}
		time.Sleep(25 * time.Millisecond)
	}
}

type statsResponse struct {
	CallCount        int64 `json:"call_count"`
	TotalDurationSec int64 `json:"total_duration_sec"`
}

func getStats(t *testing.T, baseURL, accountID string) statsResponse {
	t.Helper()
	resp, err := http.Get(baseURL + "/accounts/" + accountID + "/stats")
	if err != nil {
		t.Fatalf("get stats: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	var out statsResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode stats: %v", err)
	}
	return out
}
