package store_test

import (
	"context"
	"testing"

	"github.com/convin/webhook-ingest/internal/store"
	"github.com/convin/webhook-ingest/internal/testutil"
)

// TestInsertEventRejectsDuplicateEventID is the deterministic form of the
// duplicate-delivery race: nothing in the schema stops the same event_id being
// stored twice, so the check-then-insert in the service can never be safe.
// Before migration 002 this test stores two rows and fails.
func TestInsertEventRejectsDuplicateEventID(t *testing.T) {
	s := testutil.NewStore(t)
	eventID, callID, accountID := testutil.IDs(t, s)
	ctx := context.Background()

	evt := store.Event{
		EventID: eventID, CallID: callID, AccountID: accountID,
		Status: "completed", DurationSec: 10, Payload: []byte(`{}`),
	}
	if err := s.InsertEvent(ctx, evt); err != nil {
		t.Fatalf("first InsertEvent: %v", err)
	}
	if err := s.InsertEvent(ctx, evt); err == nil {
		t.Fatal("second InsertEvent succeeded; event_id is not unique in the schema")
	}

	var n int
	row := s.Pool().QueryRow(ctx, `SELECT count(*) FROM events WHERE event_id = $1`, eventID)
	if err := row.Scan(&n); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if n != 1 {
		t.Fatalf("stored %d rows for %s, want 1", n, eventID)
	}
}
