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

// TestRecordDeliveryIsIdempotent asserts the whole delivery — event row, call
// row, and durable aggregate — moves exactly once for a repeated event_id.
func TestRecordDeliveryIsIdempotent(t *testing.T) {
	s := testutil.NewStore(t)
	eventID, callID, accountID := testutil.IDs(t, s)
	ctx := context.Background()

	evt := store.Event{
		EventID: eventID, CallID: callID, AccountID: accountID,
		Status: "completed", DurationSec: 30, Payload: []byte(`{}`),
	}

	applied, err := s.RecordDelivery(ctx, evt)
	if err != nil {
		t.Fatalf("first RecordDelivery: %v", err)
	}
	if !applied {
		t.Fatal("first delivery should have been applied")
	}

	applied, err = s.RecordDelivery(ctx, evt)
	if err != nil {
		t.Fatalf("second RecordDelivery: %v", err)
	}
	if applied {
		t.Fatal("redelivery should not have been applied a second time")
	}

	got, err := s.AccountStats(ctx, accountID)
	if err != nil {
		t.Fatalf("AccountStats: %v", err)
	}
	if got.CallCount != 1 || got.TotalDurationSec != 30 {
		t.Fatalf("got %+v, want CallCount=1 TotalDurationSec=30", got)
	}
}
