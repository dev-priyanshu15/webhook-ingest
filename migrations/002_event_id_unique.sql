-- The service deduplicates redeliveries on event_id, which only holds if the
-- database refuses a second row for the same id. Without this constraint two
-- concurrent deliveries can both pass an existence check and both insert.

-- Collapse any duplicates an earlier deployment already stored, keeping the
-- first row received for each event_id.
DELETE FROM events a
      USING events b
      WHERE a.event_id = b.event_id
        AND a.id > b.id;

-- Replaces the plain lookup index from 001: unique already serves those reads.
DROP INDEX IF EXISTS idx_events_event_id;

CREATE UNIQUE INDEX IF NOT EXISTS idx_events_event_id_unique ON events (event_id);
