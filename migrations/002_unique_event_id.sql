-- Drop the old non-unique index and replace with a unique constraint.
DROP INDEX IF EXISTS idx_events_event_id;
CREATE UNIQUE INDEX IF NOT EXISTS idx_events_event_id_unique ON events(event_id);
