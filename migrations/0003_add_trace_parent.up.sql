-- 0003_add_trace_parent.up.sql

ALTER TABLE notifications
  ADD COLUMN IF NOT EXISTS trace_parent TEXT NULL;

CREATE INDEX IF NOT EXISTS idx_notifications_trace_parent
  ON notifications (trace_parent);
