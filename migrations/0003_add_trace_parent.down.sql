-- 0003_add_trace_parent.down.sql

DROP INDEX IF EXISTS idx_notifications_trace_parent;

ALTER TABLE notifications
  DROP COLUMN IF EXISTS trace_parent;
