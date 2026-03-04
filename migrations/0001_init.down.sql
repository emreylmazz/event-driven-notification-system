-- 0001_init.down.sql

DROP TRIGGER IF EXISTS trg_set_updated_at ON notifications;
DROP FUNCTION IF EXISTS set_updated_at();

DROP INDEX IF EXISTS idx_attempts_notification_id_created;
DROP INDEX IF EXISTS idx_notifications_next_retry_at;
DROP INDEX IF EXISTS idx_notifications_batch_id;
DROP INDEX IF EXISTS idx_notifications_status_channel_created;

DROP TABLE IF EXISTS notification_attempts;
DROP TABLE IF EXISTS notifications;
DROP TABLE IF EXISTS notification_batches;
