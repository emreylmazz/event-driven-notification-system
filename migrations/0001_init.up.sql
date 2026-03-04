-- 0001_init.up.sql

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- batches
CREATE TABLE IF NOT EXISTS notification_batches (
  id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
  idempotency_key TEXT UNIQUE NULL,
  requested_count INT NOT NULL,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- notifications
CREATE TABLE IF NOT EXISTS notifications (
  id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
  batch_id            UUID NULL REFERENCES notification_batches(id) ON DELETE SET NULL,

  recipient           TEXT NOT NULL,
  channel             TEXT NOT NULL CHECK (channel IN ('SMS','EMAIL','PUSH')),
  content             TEXT NOT NULL,
  priority            TEXT NOT NULL CHECK (priority IN ('HIGH','NORMAL','LOW')),

  status              TEXT NOT NULL CHECK (status IN ('PENDING','QUEUED','PROCESSING','SENT','FAILED','CANCELED','SCHEDULED')),

  scheduled_at        TIMESTAMPTZ NULL,
  provider_message_id TEXT NULL,

  attempt_count       INT NOT NULL DEFAULT 0,
  max_attempts        INT NOT NULL DEFAULT 5,
  next_retry_at       TIMESTAMPTZ NULL,

  correlation_id      UUID NOT NULL DEFAULT uuid_generate_v4(),
  idempotency_key     TEXT UNIQUE NULL,

  canceled_at         TIMESTAMPTZ NULL,
  created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- attempts (audit)
CREATE TABLE IF NOT EXISTS notification_attempts (
  id              BIGSERIAL PRIMARY KEY,
  notification_id UUID NOT NULL REFERENCES notifications(id) ON DELETE CASCADE,
  attempt_no      INT NOT NULL,

  request_payload JSONB NOT NULL DEFAULT '{}'::jsonb,
  response_status INT NULL,
  response_body   TEXT NULL,

  error           TEXT NULL,
  latency_ms      INT NULL,

  created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Helpful indexes
CREATE INDEX IF NOT EXISTS idx_notifications_status_channel_created
  ON notifications (status, channel, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_notifications_batch_id
  ON notifications (batch_id);

CREATE INDEX IF NOT EXISTS idx_notifications_next_retry_at
  ON notifications (next_retry_at);

CREATE INDEX IF NOT EXISTS idx_attempts_notification_id_created
  ON notification_attempts (notification_id, created_at DESC);

-- updated_at auto-update trigger
CREATE OR REPLACE FUNCTION set_updated_at()
RETURNS TRIGGER AS $$
BEGIN
  NEW.updated_at = now();
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_set_updated_at ON notifications;
CREATE TRIGGER trg_set_updated_at
BEFORE UPDATE ON notifications
FOR EACH ROW
EXECUTE FUNCTION set_updated_at();
