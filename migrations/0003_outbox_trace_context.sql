-- Add W3C Trace Context columns to Transactional Outbox (ADR 0012 / Spec 006).

ALTER TABLE outbox_events
    ADD COLUMN IF NOT EXISTS traceparent TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS tracestate  TEXT NOT NULL DEFAULT '';
