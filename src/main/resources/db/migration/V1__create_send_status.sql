-- One row per email event. The event id is the primary key on purpose: it is the
-- idempotency (dedupe) key. Inserting the pending row is an atomic "claim", so two
-- consumers cannot both believe they are the first to see the event.
--
-- updated_at is the design's "timestamp": the moment the status last changed.
-- created_at is when the row was first claimed. The index on (source_service, updated_at)
-- is what the later status API uses to list a service's mail over a time range.
-- Rows are meant to expire after about 30 days; that delete job is a later slice,
-- so this migration does not schedule it.
--
-- Status values are stored in uppercase (PENDING, SENT, FAILED). The design prose
-- uses the lowercase words; the code and the tests use the enum names.

CREATE TABLE send_status (
    event_id VARCHAR(128) PRIMARY KEY,
    source_service VARCHAR(64) NOT NULL,
    correlation_id VARCHAR(128),
    status VARCHAR(16) NOT NULL,
    failure_reason TEXT,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    CONSTRAINT send_status_status_chk CHECK (status IN ('PENDING', 'SENT', 'FAILED'))
);

-- event_id is already indexed by the primary key.
CREATE INDEX send_status_source_service_updated_at_idx
    ON send_status (source_service, updated_at);
