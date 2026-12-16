-- Templates are immutable. A change is a new version, so an event already in
-- Kafka still renders with the version it named. This service only inserts.
-- There is no update and no delete.
--
-- template_owner is the claim on an id. The first insert wins, and the primary
-- key makes the loser wait. Two services cannot both own order-shipped.
-- Registrations then lock that row and take max(version)+1, so two versions of
-- the same id cannot pick the same number. Numbers start at 1 and are never
-- reused, because rows are never removed.

CREATE TABLE template_owner (
    template_id VARCHAR(64) PRIMARY KEY,
    owning_service VARCHAR(64) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE template_version (
    template_id VARCHAR(64) NOT NULL REFERENCES template_owner (template_id),
    version INTEGER NOT NULL,
    subject VARCHAR(500) NOT NULL,
    body_html TEXT NOT NULL,
    body_text TEXT,
    required_variables TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (template_id, version),
    CONSTRAINT template_version_version_chk CHECK (version >= 1)
);
