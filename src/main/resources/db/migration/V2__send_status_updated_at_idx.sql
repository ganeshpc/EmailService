-- The expiry job deletes by age alone, oldest first, in small batches.
-- send_status_source_service_updated_at_idx starts with source_service, so it
-- cannot serve a scan that has no service name. This index can.

CREATE INDEX send_status_updated_at_idx ON send_status (updated_at);
