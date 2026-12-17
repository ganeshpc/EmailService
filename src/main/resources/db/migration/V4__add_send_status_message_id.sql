-- The Message-ID header for one event. Delivery is at-least-once: a crash after
-- the mail server accepts the message and before this row is marked SENT, or a
-- connection that drops after DATA and before the 250 reply, sends the email
-- again. Storing the id here lets every attempt of this row use the same header,
-- so a mailbox that deduplicates on Message-ID hides the second copy.
--
-- This service generates the value at claim time (<uuid@domain>) and writes it
-- in the claim INSERT. Publishers do not supply it. The column is nullable so
-- rows written before this migration still load. A resume that finds NULL
-- assigns one id with an update that matches only while the column is null,
-- then reads it back, so two instances cannot send that event with two ids.
--
-- Rows expire after about 30 days. A later event that reuses the event id gets
-- a new row and a new random id, so it does not collide with the expired one.
--
-- 320 characters fits <uuid@hostname>: a UUID is 36 characters, a hostname is
-- at most 253, plus the two brackets and the @.

ALTER TABLE send_status ADD COLUMN message_id VARCHAR(320);
