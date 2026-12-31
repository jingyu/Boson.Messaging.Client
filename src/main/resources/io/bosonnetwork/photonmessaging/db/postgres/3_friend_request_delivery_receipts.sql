ALTER TABLE friend_requests ADD COLUMN accepted_by BYTEA DEFAULT NULL;
ALTER TABLE friend_requests ADD COLUMN incoming_message_id BYTEA DEFAULT NULL;
ALTER TABLE friend_requests ADD COLUMN outgoing_message_id BYTEA DEFAULT NULL;
ALTER TABLE friend_requests ADD COLUMN delivery_status SMALLINT NOT NULL DEFAULT 0;
ALTER TABLE friend_requests ADD COLUMN delivery_reason VARCHAR(256) DEFAULT NULL;
ALTER TABLE friend_requests ADD COLUMN delivery_at BIGINT NOT NULL DEFAULT 0;

UPDATE friend_requests SET accepted_by = id WHERE accepted = TRUE AND initiator != id;
-- Concatenate two 16-byte binary UUIDs to backfill 32-byte IDs without requiring pgcrypto.
UPDATE friend_requests SET outgoing_message_id = uuid_send(gen_random_uuid()) || uuid_send(gen_random_uuid()) WHERE initiator != id OR accepted = TRUE;
UPDATE friend_requests SET incoming_message_id = uuid_send(gen_random_uuid()) || uuid_send(gen_random_uuid()) WHERE initiator = id;

CREATE INDEX IF NOT EXISTS idx_friend_requests_outgoing_message_id ON friend_requests (outgoing_message_id);
