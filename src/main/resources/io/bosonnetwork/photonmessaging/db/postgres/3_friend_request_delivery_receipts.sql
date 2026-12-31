ALTER TABLE friend_requests ADD COLUMN message_id BYTEA;
-- Concatenate two 16-byte binary UUIDs to backfill 32-byte IDs without requiring pgcrypto.
UPDATE friend_requests SET message_id = uuid_send(gen_random_uuid()) || uuid_send(gen_random_uuid());
ALTER TABLE friend_requests ALTER COLUMN message_id SET NOT NULL;
ALTER TABLE friend_requests ADD COLUMN request_message_id BYTEA DEFAULT NULL;
ALTER TABLE friend_requests ADD COLUMN delivery_status SMALLINT NOT NULL DEFAULT 0;
ALTER TABLE friend_requests ADD COLUMN delivery_reason VARCHAR(256) DEFAULT NULL;
ALTER TABLE friend_requests ADD COLUMN delivery_at BIGINT NOT NULL DEFAULT 0;
CREATE INDEX IF NOT EXISTS idx_friend_requests_message_id ON friend_requests (message_id);
