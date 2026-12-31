ALTER TABLE friend_requests ADD COLUMN message_id BLOB;
UPDATE friend_requests SET message_id = randomblob(32);
ALTER TABLE friend_requests ALTER COLUMN message_id SET NOT NULL;
ALTER TABLE friend_requests ADD COLUMN request_message_id BLOB DEFAULT NULL;
ALTER TABLE friend_requests ADD COLUMN delivery_status SMALLINT NOT NULL DEFAULT 0;
ALTER TABLE friend_requests ADD COLUMN delivery_reason VARCHAR(256) DEFAULT NULL;
ALTER TABLE friend_requests ADD COLUMN delivery_at BIGINT NOT NULL DEFAULT 0;
CREATE INDEX IF NOT EXISTS idx_friend_requests_message_id ON friend_requests (message_id);
