ALTER TABLE friend_requests ADD COLUMN accepted_by BLOB DEFAULT NULL;
ALTER TABLE friend_requests ADD COLUMN incoming_message_id BLOB DEFAULT NULL;
ALTER TABLE friend_requests ADD COLUMN outgoing_message_id BLOB DEFAULT NULL;
ALTER TABLE friend_requests ADD COLUMN delivery_status SMALLINT NOT NULL DEFAULT 0;
ALTER TABLE friend_requests ADD COLUMN delivery_reason VARCHAR(256) DEFAULT NULL;
ALTER TABLE friend_requests ADD COLUMN delivery_at BIGINT NOT NULL DEFAULT 0;

UPDATE friend_requests SET accepted_by = id WHERE accepted = TRUE AND initiator != id;
UPDATE friend_requests SET outgoing_message_id = randomblob(32) WHERE initiator != id OR accepted = TRUE;
UPDATE friend_requests SET incoming_message_id = randomblob(32) WHERE initiator = id;

CREATE INDEX IF NOT EXISTS idx_friend_requests_outgoing_message_id ON friend_requests (outgoing_message_id);
