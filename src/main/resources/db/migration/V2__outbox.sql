-- Transactional outbox: an order's event is written here in the same transaction as the
-- order, so the two commit or roll back together. OutboxRelay publishes rows to Kafka and
-- marks them; a crash anywhere in between leaves the row unpublished, and it goes out on the
-- next pass. A row can be sent twice (crash after the send, before the mark), never lost:
-- the consumer drops the repeat by messageId (processed_messages).
CREATE TABLE outbox (
    id           BIGSERIAL   PRIMARY KEY,
    message_key  TEXT        NOT NULL,
    payload      TEXT        NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);

-- The relay only ever looks for what's left to send.
CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL;
