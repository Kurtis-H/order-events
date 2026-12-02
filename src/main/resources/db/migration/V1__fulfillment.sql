-- The orders the producer side has taken.
CREATE TABLE orders (
    id        BIGSERIAL PRIMARY KEY,
    show_id   BIGINT    NOT NULL,
    seats     INTEGER   NOT NULL,
    cancelled BOOLEAN   NOT NULL DEFAULT FALSE
);

-- The consumer side's view: seats sold per show.
CREATE TABLE seats_sold (
    show_id BIGINT  PRIMARY KEY,
    seats   INTEGER NOT NULL
);

-- Every message already applied. Written in the same transaction as the change it made,
-- so a redelivered message is recognized and skipped.
CREATE TABLE processed_messages (
    message_id   UUID        PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- What reached the dead-letter topic, kept for inspection.
CREATE TABLE dead_letters (
    id          BIGSERIAL   PRIMARY KEY,
    message_key TEXT,
    payload     TEXT        NOT NULL,
    reason      TEXT,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
