-- The trace an outbox row was written in (a W3C traceparent). The relay sends later, on its
-- own thread, after the request is over; without this, every event started a new trace and
-- an order could not be followed from the request to the consumer.
ALTER TABLE outbox ADD COLUMN traceparent TEXT;
