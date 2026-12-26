CREATE TABLE IF NOT EXISTS events (
 event_id text PRIMARY KEY, order_id bigint NOT NULL, kind text NOT NULL,
 city text NOT NULL, amount_idr bigint NOT NULL, event_time timestamptz NOT NULL,
 received_at timestamptz DEFAULT now(), UNIQUE(order_id,kind)
);
CREATE INDEX IF NOT EXISTS events_time ON events(event_time);
CREATE TABLE IF NOT EXISTS quarantine (
 payload text NOT NULL, reason text NOT NULL, received_at timestamptz DEFAULT now(),
 PRIMARY KEY(payload,reason)
);
CREATE OR REPLACE VIEW live_orders AS
 SELECT order_id,
 max(city) FILTER (WHERE kind='ordered') AS city,
 max(amount_idr) FILTER (WHERE kind='ordered') AS order_idr,
 max(amount_idr) FILTER (WHERE kind='paid') AS paid_idr,
 max(event_time) FILTER (WHERE kind='ordered') AS ordered_at,
 max(event_time) FILTER (WHERE kind='paid') AS paid_at,
 max(event_time) FILTER (WHERE kind='delivered') AS delivered_at
 FROM events GROUP BY order_id;
