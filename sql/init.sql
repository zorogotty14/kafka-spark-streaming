-- sql/init.sql

CREATE TABLE IF NOT EXISTS event_aggregates (
    window_start        TIMESTAMP NOT NULL,
    window_end          TIMESTAMP NOT NULL,
    event_type          VARCHAR(50) NOT NULL,
    event_count         INTEGER NOT NULL,
    unique_users        INTEGER NOT NULL,
    total_revenue       FLOAT DEFAULT 0.0,
    processed_at        TIMESTAMP DEFAULT NOW(),
    PRIMARY KEY (window_start, event_type)
);

GRANT ALL ON event_aggregates TO streaming;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO streaming;