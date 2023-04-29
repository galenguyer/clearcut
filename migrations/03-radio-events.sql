CREATE TABLE IF NOT EXISTS radio_events (
    system_id TEXT REFERENCES systems(id),
    radio_id INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    timestamp TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT (now() AT TIME ZONE 'UTC'),
    talkgroup_id INTEGER
);

ALTER TABLE calls ADD COLUMN received_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT (now() AT TIME ZONE 'UTC');
