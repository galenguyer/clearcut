ALTER TABLE calls ADD COLUMN frequency BIGINT;
ALTER TABLE calls ADD COLUMN emergency BOOLEAN DEFAULT FALSE;

CREATE TABLE IF NOT EXISTS frequencies (
    call_id TEXT REFERENCES calls(id),
    frequency BIGINT NOT NULL,
    time BIGINT NOT NULL,
    pos FLOAT NOT NULL,
    len FLOAT NOT NULL,
    error_count INTEGER DEFAULT 0,
    spike_count INTEGER DEFAULT 0,
    PRIMARY KEY (call_id, frequency, time)
);
