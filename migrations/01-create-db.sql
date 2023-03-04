CREATE TABLE IF NOT EXISTS systems (
    id TEXT PRIMARY KEY, -- UUID
    name TEXT NOT NULL,
    description TEXT,
    api_key TEXT NOT NULL,
    default_prompt TEXT,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT (now() AT TIME ZONE 'UTC'),
    modified_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT (now() AT TIME ZONE 'UTC')
);

CREATE TABLE IF NOT EXISTS talkgroups (
    system_id TEXT REFERENCES systems(id),
    id INTEGER,
    name TEXT,
    description TEXT,
    tag TEXT,
    category TEXT,
    mode TEXT,
    transcribe BOOLEAN NOT NULL DEFAULT FALSE,
    prompt TEXT,
    last_seen TIMESTAMP WITH TIME ZONE,
    PRIMARY KEY (system_id, id)
);

CREATE TABLE IF NOT EXISTS calls (
    id TEXT UNIQUE NOT NULL,
    audio_file TEXT UNIQUE NOT NULL, -- S3 key
    system_id TEXT REFERENCES systems(id),
    talkgroup_id INTEGER NOT NULL,
    start_time BIGINT NOT NULL,
    end_time BIGINT NOT NULL,
    PRIMARY KEY (system_id, talkgroup_id, start_time)
);

CREATE TABLE IF NOT EXISTS transcripts (
    call_id TEXT REFERENCES calls(id),
    audio_file TEXT PRIMARY KEY REFERENCES calls(audio_file),
    text TEXT NOT NULL,
    parts JSONB NOT NULL
);

CREATE OR REPLACE FUNCTION update_modified_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.modified_at = now() AT TIME ZONE 'UTC';
    RETURN NEW;
END;
$$ language 'plpgsql';

CREATE OR REPLACE TRIGGER update_systems_modtime BEFORE UPDATE ON systems FOR EACH ROW EXECUTE PROCEDURE update_modified_column();
