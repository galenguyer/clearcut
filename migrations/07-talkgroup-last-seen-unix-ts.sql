ALTER TABLE talkgroups ALTER COLUMN last_seen TYPE BIGINT USING extract(epoch from last_seen)::BIGINT;

CREATE OR REPLACE FUNCTION update_last_seen()
RETURNS TRIGGER AS $$
BEGIN
    UPDATE talkgroups SET last_seen = extract(epoch from now())::INTEGER WHERE system_id = NEW.system_id AND id = NEW.talkgroup_id;
    RETURN NEW;
END;
$$ language 'plpgsql';
CREATE OR REPLACE TRIGGER update_talkgroups_last_seen AFTER INSERT ON calls FOR EACH ROW EXECUTE PROCEDURE update_last_seen();
