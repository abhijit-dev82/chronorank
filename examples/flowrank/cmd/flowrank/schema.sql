CREATE TABLE IF NOT EXISTS flow_archive_cursors (
    topic text NOT NULL,
    partition_id integer NOT NULL CHECK (partition_id >= 0),
    next_offset bigint NOT NULL CHECK (next_offset >= 0),
    PRIMARY KEY (topic, partition_id)
);
CREATE TABLE IF NOT EXISTS flow_samples (
    topic text NOT NULL,
    partition_id integer NOT NULL,
    source_offset bigint NOT NULL CHECK (source_offset >= 0),
    at_ns bigint NOT NULL,
    tenant text NOT NULL,
    flow_key text NOT NULL,
    estimated_bytes bigint NOT NULL CHECK (estimated_bytes >= 0),
    PRIMARY KEY (topic, partition_id, source_offset),
    FOREIGN KEY (topic, partition_id) REFERENCES flow_archive_cursors (topic, partition_id)
);
CREATE INDEX IF NOT EXISTS flow_samples_topic_time ON flow_samples (topic, at_ns);

-- Rows archived before metric selection used only estimated_bytes. Keep
-- them replayable while retaining the original payload for all new records.
ALTER TABLE flow_samples ADD COLUMN IF NOT EXISTS payload bytea;
ALTER TABLE flow_samples ADD COLUMN IF NOT EXISTS payload_format text;
-- Binary metadata arrives in a Kafka header. JSON records already carry it
-- inside the archived payload. NULL also covers older binary records.
ALTER TABLE flow_samples ADD COLUMN IF NOT EXISTS metadata_json bytea;
ALTER TABLE flow_samples ALTER COLUMN estimated_bytes DROP NOT NULL;
