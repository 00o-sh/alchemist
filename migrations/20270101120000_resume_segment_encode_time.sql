-- How long each part of a film took to encode, so that a film finished after a
-- restart gets the time of all its parts and not only of those since then.
ALTER TABLE job_resume_segments ADD COLUMN encode_secs REAL NOT NULL DEFAULT 0;

INSERT OR REPLACE INTO schema_info (key, value) VALUES
    ('schema_version', '20'),
    ('min_compatible_version', '0.2.5'),
    ('last_updated', datetime('now'));
