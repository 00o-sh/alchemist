-- Whether somebody played the film or show of a queued file in the last 12
-- months, from Tautulli. NULL while that is not known.
ALTER TABLE jobs ADD COLUMN recently_played INTEGER;

INSERT OR REPLACE INTO schema_info (key, value) VALUES
    ('schema_version', '22'),
    ('min_compatible_version', '0.2.5'),
    ('last_updated', datetime('now'));
