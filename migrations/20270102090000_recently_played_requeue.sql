-- A job that is queued again is asked about anew, in case somebody played its
-- film or show since. Until then it counts as not known.
CREATE TRIGGER IF NOT EXISTS jobs_requeued_forget_played
AFTER UPDATE OF status ON jobs
WHEN NEW.status = 'queued' AND OLD.status != 'queued'
    AND NEW.recently_played IS NOT NULL
BEGIN
    UPDATE jobs SET recently_played = NULL WHERE id = NEW.id;
END;

INSERT OR REPLACE INTO schema_info (key, value) VALUES
    ('schema_version', '23'),
    ('min_compatible_version', '0.2.5'),
    ('last_updated', datetime('now'));
