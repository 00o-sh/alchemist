-- An encode whose picture scored too low is queued once more at a better
-- quality setting, behind everything else of the same priority.
--   quality_retries: how many such tries the job has had.
--   quality_offset:  how far below the planned setting (CRF, CQ, ...) to go;
--                    lower settings mean better quality.
--   quality_tested:  1 when test clips have already confirmed the offset.
ALTER TABLE jobs ADD COLUMN quality_retries INTEGER NOT NULL DEFAULT 0;
ALTER TABLE jobs ADD COLUMN quality_offset INTEGER NOT NULL DEFAULT 0;
ALTER TABLE jobs ADD COLUMN quality_tested INTEGER NOT NULL DEFAULT 0;

INSERT OR REPLACE INTO schema_info (key, value) VALUES
    ('schema_version', '19'),
    ('min_compatible_version', '0.2.5'),
    ('last_updated', datetime('now'));
