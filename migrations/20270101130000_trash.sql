-- Files that were moved aside instead of deleted, until `delete_after`.
--   kind: 'original' for the file that was converted, 'converted' for a
--         conversion that gave way to its restored original.
CREATE TABLE IF NOT EXISTS trash (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id INTEGER NOT NULL,
    original_path TEXT NOT NULL,
    trash_path TEXT NOT NULL UNIQUE,
    kind TEXT NOT NULL DEFAULT 'original',
    size_bytes INTEGER NOT NULL DEFAULT 0,
    trashed_at INTEGER NOT NULL,
    delete_after INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_trash_delete_after ON trash(delete_after);

INSERT OR REPLACE INTO schema_info (key, value) VALUES
    ('schema_version', '21'),
    ('min_compatible_version', '0.2.5'),
    ('last_updated', datetime('now'));
