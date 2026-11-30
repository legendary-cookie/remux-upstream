CREATE TABLE channel_play_results (
    media_id TEXT NOT NULL PRIMARY KEY REFERENCES media(id) ON DELETE CASCADE,
    ok BOOLEAN NOT NULL,
    width INTEGER,
    height INTEGER,
    video_codec TEXT,
    reason TEXT,
    checked_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    ok_count INTEGER NOT NULL DEFAULT 0,
    fail_count INTEGER NOT NULL DEFAULT 0
);
