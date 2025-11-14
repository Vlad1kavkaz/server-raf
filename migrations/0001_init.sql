-- +goose Up
-- Таблица сессий (ровно под фронт)
CREATE TABLE IF NOT EXISTS sessions (
                                        id           TEXT PRIMARY KEY,
                                        file         TEXT NOT NULL,
                                        started_at   INTEGER NOT NULL, -- ms since epoch
                                        duration_sec INTEGER NOT NULL,
                                        bytes        INTEGER NOT NULL,
                                        status       TEXT NOT NULL CHECK (status IN ('ok','active','err')),
    a_device     TEXT NOT NULL,
    b_device     TEXT NOT NULL,
    a_ip         TEXT NOT NULL,
    b_ip         TEXT NOT NULL
    );

CREATE INDEX IF NOT EXISTS idx_sessions_started_at ON sessions(started_at DESC);
CREATE INDEX IF NOT EXISTS idx_sessions_status ON sessions(status);
CREATE INDEX IF NOT EXISTS idx_sessions_text ON sessions(a_device, b_device, a_ip, b_ip);

-- +goose Down
DROP TABLE IF EXISTS sessions;