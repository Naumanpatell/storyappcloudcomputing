CREATE TABLE IF NOT EXISTS stories (
    id           SERIAL PRIMARY KEY,
    title        TEXT NOT NULL,
    content      TEXT NOT NULL DEFAULT '',
    story_bible  JSONB NOT NULL DEFAULT '{"characters": {}, "facts": []}',
    version      INT NOT NULL DEFAULT 0,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS story_events (
    id           SERIAL PRIMARY KEY,
    story_id     INT NOT NULL REFERENCES stories(id),
    version      INT NOT NULL,
    request_id   TEXT UNIQUE,
    author       TEXT NOT NULL,
    prompt       TEXT NOT NULL,
    passage      TEXT NOT NULL,
    agents       JSONB NOT NULL DEFAULT '{}',
    timings      JSONB NOT NULL DEFAULT '{}',
    notified     BOOLEAN NOT NULL DEFAULT false,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (story_id, version)
);

CREATE INDEX IF NOT EXISTS story_events_unnotified ON story_events (created_at) WHERE NOT notified;
