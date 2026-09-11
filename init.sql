-- Runs automatically on first postgres container start.

CREATE TABLE IF NOT EXISTS step (
    id            SERIAL PRIMARY KEY,
    profile_id    VARCHAR(64)  NOT NULL,
    step_position INT          NOT NULL,
    name          VARCHAR(255) NOT NULL,
    event_time    TIMESTAMP    NOT NULL
);

CREATE INDEX IF NOT EXISTS ix_step_profile_id_position ON step (profile_id, step_position);
