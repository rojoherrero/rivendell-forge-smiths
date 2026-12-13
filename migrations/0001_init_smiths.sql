-- Smiths / Workforce initial schema (lives inside Postgres schema `smiths`).

CREATE TABLE IF NOT EXISTS smiths (
    identity_id UUID PRIMARY KEY,
    email TEXT NOT NULL DEFAULT '',
    display_name TEXT NOT NULL,
    rank TEXT NOT NULL CHECK (rank IN ('apprentice', 'journeyman', 'master')),
    availability TEXT NOT NULL CHECK (availability IN ('available', 'forging', 'resting', 'unavailable')),
    active BOOLEAN NOT NULL DEFAULT TRUE,
    bio TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    deactivated_at TIMESTAMPTZ NULL
);

CREATE INDEX IF NOT EXISTS idx_smiths_active_rank_availability
    ON smiths (active, rank, availability);

CREATE TABLE IF NOT EXISTS smith_specialties (
    identity_id UUID NOT NULL REFERENCES smiths(identity_id) ON DELETE CASCADE,
    specialty TEXT NOT NULL CHECK (
        specialty IN (
            'blades',
            'armor',
            'mithril_work',
            'runesmithing',
            'jewelry',
            'archery_fletching',
            'restoration'
        )
    ),
    PRIMARY KEY (identity_id, specialty)
);

CREATE INDEX IF NOT EXISTS idx_smith_specialties_specialty
    ON smith_specialties (specialty);

CREATE TABLE IF NOT EXISTS processed_events (
    event_id UUID PRIMARY KEY,
    event_type TEXT NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
