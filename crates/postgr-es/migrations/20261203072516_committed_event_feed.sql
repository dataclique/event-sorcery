-- A migration alone cannot attest that a store has never contained history.
CREATE TABLE committed_feed_lifecycle (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    generation UUID
);

CREATE TABLE committed_feed_anchor (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    generation UUID NOT NULL,
    position BIGINT CHECK (position > 0)
);

CREATE TABLE committed_events (
    generation UUID NOT NULL,
    position BIGINT NOT NULL CHECK (position > 0),
    predecessor BIGINT CHECK (predecessor > 0 AND predecessor < position),
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    sequence BIGINT NOT NULL CHECK (sequence > 0),
    PRIMARY KEY (generation, position),
    UNIQUE NULLS NOT DISTINCT (generation, predecessor),
    UNIQUE (aggregate_type, aggregate_id, sequence),
    FOREIGN KEY (aggregate_type, aggregate_id, sequence)
        REFERENCES events (aggregate_type, aggregate_id, sequence)
);
