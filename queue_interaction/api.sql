CREATE TABLE IF NOT EXISTS quota (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    capacity integer NOT NULL CHECK (capacity >= 0),
    reserved integer NOT NULL DEFAULT 0 CHECK (reserved >= 0),
    spent integer NOT NULL DEFAULT 0 CHECK (spent >= 0),

    CHECK (reserved + spent <= capacity)
);

CREATE TABLE IF NOT EXISTS jobs (
    id uuid PRIMARY KEY,
    status text NOT NULL CHECK (status IN
        ('ACCEPTED','RESERVED','PROCESSED','DONE','COMPENSATING','CANCELLED','FAILED')),
    csv text,
    result jsonb,
    completed_at timestamptz,
    error text
);
