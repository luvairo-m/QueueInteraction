CREATE TABLE IF NOT EXISTS reports (
    job_id uuid PRIMARY KEY,
    status text NOT NULL CHECK (status IN ('PREPARED','FAILED','INVALIDATED')),
    result jsonb,
    completed_at timestamptz,
    error text
);
