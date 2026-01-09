CREATE TABLE workers (
    id TEXT NOT NULL PRIMARY KEY,
    api_url TEXT NOT NULL,
    taskdb_url TEXT NOT NULL
);

CREATE TABLE jobs (
    id TEXT NOT NULL PRIMARY KEY, -- Main UUID, as seen by external users
    job_type TEXT NOT NULL CHECK(job_type IN ('Stark', 'Groth16', 'Groth16Blake3')),
    worker_id TEXT NOT NULL, -- Worker assigned to initial job
    user_id TEXT NOT NULL, -- AKA api_key, it's complicated...
    state TEXT NOT NULL CHECK(state IN ('running', 'done', 'failed')),
    last_update TEXT,
    retries INTEGER NOT NULL,
    -- Stark fields
    image_id TEXT, -- Image ID
    input_id TEXT, -- Input ID
    exec_only BOOLEAN,
    -- Snark fields
    session_id TEXT,
    FOREIGN KEY (worker_id) REFERENCES workers(id)
);

-- Tracks job ids and state for job retries
CREATE TABLE job_retries (
    id TEXT NOT NULL PRIMARY KEY, -- Generated UUID
    parent_job TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('running', 'done', 'failed')),
    last_update TEXT,
    FOREIGN KEY (parent_job) REFERENCES jobs(id)
);

-- Stores cycle counts for (image, input) pairs
-- Primarily used to estimate completion time for jobs
-- when monitoring for timeouts.
CREATE TABLE exec_stats (
    image_id TEXT NOT NULL,
    input_id TEXT NOT NULL,
    cycle_count INTEGER NOT NULL,
    segments INTEGER NOT NULL,
    total_cycles INTEGER NOT NULL,
    PRIMARY KEY (image_id, input_id)
);