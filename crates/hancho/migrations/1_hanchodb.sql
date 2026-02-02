CREATE TABLE workers (
    id TEXT NOT NULL PRIMARY KEY,
    state TEXT NOT NULL CHECK(state IN ('Online', 'Offline')),
    api_url TEXT NOT NULL,
    taskdb_url TEXT NOT NULL,
    max_cycles INTEGER NOT NULL
);

CREATE TABLE requests (
    id TEXT NOT NULL PRIMARY KEY, -- Main UUID, as seen by external users
    user_id TEXT NOT NULL, -- AKA api_key, it's complicated...
    state TEXT NOT NULL CHECK(state IN ('RUNNING', 'SUCCEEDED', 'FAILED')),
    created_at TEXT NOT NULL,
    last_updated TEXT,
    retries INTEGER NOT NULL,
    proof_type TEXT NOT NULL CHECK(proof_type IN ('Stark', 'Snark')),
    params TEXT NOT NULL, -- JSON encoded, job type specific parameters
    status TEXT NOT NULL
);

CREATE TABLE worker_jobs (
    id TEXT NOT NULL PRIMARY KEY, -- Generated UUID from bento
    worker_id TEXT NOT NULL,
    request_id TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('RUNNING', 'SUCCEEDED', 'FAILED')),
    created_at TEXT NOT NULL,
    expected_by TEXT,
    last_updated TEXT,
    FOREIGN KEY (request_id) REFERENCES requests(id),
    FOREIGN KEY (worker_id) REFERENCES workers(id),
    FOREIGN KEY (request_id) REFERENCES requests(id)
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