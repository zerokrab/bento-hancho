CREATE TABLE workers (
    id TEXT NOT NULL PRIMARY KEY,
    rest_api TEXT NOT NULL,
    task_db TEXT NOT NULL,
    running_jobs INTEGER NOT NULL DEFAULT 0,
    completed_jobs INTEGER NOT NULL DEFAULT 0,
    failed_jobs INTEGER NOT NULL DEFAULT 0
);

-- Maps the job IDs customers see to those that workers create
CREATE TABLE job_mappings (
    customer_id TEXT NOT NULL PRIMARY KEY,
    hancho_ids TEXT NOT NULL,
);

CREATE TABLE stark_jobs (
    id TEXT NOT NULL PRIMARY KEY, -- Main UUID, as seen by customers
    image_id TEXT NOT NULL, -- Image ID
    input_id TEXT NOT NULL, -- Input ID
    exec_only BOOLEAN NOT NULL,
    worker_id TEXT NOT NULL, -- Worker assigned to initial job
    state TEXT NOT NULL CHECK(state IN ('running', 'done', 'failed')),
    last_update TEXT,
    retries INTEGER NOT NULL,
    FOREIGN KEY (worker_id) REFERENCES workers(id)
);

CREATE TABLE snark_jobs (
    id TEXT NOT NULL PRIMARY KEY, -- Main UUID, as seen by customers
    session_id TEXT NOT NULL,
    compression_type TEXT NOT NULL CHECK(compression_type IN ('Groth16', 'Blake3Groth16')),
    worker_id TEXT NOT NULL, -- Worker assigned to initial job
    state TEXT NOT NULL CHECK(state IN ('running', 'done', 'failed')),
    last_update TEXT,
    retries INTEGER NOT NULL,
    FOREIGN KEY (worker_id) REFERENCES workers(id)
);

CREATE TABLE job_retries (
    id TEXT NOT NULL PRIMARY KEY, -- Generated UUID
    parent_job TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('running', 'done', 'failed')),
    last_update TEXT,
    FOREIGN KEY (parent_job) REFERENCES jobs(id)
);

CREATE TABLE exec_stats (
    image_id TEXT NOT NULL,
    input_id TEXT NOT NULL,
    cycle_count INTEGER NOT NULL,
    segments INTEGER NOT NULL,
    total_cycles INTEGER NOT NULL,
    PRIMARY KEY (image_id, input_id)
);