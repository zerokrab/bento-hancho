CREATE TABLE workers (
    id TEXT NOT NULL PRIMARY KEY,
    rest_api TEXT NOT NULL,
    task_db TEXT NOT NULL
);

CREATE TABLE slots (
    id INTEGER NOT NULL PRIMARY KEY,
    worker_id TEXT
);

CREATE TABLE jobs (
    id TEXT NOT NULL PRIMARY KEY, -- Main UUID, as seen by customers
    image_id TEXT NOT NULL, -- Image ID
    input_id TEXT NOT NULL, -- Input ID
    exec_only BOOLEAN NOT NULL,
    worker_id TEXT NOT NULL, -- Worker assigned to initial job
    state TEXT NOT NULL CHECK(state IN ('\"RUNNING\"', '\"SUCCEEDED\"','\"FAILED\"')),
    last_update TEXT,
    retries INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_params ON jobs (image_id,input_id);
CREATE INDEX IF NOT EXISTS idx_worker ON jobs (worker_id);

CREATE TABLE job_retries (
    id TEXT NOT NULL PRIMARY KEY, -- Generated UUID
    parent_job TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('\"RUNNING\"', '\"SUCCEEDED\"','\"FAILED\"')),
    last_update TEXT
);
CREATE INDEX IF NOT EXISTS idx_retry_parent ON job_retries (parent_job);

CREATE TABLE exec_stats (
    image_id TEXT NOT NULL,
    input_id TEXT NOT NULL,
    cycle_count INTEGER NOT NULL,
    segments INTEGER NOT NULL,
    total_cycles INTEGER NOT NULL,
    PRIMARY KEY (image_id, input_id)
);