CREATE TABLE jobs (
    id UUID NOT NULL PRIMARY KEY,
    cluster_id INTEGER NOT NULL,
    state job_state NOT NULL CHECK(state IN ('running', 'done', 'failed'))
);