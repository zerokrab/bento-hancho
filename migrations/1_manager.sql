CREATE TABLE jobs (
    id TEXT NOT NULL PRIMARY KEY,
    cluster_id INTEGER NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('running', 'done', 'failed'))
);