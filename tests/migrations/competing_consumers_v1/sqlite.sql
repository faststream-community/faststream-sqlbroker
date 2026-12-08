CREATE TABLE {message} (
    id INTEGER NOT NULL PRIMARY KEY AUTOINCREMENT,
    queue VARCHAR(255) NOT NULL,
    headers JSON,
    payload BLOB NOT NULL,
    state VARCHAR(9) NOT NULL,
    attempts_count BIGINT NOT NULL,
    deliveries_count BIGINT NOT NULL,
    created_at DATETIME NOT NULL,
    first_attempt_at DATETIME,
    next_attempt_at DATETIME NOT NULL,
    last_attempt_at DATETIME,
    acquired_at DATETIME,
    CHECK (state IN ('PUBLISHED', 'FETCHED', 'ACKED', 'REJECTED', 'NACKED'))
);

CREATE TABLE {archive} (
    id INTEGER NOT NULL,
    queue VARCHAR(255) NOT NULL,
    headers JSON,
    payload BLOB NOT NULL,
    state VARCHAR(9) NOT NULL,
    attempts_count BIGINT NOT NULL,
    deliveries_count BIGINT NOT NULL,
    created_at DATETIME NOT NULL,
    first_attempt_at DATETIME,
    last_attempt_at DATETIME,
    archived_at DATETIME NOT NULL,
    PRIMARY KEY (id),
    CHECK (state IN ('PUBLISHED', 'FETCHED', 'ACKED', 'REJECTED', 'NACKED'))
);

CREATE INDEX ix_{archive}_queue ON {archive} (queue);

CREATE INDEX ix_{archive}_state ON {archive} (state);

CREATE INDEX ix_{message}_next_attempt_at ON {message} (next_attempt_at);

CREATE INDEX ix_{message}_queue ON {message} (queue);

CREATE INDEX ix_{message}_state ON {message} (state);
