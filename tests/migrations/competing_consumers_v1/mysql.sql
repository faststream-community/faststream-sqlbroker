CREATE TABLE {message} (
    id BIGINT NOT NULL AUTO_INCREMENT,
    queue VARCHAR(255) NOT NULL,
    headers JSON,
    payload BLOB NOT NULL,
    state VARCHAR(9) COLLATE utf8mb4_0900_bin NOT NULL,
    attempts_count BIGINT NOT NULL,
    deliveries_count BIGINT NOT NULL,
    created_at DATETIME(6) NOT NULL,
    first_attempt_at DATETIME(6),
    next_attempt_at DATETIME(6) NOT NULL,
    last_attempt_at DATETIME(6),
    acquired_at DATETIME(6),
    PRIMARY KEY (id),
    CHECK (state IN ('PUBLISHED', 'FETCHED', 'ACKED', 'REJECTED', 'NACKED'))
);

CREATE TABLE {archive} (
    id BIGINT NOT NULL AUTO_INCREMENT,
    queue VARCHAR(255) NOT NULL,
    headers JSON,
    payload BLOB NOT NULL,
    state VARCHAR(9) COLLATE utf8mb4_0900_bin NOT NULL,
    attempts_count BIGINT NOT NULL,
    deliveries_count BIGINT NOT NULL,
    created_at DATETIME(6) NOT NULL,
    first_attempt_at DATETIME(6),
    last_attempt_at DATETIME(6),
    archived_at DATETIME(6) NOT NULL,
    PRIMARY KEY (id),
    CHECK (state IN ('PUBLISHED', 'FETCHED', 'ACKED', 'REJECTED', 'NACKED'))
);

CREATE INDEX ix_{archive}_queue ON {archive} (queue);

CREATE INDEX ix_{archive}_state ON {archive} (state);

CREATE INDEX ix_{message}_next_attempt_at ON {message} (next_attempt_at);

CREATE INDEX ix_{message}_queue ON {message} (queue);

CREATE INDEX ix_{message}_state ON {message} (state);
