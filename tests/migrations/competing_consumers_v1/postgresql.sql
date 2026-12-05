CREATE TABLE {message} (
    id BIGSERIAL NOT NULL,
    queue VARCHAR(255) NOT NULL,
    headers JSONB,
    payload BYTEA NOT NULL,
    state VARCHAR(9) NOT NULL,
    attempts_count BIGINT NOT NULL,
    deliveries_count BIGINT NOT NULL,
    created_at TIMESTAMP WITHOUT TIME ZONE NOT NULL,
    first_attempt_at TIMESTAMP WITHOUT TIME ZONE,
    next_attempt_at TIMESTAMP WITHOUT TIME ZONE NOT NULL,
    last_attempt_at TIMESTAMP WITHOUT TIME ZONE,
    acquired_at TIMESTAMP WITHOUT TIME ZONE,
    PRIMARY KEY (id),
    CHECK (state IN ('PUBLISHED', 'FETCHED', 'ACKED', 'REJECTED', 'NACKED'))
);

CREATE TABLE {archive} (
    id BIGSERIAL NOT NULL,
    queue VARCHAR(255) NOT NULL,
    headers JSONB,
    payload BYTEA NOT NULL,
    state VARCHAR(9) NOT NULL,
    attempts_count BIGINT NOT NULL,
    deliveries_count BIGINT NOT NULL,
    created_at TIMESTAMP WITHOUT TIME ZONE NOT NULL,
    first_attempt_at TIMESTAMP WITHOUT TIME ZONE,
    last_attempt_at TIMESTAMP WITHOUT TIME ZONE,
    archived_at TIMESTAMP WITHOUT TIME ZONE NOT NULL,
    PRIMARY KEY (id),
    CHECK (state IN ('PUBLISHED', 'FETCHED', 'ACKED', 'REJECTED', 'NACKED'))
);

CREATE INDEX ix_{archive}_queue ON {archive} (queue);

CREATE INDEX ix_{archive}_state ON {archive} (state);

CREATE INDEX ix_{message}_next_attempt_at ON {message} (next_attempt_at);

CREATE INDEX ix_{message}_queue ON {message} (queue);

CREATE INDEX ix_{message}_state ON {message} (state);
