SET LOCAL search_path = pg_catalog;

CREATE TABLE mnesis.authorities (
    stream BIGINT PRIMARY KEY REFERENCES mnesis.keys (number),
    epoch NUMERIC(20,0) NOT NULL CHECK (epoch BETWEEN 1 AND 18446744073709551615)
);

CREATE TABLE mnesis.commands (
    stream BIGINT NOT NULL REFERENCES mnesis.authorities (stream),
    id BYTEA NOT NULL CHECK (octet_length(id) = 32),
    fingerprint BYTEA NOT NULL CHECK (octet_length(fingerprint) = 32),
    schema_version BIGINT NOT NULL CHECK (schema_version BETWEEN 1 AND 4294967295),
    payload BYTEA NOT NULL,
    version NUMERIC(20,0) CHECK (version BETWEEN 1 AND 18446744073709551615),
    txid XID8,
    global_seq BIGINT CHECK (global_seq > 0),
    history BYTEA REFERENCES mnesis.history (value),
    PRIMARY KEY (stream, id),
    CHECK ((txid IS NULL) = (global_seq IS NULL)),
    CHECK ((history IS NULL) = (global_seq IS NULL)),
    CHECK (global_seq IS NULL OR version IS NOT NULL)
);
