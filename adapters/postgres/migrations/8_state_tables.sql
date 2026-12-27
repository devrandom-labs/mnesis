SET LOCAL search_path = pg_catalog;

CREATE SEQUENCE mnesis.state_revision_seq
    AS bigint
    INCREMENT BY 1
    MINVALUE 1
    MAXVALUE 9223372036854775807
    START WITH 1
    CACHE 1
    NO CYCLE;

CREATE TABLE mnesis.state_entries (
    table_id BIGINT NOT NULL REFERENCES mnesis.keys (number),
    entry_key BYTEA NOT NULL CHECK (octet_length(entry_key) BETWEEN 1 AND 1024),
    revision BIGINT NOT NULL CHECK (revision > 0),
    expires_at NUMERIC(20,0) CHECK (expires_at >= 0 AND expires_at <= 18446744073709551615),
    value BYTEA NOT NULL,
    PRIMARY KEY (table_id, entry_key)
);

CREATE INDEX state_entries_expiry_idx
    ON mnesis.state_entries (table_id, expires_at, entry_key)
    WHERE expires_at IS NOT NULL;
