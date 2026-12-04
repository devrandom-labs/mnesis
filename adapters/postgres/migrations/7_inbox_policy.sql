SET LOCAL search_path = pg_catalog;

CREATE TABLE mnesis.inbox_policies (
    stream BIGINT PRIMARY KEY REFERENCES mnesis.keys(number),
    revision NUMERIC(20,0) NOT NULL CHECK (revision BETWEEN 1 AND 18446744073709551615),
    value BYTEA NOT NULL CHECK (octet_length(value) <= 4096)
);
