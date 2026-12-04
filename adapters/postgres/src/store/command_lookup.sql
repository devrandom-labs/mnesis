SELECT c.fingerprint OPERATOR(pg_catalog.=) $3 AS matches,
       c.schema_version, c.version::pg_catalog.text, c.txid::pg_catalog.text, c.global_seq, c.history,
       sizes.bytes,
       CASE WHEN c.fingerprint OPERATOR(pg_catalog.=) $3 AND sizes.bytes OPERATOR(pg_catalog.<=) $4 THEN c.payload END AS payload
FROM mnesis.commands c
CROSS JOIN LATERAL (
    SELECT pg_catalog.octet_length($1::pg_catalog.bytea)::pg_catalog.int8 OPERATOR(pg_catalog.+) pg_catalog.octet_length(c.payload)::pg_catalog.int8 OPERATOR(pg_catalog.+) 96 AS bytes
) sizes
WHERE c.stream OPERATOR(pg_catalog.=) (SELECT k.number FROM mnesis.keys k WHERE k.value OPERATOR(pg_catalog.=) $1)
  AND c.id OPERATOR(pg_catalog.=) $2
