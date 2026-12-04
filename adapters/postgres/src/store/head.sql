SELECT number,
       (SELECT pg_catalog.max(version)::pg_catalog.text FROM mnesis.events
        WHERE stream_id OPERATOR(pg_catalog.=) number)
FROM mnesis.keys
WHERE value OPERATOR(pg_catalog.=) $1
