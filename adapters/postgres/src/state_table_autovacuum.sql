-- CASE confines each cast to its own option: predicate order is not guaranteed.
-- Accept every spelling PostgreSQL stores: boolean words, and integers written
-- as decimal, C octal, hexadecimal or a rounded floating-point value.
WITH options AS (
    SELECT opt.option_name AS name, opt.option_value AS value
    FROM pg_catalog.pg_class c,
         LATERAL pg_catalog.pg_options_to_table(c.reloptions) AS opt
    WHERE c.oid OPERATOR(pg_catalog.=) pg_catalog.to_regclass('mnesis.state_entries')
),
parsed AS (
    SELECT name,
        CASE WHEN name OPERATOR(pg_catalog.=) 'autovacuum_enabled'
             THEN value::pg_catalog.bool ELSE true END AS enabled,
        CASE WHEN name OPERATOR(pg_catalog.=) 'autovacuum_vacuum_scale_factor'
               OR name OPERATOR(pg_catalog.=) 'autovacuum_analyze_scale_factor'
             THEN value::pg_catalog.float8 END AS scale_factor,
        CASE WHEN name OPERATOR(pg_catalog.=) 'autovacuum_vacuum_threshold'
               OR name OPERATOR(pg_catalog.=) 'autovacuum_analyze_threshold'
             THEN CASE
                 -- The first zero is the octal prefix; int4 input spells it `0o`.
                 WHEN value OPERATOR(pg_catalog.~) '^[[:space:]]*[+-]?0[0-7]+[[:space:]]*$'
                 THEN pg_catalog.regexp_replace(value, '0', '0o')::pg_catalog.int4
                 WHEN value OPERATOR(pg_catalog.~) '^[[:space:]]*[+-]?0[xX][0-9a-fA-F]+[[:space:]]*$'
                 THEN value::pg_catalog.int4
                 ELSE value::pg_catalog.float8::pg_catalog.int4
             END END AS threshold
    FROM options
)
SELECT
    NOT EXISTS (SELECT FROM parsed WHERE NOT enabled)
    AND EXISTS (
        SELECT FROM parsed
        WHERE name OPERATOR(pg_catalog.=) 'autovacuum_vacuum_scale_factor'
        AND scale_factor OPERATOR(pg_catalog.>=) 0.0::pg_catalog.float8
        AND scale_factor OPERATOR(pg_catalog.<=) 0.01::pg_catalog.float8
    )
    AND EXISTS (
        SELECT FROM parsed
        WHERE name OPERATOR(pg_catalog.=) 'autovacuum_vacuum_threshold'
        AND threshold OPERATOR(pg_catalog.>=) 0
        AND threshold OPERATOR(pg_catalog.<=) 200
    )
    AND EXISTS (
        SELECT FROM parsed
        WHERE name OPERATOR(pg_catalog.=) 'autovacuum_analyze_scale_factor'
        AND scale_factor OPERATOR(pg_catalog.>=) 0.0::pg_catalog.float8
        AND scale_factor OPERATOR(pg_catalog.<=) 0.02::pg_catalog.float8
    )
    AND EXISTS (
        SELECT FROM parsed
        WHERE name OPERATOR(pg_catalog.=) 'autovacuum_analyze_threshold'
        AND threshold OPERATOR(pg_catalog.>=) 0
        AND threshold OPERATOR(pg_catalog.<=) 200
    )
