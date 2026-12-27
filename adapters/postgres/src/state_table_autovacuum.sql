WITH relation AS (SELECT pg_catalog.to_regclass('mnesis.state_entries') AS id),
options AS (
    SELECT opt.option_name, opt.option_value
    FROM pg_catalog.pg_class c, relation,
         LATERAL pg_catalog.pg_options_to_table(c.reloptions) AS opt
    WHERE c.oid = relation.id AND c.reloptions IS NOT NULL
)
SELECT
    EXISTS (SELECT FROM options)
    AND NOT EXISTS (
        SELECT FROM options
        WHERE option_name = 'autovacuum_enabled'
        AND pg_catalog.lower(option_value) NOT IN ('true', 'on', '1', 'yes')
    )
    AND EXISTS (
        SELECT FROM options
        WHERE option_name = 'autovacuum_vacuum_scale_factor'
        AND option_value::pg_catalog.float8 >= 0.0
        AND option_value::pg_catalog.float8 <= 0.01
    )
    AND EXISTS (
        SELECT FROM options
        WHERE option_name = 'autovacuum_vacuum_threshold'
        AND option_value::pg_catalog.int8 >= 0
        AND option_value::pg_catalog.int8 <= 200
    )
    AND EXISTS (
        SELECT FROM options
        WHERE option_name = 'autovacuum_analyze_scale_factor'
        AND option_value::pg_catalog.float8 >= 0.0
        AND option_value::pg_catalog.float8 <= 0.02
    )
    AND EXISTS (
        SELECT FROM options
        WHERE option_name = 'autovacuum_analyze_threshold'
        AND option_value::pg_catalog.int8 >= 0
        AND option_value::pg_catalog.int8 <= 200
    )
