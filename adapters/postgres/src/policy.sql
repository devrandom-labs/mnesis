WITH relation AS (SELECT pg_catalog.to_regclass('mnesis.inbox_policies') AS id),
fields(position, name, kind) AS (
    VALUES (1, 'stream', 'bigint'), (2, 'revision', 'numeric(20,0)'), (3, 'value', 'bytea')
)
SELECT
    EXISTS (SELECT FROM pg_catalog.pg_class, relation
            WHERE oid = id AND relkind = 'r' AND relpersistence = 'p'
            AND NOT relrowsecurity AND NOT relforcerowsecurity)
    AND (SELECT count(*) FROM pg_catalog.pg_attribute, relation
         WHERE attrelid = id AND attnum > 0 AND NOT attisdropped) = 3
    AND (SELECT count(*) FROM fields, pg_catalog.pg_attribute a, relation
         WHERE a.attrelid = id AND a.attnum = fields.position AND a.attname = fields.name
         AND pg_catalog.format_type(a.atttypid,a.atttypmod) = fields.kind
         AND a.attnotnull AND NOT a.attisdropped AND NOT a.atthasdef
         AND a.attgenerated = '' AND a.attidentity = '') = 3
    AND (SELECT count(*) FROM pg_catalog.pg_constraint, relation
         WHERE conrelid = id AND contype <> 'n') = 4
    AND EXISTS (SELECT FROM pg_catalog.pg_constraint c
                JOIN pg_catalog.pg_index i ON i.indexrelid = c.conindid, relation
                WHERE c.conrelid = id AND c.contype = 'p' AND c.conkey = ARRAY[1]::smallint[]
                AND c.convalidated AND NOT c.condeferrable AND i.indisvalid AND i.indisready
                AND NOT EXISTS (SELECT FROM pg_catalog.pg_index extra
                                WHERE extra.indrelid = id AND extra.indisunique
                                AND extra.indexrelid <> c.conindid))
    AND EXISTS (SELECT FROM pg_catalog.pg_constraint, relation
                WHERE conrelid = id AND contype = 'f'
                AND conkey = ARRAY[1]::smallint[] AND confkey = ARRAY[1]::smallint[]
                AND confrelid = pg_catalog.to_regclass('mnesis.keys')
                AND convalidated AND NOT condeferrable AND confupdtype = 'a' AND confdeltype = 'a')
    AND (SELECT count(*) FROM pg_catalog.pg_constraint c, relation,
         (VALUES
           ('inbox_policies_revision_check', 'CHECK (((revision >= (1)::numeric) AND (revision <= ''18446744073709551615''::numeric)))'),
           ('inbox_policies_value_check', 'CHECK ((octet_length(value) <= 4096))')
         ) AS checks(name, definition)
         WHERE c.conrelid = id AND c.conname = checks.name AND c.contype = 'c'
         AND c.convalidated AND pg_catalog.pg_get_constraintdef(c.oid) = checks.definition) = 2
    AND NOT EXISTS (SELECT FROM pg_catalog.pg_inherits, relation WHERE inhparent = id OR inhrelid = id)
    AND NOT EXISTS (SELECT FROM pg_catalog.pg_trigger, relation WHERE tgrelid = id AND NOT tgisinternal)
    AND NOT EXISTS (SELECT FROM pg_catalog.pg_rewrite, relation WHERE ev_class = id)
    AND NOT EXISTS (SELECT FROM pg_catalog.pg_policy, relation WHERE polrelid = id)
