WITH relation AS (SELECT pg_catalog.to_regclass('mnesis.state_entries') AS id),
revisions AS (SELECT pg_catalog.to_regclass('mnesis.state_revision_seq') AS id),
fields(position, name, kind, required) AS (
    VALUES (1, 'table_id', 'bigint', true), (2, 'entry_key', 'bytea', true),
           (3, 'revision', 'bigint', true), (4, 'expires_at', 'numeric(20,0)', false),
           (5, 'value', 'bytea', true)
)
SELECT
    EXISTS (SELECT FROM pg_catalog.pg_class c
            JOIN pg_catalog.pg_sequence s ON s.seqrelid = c.oid, revisions
            WHERE c.oid = id AND c.relkind = 'S' AND c.relpersistence = 'p'
            AND s.seqtypid = 'pg_catalog.int8'::pg_catalog.regtype
            AND s.seqstart = 1 AND s.seqincrement = 1
            AND s.seqmin = 1 AND s.seqmax = 9223372036854775807
            AND s.seqcache = 1 AND NOT s.seqcycle)
    AND EXISTS (SELECT FROM pg_catalog.pg_class, relation
                WHERE oid = id AND relkind = 'r' AND relpersistence = 'p'
                AND NOT relrowsecurity AND NOT relforcerowsecurity)
    AND (SELECT count(*) FROM pg_catalog.pg_attribute, relation
         WHERE attrelid = id AND attnum > 0 AND NOT attisdropped) = 5
    AND (SELECT count(*) FROM fields, pg_catalog.pg_attribute a, relation
         WHERE a.attrelid = id AND a.attnum = fields.position AND a.attname = fields.name
         AND pg_catalog.format_type(a.atttypid,a.atttypmod) = fields.kind
         AND a.attnotnull = fields.required AND NOT a.attisdropped AND NOT a.atthasdef
         AND a.attgenerated = '' AND a.attidentity = '') = 5
    AND (SELECT count(*) FROM pg_catalog.pg_constraint, relation
         WHERE conrelid = id AND contype <> 'n') = 5
    AND EXISTS (SELECT FROM pg_catalog.pg_constraint c
                JOIN pg_catalog.pg_index i ON i.indexrelid = c.conindid, relation
                WHERE c.conrelid = id AND c.contype = 'p' AND c.conkey = ARRAY[1, 2]::smallint[]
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
           ('state_entries_entry_key_check', 'CHECK (((octet_length(entry_key) >= 1) AND (octet_length(entry_key) <= 1024)))'),
           ('state_entries_revision_check', 'CHECK ((revision > 0))'),
           ('state_entries_expires_at_check', 'CHECK (((expires_at >= (0)::numeric) AND (expires_at <= ''18446744073709551615''::numeric)))')
         ) AS checks(name, definition)
         WHERE c.conrelid = id AND c.conname = checks.name AND c.contype = 'c'
         AND c.convalidated AND pg_catalog.pg_get_constraintdef(c.oid) = checks.definition) = 3
    AND EXISTS (SELECT FROM pg_catalog.pg_index i
                JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid
                JOIN pg_catalog.pg_am a ON a.oid = c.relam, relation
                WHERE i.indrelid = id AND c.relname = 'state_entries_expiry_idx'
                AND a.amname = 'btree' AND i.indkey::text = '1 4 2' AND i.indoption::text = '0 0 0'
                AND i.indisvalid AND i.indisready AND i.indexprs IS NULL
                AND pg_catalog.pg_get_expr(i.indpred, i.indrelid) = '(expires_at IS NOT NULL)')
    AND NOT EXISTS (SELECT FROM pg_catalog.pg_inherits, relation WHERE inhparent = id OR inhrelid = id)
    AND NOT EXISTS (SELECT FROM pg_catalog.pg_trigger, relation WHERE tgrelid = id AND NOT tgisinternal)
    AND NOT EXISTS (SELECT FROM pg_catalog.pg_rewrite, relation WHERE ev_class = id)
    AND NOT EXISTS (SELECT FROM pg_catalog.pg_policy, relation WHERE polrelid = id)
