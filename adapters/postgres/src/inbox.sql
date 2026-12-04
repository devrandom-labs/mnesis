-- Logged ordinary tables with the binary scope and receipt keys used by the adapter.
WITH tables AS (
    SELECT pg_catalog.to_regclass('mnesis.authorities') AS authority,
           pg_catalog.to_regclass('mnesis.commands') AS command,
           pg_catalog.to_regclass('mnesis.keys') AS keys,
           pg_catalog.to_regclass('mnesis.history') AS history
), fields(rel, pos, name, kind, required) AS (
    SELECT authority, 1, 'stream', 'bigint', true FROM tables UNION ALL
    SELECT authority, 2, 'epoch', 'numeric(20,0)', true FROM tables UNION ALL
    SELECT command, f.* FROM tables CROSS JOIN (VALUES
        (1, 'stream', 'bigint', true), (2, 'id', 'bytea', true), (3, 'fingerprint', 'bytea', true),
        (4, 'schema_version', 'bigint', true), (5, 'payload', 'bytea', true),
        (6, 'version', 'numeric(20,0)', false), (7, 'txid', 'xid8', false),
        (8, 'global_seq', 'bigint', false), (9, 'history', 'bytea', false)
    ) f
), foreign_keys(rel, pos, target) AS (
    SELECT authority, 1, keys FROM tables UNION ALL
    SELECT command, 1, authority FROM tables UNION ALL
    SELECT command, 9, history FROM tables
), primary_keys(rel, cols) AS (
    SELECT authority, ARRAY[1]::smallint[] FROM tables UNION ALL
    SELECT command, ARRAY[1,2]::smallint[] FROM tables
)
SELECT
    (SELECT count(*) FROM pg_catalog.pg_class c, tables
     WHERE c.oid IN (authority, command) AND c.relkind='r' AND c.relpersistence='p'
         AND NOT c.relrowsecurity) = 2
    AND NOT EXISTS (SELECT FROM pg_catalog.pg_inherits, tables
                    WHERE inhparent IN (authority,command) OR inhrelid IN (authority,command))
    AND NOT EXISTS (SELECT FROM fields f WHERE NOT EXISTS (
        SELECT FROM pg_catalog.pg_attribute a WHERE a.attrelid=f.rel AND a.attnum=f.pos
        AND a.attname=f.name AND pg_catalog.format_type(a.atttypid,a.atttypmod)=f.kind
        AND a.attnotnull=f.required AND a.attgenerated='' AND a.attidentity='' AND NOT a.attisdropped))
    AND NOT EXISTS (SELECT FROM primary_keys p WHERE NOT EXISTS (
        SELECT FROM pg_catalog.pg_constraint c JOIN pg_catalog.pg_index i ON i.indexrelid=c.conindid
        WHERE c.conrelid=p.rel AND c.conkey=p.cols AND c.contype='p' AND c.convalidated
        AND NOT c.condeferrable AND i.indisvalid AND i.indisready))
    AND NOT EXISTS (SELECT FROM foreign_keys f WHERE NOT EXISTS (
        SELECT FROM pg_catalog.pg_constraint c WHERE c.conrelid=f.rel AND c.confrelid=f.target
        AND c.contype='f' AND c.conkey=ARRAY[f.pos]::smallint[] AND c.confkey=ARRAY[1]::smallint[]
        AND c.confupdtype='a' AND c.confdeltype='a' AND c.convalidated AND NOT c.condeferrable))
    AND (SELECT count(*) FROM pg_catalog.pg_attribute, tables
         WHERE attrelid IN (authority,command) AND attnum > 0 AND NOT attisdropped) = 11
    AND (SELECT count(*) FROM pg_catalog.pg_constraint c, tables,
         (VALUES
          ('authorities_epoch_check', 'CHECK (((epoch >= (1)::numeric) AND (epoch <= ''18446744073709551615''::numeric)))'),
          ('commands_check', 'CHECK (((txid IS NULL) = (global_seq IS NULL)))'),
          ('commands_check1', 'CHECK (((history IS NULL) = (global_seq IS NULL)))'),
          ('commands_check2', 'CHECK (((global_seq IS NULL) OR (version IS NOT NULL)))'),
          ('commands_fingerprint_check', 'CHECK ((octet_length(fingerprint) = 32))'),
          ('commands_global_seq_check', 'CHECK ((global_seq > 0))'),
          ('commands_id_check', 'CHECK ((octet_length(id) = 32))'),
          ('commands_schema_version_check', 'CHECK (((schema_version >= 1) AND (schema_version <= ''4294967295''::bigint)))'),
          ('commands_version_check', 'CHECK (((version >= (1)::numeric) AND (version <= ''18446744073709551615''::numeric)))')
         ) expected(name, definition)
         WHERE c.conrelid = CASE WHEN expected.name='authorities_epoch_check' THEN authority ELSE command END
         AND c.contype='c' AND c.convalidated AND c.conname=expected.name
         AND pg_catalog.pg_get_constraintdef(c.oid)=expected.definition) = 9
    AND NOT EXISTS (SELECT FROM pg_catalog.pg_trigger t, tables
                    WHERE t.tgrelid IN (authority,command) AND NOT t.tgisinternal)
    AND NOT EXISTS (SELECT FROM pg_catalog.pg_rewrite r, tables
                    WHERE r.ev_class IN (authority,command))
