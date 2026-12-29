-- Recommended autovacuum storage parameters. This file is not a migration: an
-- administrator reviews and runs it, or calls PostgresStore::tune_autovacuum.
-- Every statement assigns, so running it again changes nothing.

-- Single hot rows rewritten on every advance: vacuum by absolute dead-tuple
-- count, so the wait does not grow with the table. Measure before applying: the
-- README has a comparison in which this did not make the table smaller.
ALTER TABLE mnesis.checkpoints SET (
    autovacuum_vacuum_scale_factor = 0.0,
    autovacuum_vacuum_threshold = 50,
    autovacuum_analyze_scale_factor = 0.0,
    autovacuum_analyze_threshold = 50,
    fillfactor = 70
);
ALTER TABLE mnesis.authorities SET (
    autovacuum_vacuum_scale_factor = 0.0,
    autovacuum_vacuum_threshold = 500,
    fillfactor = 80
);
ALTER TABLE mnesis.inbox_policies SET (
    autovacuum_vacuum_scale_factor = 0.0,
    autovacuum_vacuum_threshold = 500,
    fillfactor = 80
);
ALTER TABLE mnesis.snapshots SET (
    autovacuum_vacuum_scale_factor = 0.02,
    autovacuum_vacuum_threshold = 200
);
-- mnesis.state_entries is not here: migration 9 owns its settings, and opening
-- a store validates them.
