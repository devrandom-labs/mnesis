SET LOCAL search_path = pg_catalog;

ALTER TABLE mnesis.state_entries SET (
    autovacuum_vacuum_scale_factor = 0.01,
    autovacuum_vacuum_threshold = 200,
    autovacuum_analyze_scale_factor = 0.02,
    autovacuum_analyze_threshold = 200
);
