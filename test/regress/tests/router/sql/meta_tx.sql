\c spqr-console
CREATE DISTRIBUTION ds1 COLUMN TYPES integer;
CREATE DISTRIBUTION ds2 COLUMN TYPES integer HASH;
CREATE KEY RANGE kr1 FROM 100 ROUTE TO sh1 FOR DISTRIBUTION ds1;
CREATE KEY RANGE kr2 FROM 0 ROUTE TO sh1 FOR DISTRIBUTION ds1;

BEGIN;

CREATE DISTRIBUTION ds3 COLUMN TYPES integer;

ALTER SYSTEM MIGRATION RESET meta_tx_unsupported;
CREATE KEY RANGE kr3 FROM -100 ROUTE TO sh1 FOR DISTRIBUTION ds1;
CREATE RELATION test (id) IN ds1;
RENAME KEY RANGE kr1 TO kr1_new;

CREATE RELATION tt (id HASH MURMUR) IN ds2;
CREATE UNIQUE INDEX ui ON tt COLUMNS (j integer HASH);
CREATE REFERENCE TABLE rf ON sh1;
CREATE REFERENCE TABLE rf_seq AUTO INCREMENT id;
CREATE REFERENCE TABLE rf_seq_1 AUTO INCREMENT id;
DROP SEQUENCE rf_seq_1_id CASCADE;

ALTER DISTRIBUTION ds1 ALTER RELATION test RENAME DISTRIBUTION COLUMN id TO rid;
ALTER DISTRIBUTION ds1 ALTER RELATION test DISTRIBUTION KEY id;
ALTER DISTRIBUTION ds1 ALTER RELATION test SCHEMA public;

COMMIT;

SHOW DISTRIBUTIONS(distribution_id, column_types, default_shard) ORDER BY distribution_id;
SHOW RELATIONS(relation_name, distribution_id, distribution_key, schema_name) ORDER BY relation_name;
SHOW KEY_RANGES(key_range_id, shard_id, distribution_id, lower_bound, locked) ORDER BY key_range_id;
SHOW unique_indexes;
SHOW reference_relations;

BEGIN;

CREATE DISTRIBUTION ds4 COLUMN TYPES integer;
DROP UNIQUE INDEX ui;
DROP REFERENCE TABLE rf;
ALTER DISTRIBUTION ds1 DETACH RELATION test;
ALTER DISTRIBUTION ds2 DETACH RELATION tt;
DROP SEQUENCE rf_seq_id CASCADE;

ROLLBACK;

SHOW DISTRIBUTIONS(distribution_id, column_types, default_shard) ORDER BY distribution_id;
SHOW RELATIONS(relation_name, distribution_id, distribution_key) ORDER BY relation_name;
SHOW KEY_RANGES(key_range_id, shard_id, distribution_id, lower_bound, locked) ORDER BY key_range_id;
SHOW unique_indexes;
SHOW reference_relations;

SHOW DISTRIBUTIONS(distribution_id, column_types, default_shard) ORDER BY distribution_id;

DROP DISTRIBUTION ALL CASCADE;
