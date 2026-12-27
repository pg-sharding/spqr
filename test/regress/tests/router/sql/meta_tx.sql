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
CREATE REFERENCE TABLE rfseq AUTO INCREMENT id;
CREATE REFERENCE TABLE rfseq1 AUTO INCREMENT id;
DROP SEQUENCE rfseq1_id CASCADE;

ALTER DISTRIBUTION ds1 ALTER RELATION test RENAME DISTRIBUTION COLUMN id TO rid;
ALTER DISTRIBUTION ds1 ALTER RELATION test DISTRIBUTION KEY id;
ALTER DISTRIBUTION ds1 ALTER RELATION test SCHEMA public;

COMMIT;

\c regress
SET __spqr__execute_on=sh1;
SELECT key_range_id FROM spqr_metadata.spqr_local_key_ranges WHERE key_range_id = 'kr3';

\c spqr-console
SHOW DISTRIBUTIONS(distribution_id, column_types, default_shard) ORDER BY distribution_id;
SHOW RELATIONS(relation_name, distribution_id, distribution_key, schema_name) ORDER BY relation_name;
SHOW KEY_RANGES(key_range_id, shard_id, distribution_id, lower_bound, locked) ORDER BY key_range_id;
SHOW unique_indexes;
SHOW reference_relations;
SHOW sequences;

BEGIN;

CREATE DISTRIBUTION ds4 COLUMN TYPES integer;
DROP KEY RANGE kr3;
DROP UNIQUE INDEX ui;
DROP REFERENCE TABLE rf;
ALTER DISTRIBUTION ds1 DETACH RELATION test;
ALTER DISTRIBUTION ds2 DETACH RELATION tt;
DROP SEQUENCE rfseq_id CASCADE;

ROLLBACK;

\c regress
SET __spqr__execute_on=sh1;
SELECT key_range_id FROM spqr_metadata.spqr_local_key_ranges WHERE key_range_id = 'kr3';

\c spqr-console
SHOW DISTRIBUTIONS(distribution_id, column_types, default_shard) ORDER BY distribution_id;
SHOW RELATIONS(relation_name, distribution_id, distribution_key) ORDER BY relation_name;
SHOW KEY_RANGES(key_range_id, shard_id, distribution_id, lower_bound, locked) ORDER BY key_range_id;
SHOW unique_indexes;
SHOW reference_relations;
SHOW sequences;

DROP DISTRIBUTION ALL CASCADE;
