\c spqr-console
CREATE DISTRIBUTION ds1 COLUMN TYPES integer;
CREATE DISTRIBUTION ds2 COLUMN TYPES integer HASH;
CREATE KEY RANGE kr1 FROM 100 ROUTE TO sh1 FOR DISTRIBUTION ds1;
CREATE KEY RANGE kr2 FROM 0 ROUTE TO sh1 FOR DISTRIBUTION ds1;

BEGIN;

CREATE RELATION test (id) IN ds1;
RENAME KEY RANGE kr1 TO kr1_new;

CREATE RELATION tt (id HASH MURMUR) IN ds2;
CREATE UNIQUE INDEX ui ON tt COLUMNS (j integer HASH);
CREATE REFERENCE TABLE rf ON sh1;

ALTER DISTRIBUTION ds1 ALTER RELATION test RENAME DISTRIBUTION COLUMN id TO rid;
ALTER DISTRIBUTION ds1 ALTER RELATION test DISTRIBUTION KEY id;
ALTER DISTRIBUTION ds1 ALTER RELATION test SCHEMA public;

ALTER SHARD sh1 OPTIONS (ADD sslmode 'require');
ALTER SHARD sh1 OPTIONS (DROP sslmode 'require');

DROP SHARD sh2;
CREATE SHARD sh2 OPTIONS (HOST "spqr_shard_2:6432", HOST "spqr_shard_2_replica:6432") FORCE;

COMMIT;

SHOW DISTRIBUTIONS(distribution_id, column_types, default_shard) ORDER BY distribution_id;
SHOW RELATIONS(relation_name, distribution_id, distribution_key) ORDER BY relation_name;
SHOW KEY_RANGES(key_range_id, shard_id, distribution_id, lower_bound, locked) ORDER BY key_range_id;
SHOW unique_indexes;
SHOW reference_relations;
SHOW SHARDS;

BEGIN;

DROP UNIQUE INDEX ui;
DROP REFERENCE TABLE rf;
ALTER DISTRIBUTION ds1 DETACH RELATION test;
ALTER DISTRIBUTION ds2 DETACH RELATION tt;
DROP SHARD sh2;
CREATE SHARD sh2 OPTIONS (HOST "spqr_shard_2:6432", HOST "spqr_shard_2_replica:6432") FORCE;

ROLLBACK;

SHOW DISTRIBUTIONS(distribution_id, column_types, default_shard) ORDER BY distribution_id;
SHOW RELATIONS(relation_name, distribution_id, distribution_key) ORDER BY relation_name;
SHOW KEY_RANGES(key_range_id, shard_id, distribution_id, lower_bound, locked) ORDER BY key_range_id;
SHOW unique_indexes;
SHOW reference_relations;
SHOW SHARDS;

DROP DISTRIBUTION ALL CASCADE;
