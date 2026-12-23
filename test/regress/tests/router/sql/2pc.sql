
SELECT __spqr__console_execute('CREATE REFERENCE RELATION ref_2pc');

CREATE TABLE ref_2pc(i INT);

SET __spqr__engine_v2 TO true;
SET __spqr__commit_strategy TO 2pc;

SELECT __spqr__set_next_2pc_gid('zzz1');

BEGIN;
SET LOCAL __spqr__parallel_2pc TO on;
INSERT INTO ref_2pc (i) VALUES (1);
COMMIT;

SELECT __spqr__console_execute('show two_phase_tx (gid, status)');

SELECT __spqr__set_next_2pc_gid('zzz2');

-- no need 2pc for rollback;
BEGIN;
INSERT INTO ref_2pc (i) VALUES (1);
ROLLBACK;

SELECT __spqr__console_execute('show two_phase_tx (gid, status)');

SELECT __spqr__set_next_2pc_gid('zzz2');
DROP TABLE ref_2pc;

SELECT __spqr__console_execute('show two_phase_tx (gid, status)');

SELECT __spqr__set_next_2pc_gid('zzz3');

BEGIN;
CREATE TEMP TABLE xzz() /* __spqr__scatter_query: true */;
-- will fail, we have temporal objects in session.
COMMIT;
ROLLBACK;

SELECT __spqr__console_execute('show two_phase_tx (gid, status)');

SELECT __spqr__set_next_2pc_gid('zzz4');
BEGIN;
SET LOCAL __spqr__parallel_2pc TO on;
SELECT 1 /* __spqr__scatter_query: true */;
CREATE TEMP TABLE xzz() /* __spqr__execute_on: sh1 */;
COMMIT;
ROLLBACK;
SELECT gid FROM pg_prepared_xacts WHERE gid = 'zzz4' /* __spqr__scatter_query: true */;

/* __spqr__execute_on: sh1 */ SELECT * FROM spqr_metadata.spqr_distributed_relations;

SELECT __spqr__console_execute('DROP DISTRIBUTION ALL CASCADE');

SELECT __spqr__clear_2pc_data(true);
