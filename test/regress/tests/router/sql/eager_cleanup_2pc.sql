SELECT __spqr__console_execute('CREATE REFERENCE RELATION eager_cleanup_2pc');
CREATE TABLE eager_cleanup_2pc(i INT);
SET __spqr__engine_v2 TO true;
SET __spqr__commit_strategy TO 2pc;

/* eager cleanup 2pc: on success 2PC, metadata should be cleaned up */
SET __spqr__eager_cleanup_2pc TO true;
SELECT __spqr__set_next_2pc_gid('eager_cleanup_success');

BEGIN;
SELECT 1+1 /* __spqr__scatter_query: true */ ;
COMMIT;

SELECT __spqr__console_execute('show two_phase_tx (gid, status)');

SET __spqr__eager_cleanup_2pc TO false;
SELECT __spqr__set_next_2pc_gid('eager_cleanup_off');
SELECT __spqr__console_execute('ATTACH CONTROL POINT 2pc_after_decision_cp ERROR');
BEGIN;
INSERT INTO eager_cleanup_2pc VALUES (1);
COMMIT;
ROLLBACK;
SELECT __spqr__console_execute('DETACH CONTROL POINT 2pc_after_decision_cp');
SELECT __spqr__console_execute('show two_phase_tx (gid, status)');
SELECT __spqr__run_2pc_recover();
/* __spqr__execute_on: sh1 */ SELECT * FROM eager_cleanup_2pc;
SELECT __spqr__clear_2pc_data(true);

SET __spqr__eager_cleanup_2pc TO true;
SELECT __spqr__set_next_2pc_gid('eager_cleanup_on');
SELECT __spqr__console_execute('ATTACH CONTROL POINT 2pc_after_decision_cp ERROR');
BEGIN;
INSERT INTO eager_cleanup_2pc VALUES (2);
COMMIT;
ROLLBACK;
SELECT __spqr__console_execute('DETACH CONTROL POINT 2pc_after_decision_cp');
SELECT __spqr__console_execute('show two_phase_tx (gid, status)');
SELECT __spqr__run_2pc_recover();
/* __spqr__execute_on: sh1 */ SELECT * FROM eager_cleanup_2pc ORDER BY i;

SELECT __spqr__clear_2pc_data(true);

SELECT __spqr__set_next_2pc_gid('eager_cleanup_drop');
DROP TABLE eager_cleanup_2pc;
SELECT __spqr__console_execute('DROP DISTRIBUTION ALL CASCADE');
