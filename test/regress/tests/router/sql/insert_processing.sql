\c spqr-console

-- check that numeric type works
CREATE DISTRIBUTION ds1 COLUMN TYPES integer;
CREATE KEY RANGE FROM 300 ROUTE TO sh4 FOR DISTRIBUTION ds1;
CREATE KEY RANGE FROM 200 ROUTE TO sh3 FOR DISTRIBUTION ds1;
CREATE KEY RANGE FROM 100 ROUTE TO sh2 FOR DISTRIBUTION ds1;
CREATE KEY RANGE FROM 0 ROUTE TO sh1 FOR DISTRIBUTION ds1;

CREATE DISTRIBUTED RELATION xx_insert_rel (a) IN ds1;

\c regress

CREATE TABLE xx_insert_rel(a INT, b INT, c INT);

INSERT INTO xx_insert_rel (a, b, c) VALUES(1,2,3),(2,3,4), (3,4,5);
INSERT INTO xx_insert_rel (a, b, c) VALUES(1,2,3),(2,3,4), (300,4,5) /*__spqr__engine_v2: false */;
INSERT INTO xx_insert_rel (a, b, c) VALUES(100,2,3),(201,3,4), (301,4,5) ON CONFLICT DO NOTHING /*__spqr__engine_v2: false */;
INSERT INTO xx_insert_rel (a, b, c) VALUES(200,2,3),(201,3,4), (301,4,5) RETURNING * /*__spqr__engine_v2: false */;

SELECT a FROM xx_insert_rel WHERE a IN (100, 301, 304);

SELECT __spqr__ctid('xx_insert_rel');

TRUNCATE xx_insert_rel;

-- check columns order

INSERT INTO xx_insert_rel (b, a, c) VALUES(1,2,3),(2,3,4), (3,4,5);
INSERT INTO xx_insert_rel (b, c, a) VALUES(1,2,3),(2,3,4), (300,4,5) /*__spqr__engine_v2: false */;
INSERT INTO xx_insert_rel (c, b, a) VALUES(100,202,303),(207,304,204), (307,104,5) ON CONFLICT DO NOTHING /*__spqr__engine_v2: false */;
INSERT INTO xx_insert_rel (c, a, b) VALUES(200,202,303),(207,304,204), (307,104,5) RETURNING * /*__spqr__engine_v2: false */;

SELECT __spqr__ctid('xx_insert_rel');

TRUNCATE xx_insert_rel;

BEGIN;
INSERT INTO xx_insert_rel (a, b, c) VALUES(200,2,3),(201,3,4), (301,4,5) RETURNING * /*__spqr__engine_v2: true */;
ROLLBACK;

INSERT INTO xx_insert_rel (a, b, c) SELECT 1,2,3;
INSERT INTO xx_insert_rel (a, b, c) SELECT 101,201,301;
INSERT INTO xx_insert_rel (a, b, c) SELECT 201,a,301 FROM unnest(ARRAY[110]) a;
--INSERT INTO xx_insert_rel (a, b, c) SELECT 1,2,3 UNION ALL SELECT 2,3,4;

SELECT __spqr__ctid('xx_insert_rel');

explain (COSTS OFF ) SELECT * FROM xx_insert_rel WHERE a = 1 ORDER BY 1,2,3;
EXPLAIN (COSTS OFF) SELECT * FROM xx_insert_rel /* __spqr__engine_v2: true */;

INSERT INTO xx_insert_rel (a, b, c) VALUES (10 /* ) */, 20, 30), /* ( */ (110, 40, 50) RETURNING *;
SELECT a FROM xx_insert_rel WHERE a IN (10, 110) /* __spqr__execute_on: sh1 */;
SELECT a FROM xx_insert_rel WHERE a IN (10, 110) /* __spqr__execute_on: sh2 */;

DROP TABLE xx_insert_rel;


/* __spqr__execute_on: sh1 */ SELECT * FROM spqr_metadata.spqr_distributed_relations;
\c spqr-console
DROP DISTRIBUTION ALL CASCADE;