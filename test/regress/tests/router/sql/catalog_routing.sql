\c spqr-console
CREATE REFERENCE TABLE ref_t1 ON SHARDS sh1;
CREATE REFERENCE TABLE ref_t2 ON SHARDS sh2;

\c regress
CREATE TABLE ref_t1 (id INT) /* __spqr__execute_on: sh1 */;
CREATE TABLE ref_t2 (id INT) /* __spqr__execute_on: sh2 */;

SELECT pg_typeof(array_agg(r))::oid AS array_oid FROM ref_t1 r \gset
SELECT e.typname, e.typdelim FROM pg_catalog.pg_type t, pg_catalog.pg_type e
WHERE t.oid = :array_oid AND t.typelem = e.oid;

SELECT pg_typeof(array_agg(r))::oid AS array_oid FROM ref_t2 r \gset
SELECT e.typname, e.typdelim FROM pg_catalog.pg_type t, pg_catalog.pg_type e
WHERE t.oid = :array_oid AND t.typelem = e.oid;

DROP TABLE ref_t1 /* __spqr__execute_on: sh1 */;
DROP TABLE ref_t2 /* __spqr__execute_on: sh2 */;

\c spqr-console
DROP DISTRIBUTION ALL CASCADE;
