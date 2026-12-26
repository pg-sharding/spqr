\c spqr-console

CREATE DISTRIBUTION ds1 (varchar HASH);

CREATE KEY RANGE FROM 3221225472 ROUTE TO sh4 FOR DISTRIBUTION ds1;
CREATE KEY RANGE FROM 2147483648 ROUTE TO sh3 FOR DISTRIBUTION ds1;

CREATE KEY RANGE FROM 1073741824 ROUTE TO sh2 FOR DISTRIBUTION ds1;
CREATE KEY RANGE FROM 0 ROUTE TO sh1 FOR DISTRIBUTION ds1;

CREATE DISTRIBUTED RELATION r_pp (i HASH MURMUR) FOR DISTRIBUTION ds1;
CREATE DISTRIBUTED RELATION r_p (i HASH MURMUR) FOR DISTRIBUTION ds1;
CREATE DISTRIBUTED RELATION r_ppp (i HASH MURMUR) FOR DISTRIBUTION ds1;

\c regress

SET search_path TO 'public';
CREATE TABLE r_pp(i TEXT, id INT);

insert into r_pp(i) values('a'),('b'),('c'),('d'),('e'),('f'),('h'),('g'),('k'),('l'),('m'),('o'),('p');

SET __spqr__allow_postprocessing TO false;

SELECT i FROM r_pp ORDER BY i;
SELECT * FROM r_pp limit 2;

SET __spqr__allow_postprocessing TO true;

SELECT 1 AS tie FROM r_pp ORDER BY 1 FETCH FIRST 1 ROW WITH TIES;
SELECT i FROM r_pp ORDER BY i;
SELECT * FROM r_pp limit 2;

SELECT count(1) FROM r_pp;
SELECT count(*) FROM r_pp;
SELECT count(i) FROM r_pp;
SELECT count(i), count(1), count(*) FROM r_pp;

SELECT SUM(length(i)) FROM r_pp;
-- check null semantics
SELECT SUM(id) FROM r_pp;

SELECT SUM(DISTINCT length(i)) FROM r_pp;
-- XXX: support later?
SELECT count(DISTINCT id) AS n FROM r_pp;

INSERT INTO r_pp(i) VALUES('a'),('a');
SELECT count(*), i FROM r_pp GROUP BY i;
-- test group by with distribution column fast path
SELECT i, COUNT(*) FROM r_pp GROUP BY i HAVING COUNT(*) > 1;
INSERT INTO r_pp(i, id) VALUES('a', 1), ('a', 2), ('a', 2);
SELECT count(*), i, id FROM r_pp WHERE id > 0 GROUP BY i, id;
SELECT count(*), id, i FROM r_pp WHERE id > 0 GROUP BY id, i;
SELECT DISTINCT count(*) FROM r_pp GROUP BY i;
SELECT count(*), id FROM r_pp GROUP BY id;

CREATE TABLE r_p(i TEXT, id INT);

insert into r_p(i) values('a'),('b'),('c'),('d'),('e'),('h'),('g'),('k'),('l'),('m'),('o'),('p');
insert into r_p(i, id) values('f', 1);

SET __spqr__allow_postprocessing TO false;
SELECT EXISTS(SELECT 1 FROM r_p WHERE id = 1);

SET __spqr__allow_postprocessing TO true;
SELECT EXISTS(SELECT 1 FROM r_p WHERE id = 1);
SELECT NOT EXISTS(SELECT 1 FROM r_p WHERE id = 1);
SELECT NOT EXISTS(SELECT 1 FROM r_p WHERE id = 2);

TRUNCATE r_p;

SELECT max(id) FROM r_p;
INSERT INTO r_p(i, id) VALUES ('a', -1), ('b', -4);
SELECT max(id) FROM r_p;
INSERT INTO r_p(i, id) VALUES ('c', 2), ('b', 14);
SELECT max(id) FROM r_p;
DELETE FROM r_p WHERE i = 'b';
SELECT max(id) FROM r_p;

TRUNCATE r_p;

SELECT min(id) FROM r_p;
INSERT INTO r_p(i, id) VALUES ('a', 10), ('b', 2);
SELECT min(id) FROM r_p;
INSERT INTO r_p(i, id) VALUES ('c', 1), ('b', 0);
SELECT min(id) FROM r_p;
DELETE FROM r_p WHERE i = 'b';
SELECT min(id) FROM r_p;

CREATE TABLE r_ppp(i TEXT, t TIMESTAMP WITHOUT TIME ZONE);

SELECT min(t) FROM r_ppp;
INSERT INTO r_ppp(i, t) VALUES ('a', TO_TIMESTAMP('2026-12-24 14:30:00', 'YYYY-MM-DD HH24:MI:SS')::timestamp), ('b', TO_TIMESTAMP('2026-12-20 14:30:00', 'YYYY-MM-DD HH24:MI:SS')::timestamp);
SELECT min(t) FROM r_ppp;
INSERT INTO r_ppp(i, t) VALUES ('c', TO_TIMESTAMP('0001-12-21 14:30:00', 'YYYY-MM-DD HH24:MI:SS')::timestamp);
SELECT min(t) FROM r_ppp;

TRUNCATE r_ppp;

SELECT max(t) FROM r_ppp;
INSERT INTO r_ppp(i, t) VALUES ('z', TO_TIMESTAMP('0001-12-24 14:30:00', 'YYYY-MM-DD HH24:MI:SS')::timestamp);
SELECT max(t) FROM r_ppp;
INSERT INTO r_ppp(i, t) VALUES ('a', TO_TIMESTAMP('2026-12-24 14:30:00', 'YYYY-MM-DD HH24:MI:SS')::timestamp), ('b', TO_TIMESTAMP('2026-12-20 14:30:00', 'YYYY-MM-DD HH24:MI:SS')::timestamp);
SELECT max(t) FROM r_ppp;
INSERT INTO r_ppp(i, t) VALUES ('c', TO_TIMESTAMP('2026-12-21 14:30:00', 'YYYY-MM-DD HH24:MI:SS')::timestamp);
SELECT max(t) FROM r_ppp;

DROP TABLE r_ppp;

CREATE TABLE r_ppp(i TEXT, t TIMESTAMP WITH TIME ZONE);

SELECT min(t) FROM r_ppp;
INSERT INTO r_ppp(i, t) VALUES ('a', TO_TIMESTAMP('2026-12-24 14:30:00', 'YYYY-MM-DD HH24:MI:SS')), ('b', TO_TIMESTAMP('2026-12-20 14:30:00', 'YYYY-MM-DD HH24:MI:SS'));
SELECT min(t) FROM r_ppp;
INSERT INTO r_ppp(i, t) VALUES ('c', TO_TIMESTAMP('0001-12-21 14:30:00', 'YYYY-MM-DD HH24:MI:SS'));
SELECT min(t) FROM r_ppp;

TRUNCATE r_ppp;

SELECT max(t) FROM r_ppp;
INSERT INTO r_ppp(i, t) VALUES ('z', TO_TIMESTAMP('0001-12-24 14:30:00', 'YYYY-MM-DD HH24:MI:SS'));
SELECT max(t) FROM r_ppp;
INSERT INTO r_ppp(i, t) VALUES ('a', TO_TIMESTAMP('2026-12-24 14:30:00', 'YYYY-MM-DD HH24:MI:SS')), ('b', TO_TIMESTAMP('2026-12-20 14:30:00', 'YYYY-MM-DD HH24:MI:SS'));
SELECT max(t) FROM r_ppp;
INSERT INTO r_ppp(i, t) VALUES ('c', TO_TIMESTAMP('2026-12-21 14:30:00', 'YYYY-MM-DD HH24:MI:SS'));
SELECT max(t) FROM r_ppp;

DROP TABLE r_ppp;
DROP TABLE r_pp;
DROP TABLE r_p;


/* __spqr__execute_on: sh1 */ SELECT * FROM spqr_metadata.spqr_distributed_relations;
\c spqr-console
DROP DISTRIBUTION ALL CASCADE;
