\c spqr-console

create distribution ds1 column types integer;
alter distribution ds1 attach relation test distribution key id;
create key range from 1000 route to sh4 for distribution ds1;
create key range from 100 route to sh3 for distribution ds1;
create key range from 10 route to sh2 for distribution ds1;
create key range from 0 route to sh1 for distribution ds1;

\c regress

create table test(id int) /* target-session-attrs: read-write */;
select * from test /* target-session-attrs: read-only */;

\c spqr-console

SHOW backend_connections GROUP BY user;

SHOW backend_connections GROUP BY is_alive;

SHOW backend_connections GROUP BY hostname;

SHOW backend_connections GROUP BY unknown;

SHOW backend_connections GROUP BY user, hostname;

SHOW backend_connections GROUP BY user, unknown;

INVALIDATE BACKENDS WHERE hostname = 'spqr_shard_1:6432';

SHOW backend_connections GROUP BY hostname;

\c regress

drop table test;


/* __spqr__execute_on: sh1 */ SELECT * FROM spqr_metadata.spqr_distributed_relations;
\c spqr-console

DROP DISTRIBUTION ALL CASCADE;