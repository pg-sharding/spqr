#!/bin/bash

set -x

export PGDATABASE=regress
export PGUSER=regress
export PGSSLMODE=allow

source ./isolation_utils.sh

while ! pg_isready -p 6432 -U regress -d regress -h regress_router
do
    echo "router still not responding"
    sleep 1
done

psql "host=regress_router port=6432 dbname=spqr-console user=regress" -c 'REGISTER ROUTER r1 ADDRESS "[regress_router]:7000"'
psql "host=regress_router port=6432 dbname=spqr-console user=regress" -c 'REGISTER ROUTER r2 ADDRESS "[regress_router_2]:7000"'

run_status=0
run_tests "router" "regress_router" "6432" || run_status=1
run_tests "console" "regress_router" "7432" || run_status=1

if test "$run_status" -ne 0 || test -s /regress/tests/combined.diffs; then
    exit 1
fi
exit 0
