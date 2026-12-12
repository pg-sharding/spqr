#!/bin/bash
set -x

ERR_OUTPUT_DIR=/tmp/regress_diffs
ISOLATION_REPORT_DIR=${ISOLATION_REPORT_DIR:-/regress/test-reports/isolation}
RUN_TESTS_SEQ=0

save_diffs() {
    mkdir -p $ERR_OUTPUT_DIR

    diff_files=$(find "$1" -name regression.diffs)
    for diff_file in ${diff_files}; do
        mv $diff_file $ERR_OUTPUT_DIR/$(basename $diff_file)

        cat $ERR_OUTPUT_DIR/$(basename $diff_file) >> /regress/tests/combined.diffs

        cat $ERR_OUTPUT_DIR/$(basename $diff_file)
    done
}

run_tests () {
    DIR=$1  # router | console
    HOST=$2 # regress_router
    PORT=$3 # 6432 | 7432
    RUN_TESTS_SEQ=$((RUN_TESTS_SEQ + 1))
    local status=0

    mkdir -p /regress/tests/$DIR

    /postgres/src/test/isolation/pg_isolation_regress \
        --inputdir /regress \
        --outputdir /regress/tests/$DIR \
        --user regress \
        --dbname regress \
        --host $HOST \
        --port $PORT \
        --create-role regress \
        --use-existing \
        --debug \
        --schedule /regress/schedule/$DIR || status=$?

    ./pg_regress_to_junit \
        --suite "$DIR-$HOST-$PORT" \
        --regression-out "/regress/tests/$DIR/regression.out" \
        --diffs "/regress/tests/$DIR/regression.diffs" \
        --output "$ISOLATION_REPORT_DIR/$(printf "%02d" "$RUN_TESTS_SEQ")-$DIR-$HOST-$PORT.xml"

    save_diffs /regress/tests/$DIR

    return "$status"
}
