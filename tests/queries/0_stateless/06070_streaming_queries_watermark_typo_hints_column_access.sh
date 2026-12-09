#!/usr/bin/env bash
# Tags: no-parallel-replicas
# Typo hints for a STREAM WATERMARK expression must not name columns the user cannot select.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --multiquery --query "
    DROP USER IF EXISTS ${user};
    CREATE TABLE t (id UInt32, ts DateTime64(3), lag UInt8, tup Tuple(a String, b UInt8), tup2 Tuple(c String, d UInt8), id_alias UInt32 ALIAS id + 1, id_aliaz UInt32)
        ENGINE = MergeTree ORDER BY id SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    INSERT INTO t (id, ts, lag, tup, tup2, id_aliaz) VALUES (1, '2020-01-01 00:00:10', 5, ('A', 1), ('C', 2), 9);
    CREATE USER ${user};
    GRANT SELECT(id, ts, id_alias, \`tup2.c\`) ON ${CLICKHOUSE_DATABASE}.t TO ${user};
"

# The error code and the names suggested by the hint, or the result. An empty user is the test's own.
probe()
{
    local output
    output=$(${CLICKHOUSE_CLIENT} ${1:+--user="$1"} --query "SELECT id FROM t STREAM BOUNDED WATERMARK FOR ts AS $2 SETTINGS enable_streaming_queries = 1, max_execution_time = 20" 2>&1)
    if grep -q -m1 'Code: ' <<< "${output}"; then
        echo "$(grep -o -m1 -E 'UNKNOWN_IDENTIFIER|ACCESS_DENIED' <<< "${output}")" \
            "hint=$(grep -o -m1 "Maybe you meant: \[[^]]*\]" <<< "${output}" | cut -d' ' -f4-)"
    else
        echo "${output}"
    fi
}

echo "-- a column or a subcolumn the user cannot select is not suggested"
probe "${user}" "ts - toIntervalSecond(lagg)"
probe "${user}" "ts - toIntervalSecond(tup.b_)"
probe "${user}" "ts - toIntervalSecond(dummy.lagg)"
probe "${user}" "ts - toIntervalSecond(tup2.d_)"
echo "-- an ALIAS column cannot be used, and the column it is mistaken for is not suggested"
probe "${user}" "ts - toIntervalSecond(id_alias)"
echo "-- a column the user can select is suggested"
probe "${user}" "ts - toIntervalSecond(idd)"
probe "" "ts - toIntervalSecond(lagg)"
echo "-- the columns the user can select are usable"
probe "${user}" "ts + toIntervalSecond(length(tup2.c))"
probe "${user}" "ts - INTERVAL 1 SECOND"

${CLICKHOUSE_CLIENT} --query "DROP USER ${user}"
