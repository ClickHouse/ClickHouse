#!/usr/bin/env bash
# Tags: no-parallel-replicas
# Typo hints for a STREAM WATERMARK expression must not name columns the user cannot select.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --multiquery --query "
    DROP USER IF EXISTS ${user};
    CREATE TABLE t (id UInt32, ts DateTime64(3), lag UInt8, lag_shown UInt8, tup Tuple(a String, b UInt8), tup2 Tuple(c String, d UInt8), id_alias UInt32 ALIAS id + 1, id_aliaz UInt32)
        ENGINE = MergeTree ORDER BY id SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    INSERT INTO t (id, ts, lag, lag_shown, tup, tup2, id_aliaz) VALUES (1, '2020-01-01 00:00:10', 5, 7, ('A', 1), ('C', 2), 9);
    CREATE USER ${user};
    GRANT SELECT(id, ts, id_alias, \`tup2.c\`) ON ${CLICKHOUSE_DATABASE}.t TO ${user};
    GRANT SHOW COLUMNS(lag_shown) ON ${CLICKHOUSE_DATABASE}.t TO ${user};
    GRANT CREATE ARBITRARY TEMPORARY TABLE ON *.* TO ${user};
    GRANT TABLE ENGINE ON MergeTree TO ${user};
"

# The error code and the names suggested by the hint, or the result.
summarize()
{
    if grep -q -m1 'Code: ' <<< "$1"; then
        echo "$(grep -o -m1 -E 'UNKNOWN_IDENTIFIER|ACCESS_DENIED' <<< "$1")" \
            "hint=$(grep -o -m1 "Maybe you meant: \[[^]]*\]" <<< "$1" | cut -d' ' -f4-)"
    else
        echo "$1"
    fi
}

# An empty user is the test's own.
probe()
{
    summarize "$(${CLICKHOUSE_CLIENT} ${1:+--user="$1"} --query "SELECT id FROM t STREAM BOUNDED WATERMARK FOR ts AS $2 SETTINGS enable_streaming_queries = 1, max_execution_time = 20" 2>&1)"
}

echo "-- a column or a subcolumn the user cannot select is not suggested"
probe "${user}" "ts - toIntervalSecond(lagg)"
probe "${user}" "ts - toIntervalSecond(tup.b_)"
probe "${user}" "ts - toIntervalSecond(dummy.lagg)"
probe "${user}" "ts - toIntervalSecond(tup2.d_)"
echo "-- a column the user can only see through SHOW COLUMNS is not suggested, and cannot be used"
probe "${user}" "ts - toIntervalSecond(lag_showm)"
probe "${user}" "ts - toIntervalSecond(lag_shown)"
echo "-- every column of a temporary table of the session is suggested"
summarize "$(${CLICKHOUSE_CLIENT} --user="${user}" --multiquery --query "
    CREATE TEMPORARY TABLE tmp (id UInt32, ts DateTime64(3), lag UInt8) ENGINE = MergeTree ORDER BY id
        SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    SELECT id FROM tmp STREAM BOUNDED WATERMARK FOR ts AS ts - toIntervalSecond(lagg)
        SETTINGS enable_streaming_queries = 1, max_execution_time = 20;
" 2>&1)"
echo "-- an ALIAS column cannot be used, and the column it is mistaken for is not suggested"
probe "${user}" "ts - toIntervalSecond(id_alias)"
echo "-- a column the user can select is suggested"
probe "${user}" "ts - toIntervalSecond(idd)"
probe "" "ts - toIntervalSecond(lagg)"
echo "-- the columns the user can select are usable"
probe "${user}" "ts + toIntervalSecond(length(tup2.c))"
probe "${user}" "ts - INTERVAL 1 SECOND"

${CLICKHOUSE_CLIENT} --query "DROP USER ${user}"
