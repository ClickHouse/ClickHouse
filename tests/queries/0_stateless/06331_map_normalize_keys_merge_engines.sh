#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
set -euo pipefail

# Keep the candidate untouched, including when comparing the result of `FINAL`.
map_expr() {
    local layout=$1 col=$2
    if [[ $layout == basic ]]; then
        local keys="arraySort(arrayDistinct(mapKeys($col)))"
        printf '%s' "mapFromArrays($keys, arrayMap(k -> $col[k], $keys))"
    else
        printf '%s' "$col"
    fi
}

work=$(mktemp -d "$CLICKHOUSE_TMP/ordered-merge-engines.XXXXXXXX")
trap 'rm -rf "$work"' EXIT

run_standard_engine() {
    local idx=$1 engine=$2
    local pfx="t_e${idx}"
    for layout in basic key_index; do
        local normalize=0
        [[ $layout == basic ]] || normalize=1
        $CLICKHOUSE_CLIENT -n --query "
            CREATE TABLE ${pfx}_${layout} (id UInt64, ver UInt64, sign Int8, n UInt64, m Map(String, Int64))
            ENGINE=$engine ORDER BY id SETTINGS replace_long_file_name_to_hash=1, serialization_info_version='with_types', map_normalize_keys=$normalize,
            min_bytes_for_wide_part=0;
            SYSTEM STOP MERGES ${pfx}_${layout};
            INSERT INTO ${pfx}_${layout} VALUES (1,1,1,3,{'c':1,'a':2,'c':3}), (2,1,1,4,{'z':5,'b':6});
            INSERT INTO ${pfx}_${layout} VALUES (1,2,-1,7,{'c':1,'a':2,'c':3}), (3,1,1,8,{'w':9,'':10});
        "
    done
    for stage in before after; do
        for layout in basic key_index; do
            if [[ $stage == after ]]; then
                $CLICKHOUSE_CLIENT -n --query "
                    SYSTEM START MERGES ${pfx}_${layout};
                    OPTIMIZE TABLE ${pfx}_${layout} FINAL;
                "
            fi
            local m
            m=$(map_expr "$layout" m)
            $CLICKHOUSE_CLIENT --query "SELECT id,n,$m,mapKeys($m),m['c'],mapContains(m,'') FROM ${pfx}_${layout} FINAL ORDER BY id, ver, sign, n FORMAT RowBinary" > "$work/${pfx}_${layout}"
            test -s "$work/${pfx}_${layout}"
        done
        cmp "$work/${pfx}_basic" "$work/${pfx}_key_index"
    done
    $CLICKHOUSE_CLIENT -n --query "DROP TABLE ${pfx}_basic; DROP TABLE ${pfx}_key_index;"
}

run_aggregating_engine() {
    for layout in basic key_index; do
        local normalize=0
        [[ $layout == basic ]] || normalize=1
        $CLICKHOUSE_CLIENT -n --query "
            CREATE TABLE t_agg_$layout (id UInt64, sm SimpleAggregateFunction(sumMap, Map(String, Int64)), m Map(String, Int64))
            ENGINE=AggregatingMergeTree ORDER BY id SETTINGS allow_dimensions_outside_sorting_key=1,
            replace_long_file_name_to_hash=1, serialization_info_version='with_types',
            map_normalize_keys=$normalize, min_bytes_for_wide_part=0;
            SYSTEM STOP MERGES t_agg_$layout;
            INSERT INTO t_agg_$layout VALUES (1, {'b':10,'a':1}, {'z':1,'a':2,'z':3}), (2, {'k':5}, {'':4});
            INSERT INTO t_agg_$layout VALUES (1, {'b':20,'c':3}, {'x':7}), (3, {'k':9}, {'y':8});
        "
    done
    for stage in before after; do
        for layout in basic key_index; do
            if [[ $stage == after ]]; then
                $CLICKHOUSE_CLIENT -n --query "
                    SYSTEM START MERGES t_agg_$layout;
                    OPTIMIZE TABLE t_agg_$layout FINAL;
                "
            fi
            local m sm
            m=$(map_expr "$layout" m)
            sm=$(map_expr "$layout" sm)
            $CLICKHOUSE_CLIENT --query "SELECT id,$sm,sm['b'],$m,m['z'],mapContains(m,'') FROM t_agg_$layout FINAL ORDER BY id FORMAT RowBinary" > "$work/agg_$layout"
            test -s "$work/agg_$layout"
        done
        cmp "$work/agg_basic" "$work/agg_key_index"
    done
    $CLICKHOUSE_CLIENT -n --query "DROP TABLE t_agg_basic; DROP TABLE t_agg_key_index;"
}

run_graphite_engine() {
    for layout in basic key_index; do
        local normalize=0
        [[ $layout == basic ]] || normalize=1
        $CLICKHOUSE_CLIENT -n --query "
            CREATE TABLE t_graphite_$layout (Path String, Time DateTime('UTC'), Value Float64, Version UInt32, m Map(String, Int64))
            ENGINE=GraphiteMergeTree('graphite_rollup') ORDER BY (Path, Time) SETTINGS replace_long_file_name_to_hash=1, serialization_info_version='with_types',
            map_normalize_keys=$normalize, min_bytes_for_wide_part=0;
            SYSTEM STOP MERGES t_graphite_$layout;
            INSERT INTO t_graphite_$layout VALUES ('one_min.a', toDateTime('2020-01-01 00:00:00', 'UTC'), 1.5, 1, {'c':1,'a':2,'c':3});
            INSERT INTO t_graphite_$layout VALUES ('one_min.a', toDateTime('2020-01-01 00:00:10', 'UTC'), 2.5, 2, {'z':5,'':6});
        "
    done
    for stage in before after; do
        for layout in basic key_index; do
            if [[ $stage == after ]]; then
                $CLICKHOUSE_CLIENT -n --query "
                    SYSTEM START MERGES t_graphite_$layout;
                    OPTIMIZE TABLE t_graphite_$layout FINAL;
                "
            fi
            local m
            m=$(map_expr "$layout" m)
            $CLICKHOUSE_CLIENT --query "SELECT Path,Time,Value,Version,$m,m['c'],mapContains(m,'') FROM t_graphite_$layout FINAL ORDER BY Path, Time FORMAT RowBinary" > "$work/graphite_$layout"
            test -s "$work/graphite_$layout"
        done
        cmp "$work/graphite_basic" "$work/graphite_key_index"
    done
    $CLICKHOUSE_CLIENT -n --query "DROP TABLE t_graphite_basic; DROP TABLE t_graphite_key_index;"
}

pids=()
run_standard_engine 1 'ReplacingMergeTree(ver)' & pids+=($!)
run_standard_engine 2 'CollapsingMergeTree(sign)' & pids+=($!)
run_standard_engine 3 'VersionedCollapsingMergeTree(sign, ver)' & pids+=($!)
run_standard_engine 4 'SummingMergeTree((n))' & pids+=($!)
run_standard_engine 5 'CoalescingMergeTree((n))' & pids+=($!)
run_aggregating_engine & pids+=($!)
run_graphite_engine & pids+=($!)

for pid in "${pids[@]}"; do
    wait "$pid"
done
