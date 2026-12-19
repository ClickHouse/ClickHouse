#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

work_dir=$(mktemp -d "${CLICKHOUSE_TMP}/udt-snapshot.XXXXXX")
trap 'rm -rf -- "${work_dir:?}"' EXIT

# Exercise both sides of the 8 MiB boundary. With 256 KiB files the formatted
# statements fit below it, but the padding of the result column pushes it over.
for size in 262161 262144; do
    catalog="$work_dir/$size"
    for i in {0..31}; do
        printf -v ddl "CREATE TYPE Wide%02d AS String CHECK VALUE != '" "$i"
        printf "%s%0*d%02d';\n" "$ddl" "$((size - ${#ddl} - 4))" 0 "$i"
    done > "$work_dir/create.sql"
    ${CLICKHOUSE_LOCAL} --path "$catalog" --max_query_size=1048576 --queries-file "$work_dir/create.sql"

    ${CLICKHOUSE_LOCAL} --path "$catalog" --max_threads=1 --max_untracked_memory=0 --multiquery <<'SQL'
        SELECT count(), uniqExact(name) FROM system.user_defined_types
            SETTINGS max_memory_usage = '6Mi';

        SELECT count(), uniqExact(name) FROM system.user_defined_types
            WHERE name IN (SELECT if(number < 32, concat('Wide', leftPad(toString(number), 2, '0')), toString(number))
                           FROM numbers(20000))
            SETTINGS max_memory_usage = '6Mi', use_index_for_in_with_subqueries = 1, use_index_for_in_with_subqueries_max_values = 0;

        SELECT count(), sum(length(create_query)), countIf(endsWith(create_query, concat(right(name, 2), char(39))))
            FROM system.user_defined_types
            SETTINGS max_memory_usage = '20Mi';
SQL
done
