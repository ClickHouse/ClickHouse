#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

work_dir=$(mktemp -d "${CLICKHOUSE_TMP}/udt-memory.XXXXXX")
trap 'rm -rf -- "${work_dir:?}"' EXIT
catalog="$work_dir/catalog"

# Each file crosses the first 1 MiB read. Keep the end of each literal
# distinct to check that the parsed expression outlives the source buffer.
for i in {0..7}; do
    printf -v ddl "CREATE TYPE MemoryBound%02d AS String CHECK VALUE != '" "$i"
    printf "%s%0*d%02d';\n" "$ddl" "$((1048593 - ${#ddl} - 4))" 0 "$i"
done > "$work_dir/create.sql"
${CLICKHOUSE_LOCAL} --path "$catalog" --max_query_size=2097152 --queries-file "$work_dir/create.sql"

# The 8 MiB of SQL must fit without storing a doubled write buffer per file.
${CLICKHOUSE_LOCAL} --path "$catalog" --max_threads=1 --max_untracked_memory=0 --multiquery <<'SQL'
    SELECT count(), sum(length(name)) FROM system.user_defined_types
        SETTINGS max_memory_usage = '20Mi';

    SELECT count(), sum(length(create_query)), countIf(endsWith(create_query, concat(right(name, 2), char(39))))
        FROM system.user_defined_types
        SETTINGS max_memory_usage = '32Mi';

    SELECT count(), sum(length(create_query)), countIf(endsWith(create_query, concat(right(name, 2), char(39))))
        FROM system.user_defined_types
        WHERE name IN (SELECT if(number < 8, concat('MemoryBound', leftPad(toString(number), 2, '0')), toString(number))
                       FROM numbers(20000))
        SETTINGS max_memory_usage = '32Mi', use_index_for_in_with_subqueries = 1, use_index_for_in_with_subqueries_max_values = 0;
SQL
