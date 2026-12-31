#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# no-fasttest: the Delta Lake kernel (Rust) is not built in the fast test
# no-msan: the Delta Lake kernel (Rust) is not built with MSan

# File pruning of Delta Lake tables with the native reader of the transaction log
# (`enable_delta_lake_native_metadata_reader`), observed through `DeltaLakeScannedFiles` (the files which
# are left after skipping by the statistics and by the partition values in the log) and `DeltaLakePartitionPrunedFiles`
# (the files of them which the partition pruning of ClickHouse removes after that): by the statistics of the files
# (also when they come from a V2 checkpoint with sidecars, or from the checkpoint of a table with deletion vectors),
# by partition values (including NULL and special characters), and by a widened column, whose old files have
# statistics of the narrow type.
# The result of a query does not depend on the pruning: it is compared with the result without the pruning.
# The tables are copies of corpus tables (see `05560_delta_lake_corpus`) in the user files of the server.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BASE="${CLICKHOUSE_USER_FILES_UNIQUE}_native_skipping"
rm -rf "$BASE"
mkdir -p "$BASE"
for table in v2_checkpoint_parquet deletion_vectors partitioned type_widening liquid_clustering all_types
do
    cp -r "$CUR_DIR/data_lake_corpus/delta/$table" "$BASE/$table"
done

# Every check runs the query with and without data skipping in one client and remembers what to print; the profile
# events of all checks are read from `system.query_log` at the end, after a single flush of the logs.
n=0
lines=()
check()
{
    local table=$1 condition=$2
    n=$((n + 1))
    local query="SELECT count(), sum(cityHash64(*)) FROM deltaLakeLocal('$BASE/$table') WHERE $condition"
    local output result expected
    output=$(${CLICKHOUSE_CLIENT} --session_timezone UTC --use_query_condition_cache 0 \
        --enable_delta_lake_native_metadata_reader 1 --delta_lake_enable_engine_predicate 1 --query "
        $query SETTINGS log_comment = '${CLICKHOUSE_TEST_UNIQUE_NAME}_${n}';
        $query SETTINGS delta_lake_enable_engine_predicate = 0;")
    result=$(head -n1 <<< "$output")
    expected=$(tail -n1 <<< "$output")
    [ "$result" == "$expected" ] || echo "Different results with and without data skipping for $table, $condition: $result, $expected"
    lines+=("$n"$'\t'"$table"$'\t'"$condition"$'\t'"$(cut -f1 <<< "$result")")
}

header()
{
    lines+=("-"$'\t'"$1")
}

header '-- statistics from a v2 checkpoint (5 files of 10 ids each, one deleted row)'
check v2_checkpoint_parquet "1 = 1"
check v2_checkpoint_parquet "id >= 40"
check v2_checkpoint_parquet "id < 10"
check v2_checkpoint_parquet "id = 25"
check v2_checkpoint_parquet "id > 1000"
check v2_checkpoint_parquet "id IN (5, 45)"
check v2_checkpoint_parquet "id < 10 OR id >= 40"
check v2_checkpoint_parquet "id IS NULL"
check v2_checkpoint_parquet "NOT (id < 40)"

header '-- deletion vectors'
check deletion_vectors "1 = 1"
check deletion_vectors "id >= 100"
check deletion_vectors "id < 100"

header '-- partition values'
check partitioned "1 = 1"
check partitioned "p_int = 1"
check partitioned "p_int IS NULL"
check partitioned "p_str = 'x/y=z'"
check partitioned "p_str = ''"
check partitioned "p_bool"
check partitioned "p_date = '2000-01-02'"
check partitioned "p_int = 1 AND id > 1000000"

header '-- widened column'
check type_widening "i > 5000000000"
check type_widening "sh = -32768"

header '-- clustered'
check liquid_clustering "1 = 1"
check liquid_clustering "id >= 30"

${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
declare -A events
while IFS=$'\t' read -r i scanned pruned
do
    events[$i]="$scanned"$'\t'"$pruned"
done < <(${CLICKHOUSE_CLIENT} --query "
    SELECT replaceOne(log_comment, '${CLICKHOUSE_TEST_UNIQUE_NAME}_', ''), ProfileEvents['DeltaLakeScannedFiles'], ProfileEvents['DeltaLakePartitionPrunedFiles']
    FROM system.query_log
    WHERE current_database = currentDatabase() AND startsWith(log_comment, '${CLICKHOUSE_TEST_UNIQUE_NAME}_') AND type = 'QueryFinish'")

for line in "${lines[@]}"
do
    IFS=$'\t' read -r i table condition result <<< "$line"
    if [ "$i" == "-" ]
    then
        echo "$table"
    else
        # Escape the condition like the `TSV` output of the server did.
        printf '%s\t%s\t%s\t%s\n' "$table" "${condition//\'/\\\'}" "$result" "${events[$i]}"
    fi
done

rm -rf "$BASE"
