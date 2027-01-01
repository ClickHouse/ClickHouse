#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs the tensor library

# A scalar subquery that reads one tensor leaves it for the next query, and a loop on a GPU leaves its model.
# The next query must not see tensors that it could not read from the table itself.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_${CLICKHOUSE_DATABASE}"
settings="allow_experimental_fixed_array_type = 1"
get="SELECT (SELECT matrix FROM weights WHERE id = 1) SETTINGS $settings"

function fold()
{
    $CLICKHOUSE_CLIENT "${@:2}" -q "
        WITH (SELECT matrix FROM weights WHERE id = 1) AS w, (SELECT matrix FROM weights WHERE id = 2) AS b
        SELECT arrayFold((s, t) -> (($1)::FixedArray(2, Float32), arrayPushBack(s.2, t)), materialize([1, 2, 3]::Array(UInt32)),
            ([1, 1]::FixedArray(2, Float32), []::Array(UInt32))).1
        SETTINGS $settings"
}

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE weights (id UInt32, matrix FixedArray(2, 2, Float32)) ENGINE = MergeTree ORDER BY id SETTINGS allow_experimental_fixed_array_type = 1;
    INSERT INTO weights VALUES (1, [[1, 0], [0, 2]]), (2, [[1, 1], [1, 1]]);" --allow_experimental_fixed_array_type 1

echo 'The same query again takes the tensor from the cache'
$CLICKHOUSE_CLIENT -q "$get"
query_id="tensor_scalar_${CLICKHOUSE_DATABASE}_$RANDOM"
$CLICKHOUSE_CLIENT --query_id "$query_id" -q "$get"
$CLICKHOUSE_CLIENT -q "
    SYSTEM FLUSH LOGS query_log;
    SELECT ProfileEvents['TensorWeightCacheHits'], ProfileEvents['SelectedRows'] <= 1 FROM system.query_log
    WHERE current_database = currentDatabase() AND query_id = '$query_id' AND type = 'QueryFinish'"

echo 'Loops with the same tensors'
fold "einsum('i,ij->j', s.1, w)"
fold "einsum('i,ij->j', s.1, w)"
fold "einsum('i,ij->j', s.1, b)"
fold "einsum('i,ij->j', s.1, w) * 2"
fold "einsum('i,ij->j', s.1, w) * 3"
fold "einsum('i,ij->j', einsum('i,ij->j', s.1, w), b)"
fold "einsum('i,ij->j', s.1, w)"

echo 'Another user'
$CLICKHOUSE_CLIENT -q "
    CREATE USER $user;
    GRANT SELECT(id) ON ${CLICKHOUSE_DATABASE}.weights TO $user;"
$CLICKHOUSE_CLIENT --user "$user" -q "$get" 2>&1 | grep -o -m1 'ACCESS_DENIED'
$CLICKHOUSE_CLIENT -q "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.weights TO $user"
$CLICKHOUSE_CLIENT --user "$user" -q "$get"

echo 'A row policy'
$CLICKHOUSE_CLIENT -q "CREATE ROW POLICY policy ON weights USING id = 2 TO $user"
$CLICKHOUSE_CLIENT --user "$user" -q "SELECT count() FROM weights"
$CLICKHOUSE_CLIENT --user "$user" -q "$get" 2>&1 | grep -o -m1 'INCORRECT_RESULT_OF_SCALAR_SUBQUERY'
$CLICKHOUSE_CLIENT -q "DROP ROW POLICY policy ON weights; DROP USER $user"

echo 'Filters in the settings'
$CLICKHOUSE_CLIENT -q "$get, additional_table_filters = {'weights': 'id = 2'}" 2>&1 | grep -o -m1 'INCORRECT_RESULT_OF_SCALAR_SUBQUERY'

echo 'Other data'
$CLICKHOUSE_CLIENT -q "ALTER TABLE weights UPDATE matrix = [[3, 0], [0, 3]]::FixedArray(2, 2, Float32) WHERE id = 1 SETTINGS mutations_sync = 2" --allow_experimental_fixed_array_type 1
$CLICKHOUSE_CLIENT -q "$get"
fold "einsum('i,ij->j', s.1, w)"
$CLICKHOUSE_CLIENT -q "TRUNCATE TABLE weights; INSERT INTO weights VALUES (1, [[1, 0], [0, 1]]), (2, [[1, 1], [1, 1]])" --allow_experimental_fixed_array_type 1
$CLICKHOUSE_CLIENT -q "$get"
fold "einsum('i,ij->j', s.1, w)"
$CLICKHOUSE_CLIENT -q "INSERT INTO weights VALUES (1, [[5, 5], [5, 5]])" --allow_experimental_fixed_array_type 1
$CLICKHOUSE_CLIENT -q "$get" 2>&1 | grep -o -m1 'INCORRECT_RESULT_OF_SCALAR_SUBQUERY'
$CLICKHOUSE_CLIENT -q "DELETE FROM weights WHERE id = 1"
$CLICKHOUSE_CLIENT -q "$get" 2>&1 | grep -o -m1 'INCORRECT_RESULT_OF_SCALAR_SUBQUERY'

$CLICKHOUSE_CLIENT -q "DROP TABLE weights"
