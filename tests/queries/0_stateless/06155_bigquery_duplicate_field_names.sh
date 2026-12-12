#!/usr/bin/env bash

# The schema of a BigQuery table comes from the endpoint, and the names of the fields in it must be unique.
# A column of the table is matched with its field by name, while the values of a `tabledata.list` response are
# positional. With the schema [a STRING, a INTEGER] and a table that declares `a String`, the column was checked
# against the first field, and the values of the second one were decoded into a column of the type `String` as
# if it were `Int64`: the number sent by the endpoint became the offset of the end of a string.
# Such a schema is rejected, whatever the columns of the table are, and so is a RECORD with such fields.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TEST_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "$TEST_DIR"

cat > "$TEST_DIR/tables.json" <<'EOF'
{
    "unique": {
        "fields": [
            {"name": "a", "type": "STRING", "mode": "REQUIRED"},
            {"name": "b", "type": "INTEGER", "mode": "REQUIRED"}
        ],
        "rows": [["x", "1"], ["y", "2"]]
    },
    "duplicate": {
        "fields": [
            {"name": "a", "type": "STRING", "mode": "REQUIRED"},
            {"name": "a", "type": "INTEGER", "mode": "REQUIRED"}
        ],
        "rows": [["x", "1000"]]
    },
    "duplicate_in_record": {
        "fields": [
            {"name": "r", "type": "RECORD", "mode": "REQUIRED", "fields": [
                {"name": "x", "type": "STRING", "mode": "REQUIRED"},
                {"name": "x", "type": "INTEGER", "mode": "REQUIRED"}
            ]}
        ],
        "rows": [[{"f": [{"v": "x"}, {"v": "1000"}]}]]
    }
}
EOF

python3 "$CUR_DIR/helpers/fake_bigquery_server.py" --dir "$TEST_DIR" --tables "$TEST_DIR/tables.json" > "$TEST_DIR/output" 2>&1 &
SERVER_PID=$!

function cleanup()
{
    { kill "$SERVER_PID"; wait "$SERVER_PID"; } 2>/dev/null
    rm -rf "$TEST_DIR"
}

trap cleanup EXIT

for _ in {1..300}; do
    [ -f "$TEST_DIR/port" ] && break
    sleep 0.1
done
if [ ! -f "$TEST_DIR/port" ]; then
    echo "The fake BigQuery server did not start"
    cat "$TEST_DIR/output"
    exit 1
fi
BASE_URL="http://127.0.0.1:$(cat "$TEST_DIR/port")"

# The tables are read through `tabledata.list`, the way of reading that has positional values.
$CLICKHOUSE_CLIENT --bigquery_use_storage_read_api 0 -m <<EOS
SELECT 'Unique names';
SELECT * FROM bigquery('project', 'dataset', 'unique', 'token', base_url = '$BASE_URL') ORDER BY b;
CREATE TABLE t_unique (b Int64) ENGINE = BigQuery('project', 'dataset', 'unique', 'token', base_url = '$BASE_URL');
SELECT b FROM t_unique ORDER BY b;

SELECT 'A name that repeats';
-- A table with a list of columns does not ask for the schema until it is read or written to.
CREATE TABLE t_string (a String) ENGINE = BigQuery('project', 'dataset', 'duplicate', 'token', base_url = '$BASE_URL');
SELECT a FROM t_string; -- { serverError INCORRECT_DATA }
SELECT length(a) FROM t_string ORDER BY a; -- { serverError INCORRECT_DATA }
INSERT INTO t_string VALUES ('z'); -- { serverError INCORRECT_DATA }
CREATE TABLE t_integer (a Int64) ENGINE = BigQuery('project', 'dataset', 'duplicate', 'token', base_url = '$BASE_URL');
SELECT a FROM t_integer; -- { serverError INCORRECT_DATA }
SELECT * FROM bigquery('project', 'dataset', 'duplicate', 'token', base_url = '$BASE_URL'); -- { serverError INCORRECT_DATA }
CREATE TABLE t_inferred ENGINE = BigQuery('project', 'dataset', 'duplicate', 'token', base_url = '$BASE_URL'); -- { serverError INCORRECT_DATA }

SELECT 'A name that repeats in a RECORD';
SELECT * FROM bigquery('project', 'dataset', 'duplicate_in_record', 'token', base_url = '$BASE_URL'); -- { serverError INCORRECT_DATA }
CREATE TABLE t_record (r Tuple(x String)) ENGINE = BigQuery('project', 'dataset', 'duplicate_in_record', 'token', base_url = '$BASE_URL');
SELECT r FROM t_record; -- { serverError INCORRECT_DATA }
EOS
