#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: delta-kernel-rs is not in fast test, depends on S3 and Azure
# Tag no-msan: delta-kernel-rs is not built with MSan

# A Delta Lake table whose path contains `#` must be read from and committed to its own `_delta_log`, not to the log
# of the table at the part of the path before the `#`. Every table below is a byte copy of one of two template tables.
# The same holds for a literal `%XX` and, in a local path, a `\`. The deletion vector tables copy `table-with-dv-small`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE}"
PREFIX="${CLICKHOUSE_TEST_UNIQUE_NAME}"
S3="http://localhost:11111/test/${PREFIX}"
AZURE="DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://localhost:10000/devstoreaccount1;"

rm -rf "$DIR"
mkdir -p "$DIR"

# `one` is the neighbour, `two` is the table a query names. Each starts as an empty table with a v0 `_delta_log`
# of only protocol and metaData, because ClickHouse cannot initialize a Delta transaction log itself.
for table in one two; do
    mkdir -p "$DIR/$table/_delta_log"
    cat > "$DIR/$table/_delta_log/00000000000000000000.json" <<EOF
{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}
{"metaData":{"id":"$PREFIX-$table","format":{"provider":"parquet","options":{}},"schemaString":"{\\"type\\":\\"struct\\",\\"fields\\":[{\\"name\\":\\"id\\",\\"type\\":\\"integer\\",\\"nullable\\":true,\\"metadata\\":{}},{\\"name\\":\\"s\\",\\"type\\":\\"string\\",\\"nullable\\":true,\\"metadata\\":{}}]}","partitionColumns":[],"configuration":{},"createdTime":1700000000000}}
EOF
done

$CLICKHOUSE_CLIENT -m -q "
SET allow_delta_lake_writes = 1;
INSERT INTO FUNCTION deltaLakeLocal('$DIR/one') VALUES (1, 'sibling');
INSERT INTO FUNCTION deltaLakeLocal('$DIR/two') VALUES (2, 'intended'), (3, 'intended');
"

# Print the statements copying template $1 to the S3 key $2 (URL-encoded) or to the Azure blob path $2.
function copy_s3()
{
    (cd "$DIR/$1" && find . -type f -printf '%P\n') | while read -r file; do
        echo "INSERT INTO FUNCTION s3('$S3/$2/$file', 'test', 'testtest', 'RawBLOB') SELECT * FROM file('$DIR/$1/$file', 'RawBLOB');"
    done
}

function copy_azure()
{
    (cd "$DIR/$1" && find . -type f -printf '%P\n') | while read -r file; do
        echo "INSERT INTO FUNCTION azureBlobStorage('$AZURE', 'cont', '$PREFIX/$2/$file', 'RawBLOB') SELECT * FROM file('$DIR/$1/$file', 'RawBLOB');"
    done
}

$CLICKHOUSE_CLIENT -m -q "
$(copy_s3 one x)
$(copy_s3 two x/%23t)
$(copy_azure two 'x#t')
"

cp -r "$DIR/one" "$DIR/x"
cp -r "$DIR/two" "$DIR/x#t"

function check()
{
    $CLICKHOUSE_CLIENT -m -q "SELECT count() FROM $1; SELECT arraySort(groupArray(s)) FROM $1;"
}

echo '-- s3'
check "deltaLake('$S3/x/%23t/', 'test', 'testtest')"

echo '-- azure'
check "deltaLakeAzure('$AZURE', 'cont', '$PREFIX/x#t/')"

echo '-- local'
check "deltaLakeLocal('$DIR/x#t')"

echo '-- insert'
$CLICKHOUSE_CLIENT -m -q "
CREATE TABLE t_insert ENGINE = DeltaLake('$S3/x/%23t/', 'test', 'testtest');
INSERT INTO t_insert SETTINGS allow_delta_lake_writes = 1 VALUES (4, 'inserted');
DROP TABLE t_insert;
"
check "deltaLake('$S3/x/%23t/', 'test', 'testtest')"
check "deltaLake('$S3/x/', 'test', 'testtest')"

cp -r "$CUR_DIR/data_delta_lake/kernel_data/table-with-dv-small" "$DIR/dv"
$CLICKHOUSE_CLIENT -m -q "
$(copy_s3 one p/bA)
$(copy_s3 two p/b%2541)
$(copy_s3 dv 'p/a%20b')
$(copy_s3 dv 'p/%23dv')
"

cp -r "$DIR/one" "$DIR/bA"
cp -r "$DIR/two" "$DIR/b%41"
mkdir -p "$DIR/e" && cp -r "$DIR/one" "$DIR/e/f"
cp -r "$DIR/two" "$DIR/e\\f"

echo '-- s3 percent'
check "deltaLake('$S3/p/b%2541/', 'test', 'testtest')"

echo '-- s3 deletion vectors'
$CLICKHOUSE_CLIENT -q "SELECT arraySort(groupArray(value)) FROM deltaLake('$S3/p/a%20b/', 'test', 'testtest')"
$CLICKHOUSE_CLIENT -q "SELECT arraySort(groupArray(value)) FROM deltaLake('$S3/p/%23dv/', 'test', 'testtest')"

echo '-- local percent, backslash'
check "deltaLakeLocal('$DIR/b%41')"
check "deltaLakeLocal('$DIR/e\\\\f')"

echo '-- insert percent'
$CLICKHOUSE_CLIENT -m -q "
CREATE TABLE t_insert_percent ENGINE = DeltaLake('$S3/p/b%2541/', 'test', 'testtest');
INSERT INTO t_insert_percent SETTINGS allow_delta_lake_writes = 1 VALUES (4, 'inserted');
DROP TABLE t_insert_percent;
"
check "deltaLake('$S3/p/b%2541/', 'test', 'testtest')"
check "deltaLake('$S3/p/bA/', 'test', 'testtest')"

cp -r "$DIR/one" "$DIR/ab"
cp -r "$DIR/two" "$DIR/a"$'\t'"b"
echo '-- local tab'
$CLICKHOUSE_CLIENT -q "SELECT count() FROM deltaLakeLocal('$DIR/a\\tb')" 2>&1 | grep -o -m1 'DELTA_KERNEL_ERROR'

rm -rf "$DIR"
