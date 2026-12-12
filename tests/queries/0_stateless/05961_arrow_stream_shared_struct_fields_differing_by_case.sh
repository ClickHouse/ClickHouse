#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the `ArrowStream` and `Arrow` formats need Arrow, which is not built in the fast test.

# A struct can have two distinct fields whose names differ only by case (`d` and `D`). With case-insensitive
# matching, the columns `t Tuple(d Int32)` and `T Tuple(D Int32)` read the same struct `t`, and each of them
# takes its own field: an exact name wins over a case-insensitive one. Both fields must keep the numeric
# requirement of the request that reads them, so that a `date32` day number out of the range of `Date32` is read
# as the number, whatever the order of the header.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir"
cd "$dir" || exit 1

$CLICKHOUSE_LOCAL <<'EOF'
SET input_format_arrow_case_insensitive_column_matching = 1;

SELECT 'a struct';
SELECT tuple(toDate32('2024-01-01'), d)::Tuple(d Date32, D Date32) AS t FROM format(RowBinary, 'd Date32', unhex('c0c62d00')) INTO OUTFILE 'data.arrows' TRUNCATE FORMAT ArrowStream;
SELECT tuple(toDate32('2024-01-01'), d)::Tuple(d Date32, D Date32) AS t FROM format(RowBinary, 'd Date32', unhex('c0c62d00')) INTO OUTFILE 'data.arrow' TRUNCATE FORMAT Arrow;
SELECT * FROM file('data.arrows', 'ArrowStream', 'T Tuple(D Int32)');
SELECT * FROM file('data.arrows', 'ArrowStream', 't Tuple(d Int32), T Tuple(D Int32)');
SELECT * FROM file('data.arrows', 'ArrowStream', 'T Tuple(D Int32), t Tuple(d Int32)');
SELECT * FROM file('data.arrows', 'ArrowStream', 't Tuple(D Int32), T Tuple(d Int32)');
SELECT * FROM file('data.arrows', 'ArrowStream', 'T Tuple(d Int32), t Tuple(D Int32)');
SELECT * FROM file('data.arrows', 'ArrowStream', 't Tuple(Int32, Int32), T Tuple(D Int32)');
SELECT * FROM file('data.arrows', 'ArrowStream', 'T Tuple(D Int32), t Tuple(Int32, Int32)');
SELECT * FROM file('data.arrow', 'Arrow', 't Tuple(d Int32), T Tuple(D Int32)');
SELECT * FROM file('data.arrow', 'Arrow', 'T Tuple(D Int32), t Tuple(d Int32)');

SELECT 'a struct in a list';
SELECT [tuple(toDate32('2024-01-01'), d)]::Array(Tuple(d Date32, D Date32)) AS t FROM format(RowBinary, 'd Date32', unhex('c0c62d00')) INTO OUTFILE 'data.arrows' TRUNCATE FORMAT ArrowStream;
SELECT * FROM file('data.arrows', 'ArrowStream', 't Array(Tuple(d Int32)), T Array(Tuple(D Int32))');
SELECT * FROM file('data.arrows', 'ArrowStream', 'T Array(Tuple(D Int32)), t Array(Tuple(d Int32))');
EOF

rm -rf "$dir"
