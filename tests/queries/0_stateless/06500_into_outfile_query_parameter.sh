#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The file name of `INTO OUTFILE` can be a query parameter of type `String`.

prefix="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_06500"
trap 'rm -f "${prefix}"_*' EXIT

echo "--- client: --param_f"
${CLICKHOUSE_CLIENT} --param_f "${prefix}_a.tsv" -q "SELECT 1, 'a' INTO OUTFILE {f:String}"
cat "${prefix}_a.tsv"

echo "--- client: SET param_f, an alias of String"
${CLICKHOUSE_CLIENT} -q "SET param_f = '${prefix}_b.csv'; SELECT 2, 'b' INTO OUTFILE {f:Text}"
cat "${prefix}_b.csv"

echo "--- client: SETTINGS param_f in the statement"
${CLICKHOUSE_CLIENT} -q "SELECT 3 INTO OUTFILE {f:String} FORMAT TSV SETTINGS param_f = '${prefix}_c.tsv'"
cat "${prefix}_c.tsv"

echo "--- client: the file exists"
${CLICKHOUSE_CLIENT} --param_f "${prefix}_a.tsv" -q "SELECT 4 INTO OUTFILE {f:String}" 2>&1 | grep -o -m1 'FILE_ALREADY_EXISTS'

echo "--- client: TRUNCATE"
${CLICKHOUSE_CLIENT} --param_f "${prefix}_a.tsv" -q "SELECT 5 INTO OUTFILE {f:String} TRUNCATE"
cat "${prefix}_a.tsv"
ls "${prefix}"_*tmp_* 2>/dev/null

echo "--- client: APPEND"
${CLICKHOUSE_CLIENT} --param_f "${prefix}_a.tsv" -q "SELECT 6 INTO OUTFILE {f:String} APPEND"
cat "${prefix}_a.tsv"

echo "--- client: AND STDOUT"
${CLICKHOUSE_CLIENT} --param_f "${prefix}_d.tsv" -q "SELECT 7 INTO OUTFILE {f:String} AND STDOUT"
cat "${prefix}_d.tsv"

echo "--- client: the format and the compression from the name"
${CLICKHOUSE_CLIENT} --param_f "${prefix}_e.csv.gz" -q "SELECT 8, 'e' INTO OUTFILE {f:String}"
gzip -dc "${prefix}_e.csv.gz"

echo "--- client: DESCRIBE"
${CLICKHOUSE_CLIENT} --param_f "${prefix}_f.tsv" -q "DESCRIBE TABLE system.one INTO OUTFILE {f:String}"
cut -f1,2 "${prefix}_f.tsv"

echo "--- client: errors"
${CLICKHOUSE_CLIENT} -q "SELECT 1 INTO OUTFILE {f:String}" 2>&1 | grep -o -m1 'UNKNOWN_QUERY_PARAMETER'
for type in 'Int32' 'Nullable(String)' 'LowCardinality(String)' 'FixedString(3)'; do
    ${CLICKHOUSE_CLIENT} --param_f "1" -q "SELECT 1 INTO OUTFILE {f:${type}}" 2>&1 | grep -o -m1 'BAD_QUERY_PARAMETER'
done
${CLICKHOUSE_CLIENT} -q "SELECT 1 INTO OUTFILE {f:Nullable(String)}" 2>&1 | grep -o -m1 'BAD_QUERY_PARAMETER'
${CLICKHOUSE_CLIENT} --param_f "${prefix}_g.tsv" -q "SELECT 1 INTO OUTFILE {f:Identifier}" 2>&1 | grep -o -m1 'UNKNOWN_TYPE'
ls "${prefix}"_1 "${prefix}"_g.tsv 2>/dev/null

echo "--- local: --param_f and SET param_f"
${CLICKHOUSE_LOCAL} --param_f "${prefix}_h.tsv" -q "SELECT 9 INTO OUTFILE {f:String}"
cat "${prefix}_h.tsv"
${CLICKHOUSE_LOCAL} -q "SET param_f = '${prefix}_h.tsv'; SELECT 10 INTO OUTFILE {f:String} APPEND"
cat "${prefix}_h.tsv"

echo "--- local: a parameterized view keeps its parameters, the file name is substituted"
${CLICKHOUSE_LOCAL} --param_f "${prefix}_i.tsv" -q "CREATE VIEW v AS SELECT {p:UInt8} AS x INTO OUTFILE {f:String}; SELECT * FROM v(p = 11)"
${CLICKHOUSE_LOCAL} --param_f "1" -q "CREATE VIEW v AS SELECT {p:UInt8} AS x INTO OUTFILE {f:UInt8}" 2>&1 | grep -o -m1 'BAD_QUERY_PARAMETER' | head -n1

echo "--- local: errors"
${CLICKHOUSE_LOCAL} -q "SELECT 1 INTO OUTFILE {f:String}" 2>&1 | grep -o -m1 'UNKNOWN_QUERY_PARAMETER' | head -n1
${CLICKHOUSE_LOCAL} --param_f "1" -q "SELECT 1 INTO OUTFILE {f:Int32}" 2>&1 | grep -o -m1 'BAD_QUERY_PARAMETER' | head -n1

echo "--- HTTP"
HEADERS="${prefix}_headers"
${CLICKHOUSE_CURL} -sS -D "${HEADERS}" "${CLICKHOUSE_URL}&param_f=n.csv" --data-binary "SELECT number FROM numbers(3) INTO OUTFILE {f:String}"
tr -d '\r' < "${HEADERS}" | grep -iE '^(Content-Disposition|X-ClickHouse-Format):' | LC_ALL=C sort
${CLICKHOUSE_CURL} -sS -D "${HEADERS}" "${CLICKHOUSE_URL}&param_f=d.tsv" --data-binary "DESCRIBE TABLE system.one INTO OUTFILE {f:String}" | cut -f1,2
tr -d '\r' < "${HEADERS}" | grep -iE '^Content-Disposition:'
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" --data-binary "SELECT 1 INTO OUTFILE {f:String}" | grep -o -m1 'UNKNOWN_QUERY_PARAMETER'
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&param_f=1" --data-binary "SELECT 1 INTO OUTFILE {f:UInt8}" | grep -o -m1 'BAD_QUERY_PARAMETER'

echo "--- the placeholder is kept by formatting and by the AST in JSON"
${CLICKHOUSE_FORMAT} --oneline --query "SELECT 1 INTO OUTFILE {f:String} TRUNCATE COMPRESSION 'gzip'"
${CLICKHOUSE_CLIENT} -q "SELECT formatQuerySingleLine('DESCRIBE TABLE t INTO OUTFILE {f:String}')"
${CLICKHOUSE_CLIENT} -q "SELECT formatQueryFromJSON(parseQueryToJSON('SELECT 1 INTO OUTFILE {f:String} APPEND'))"
