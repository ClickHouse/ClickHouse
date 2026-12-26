#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The file name of `FROM INFILE` can be a query parameter of type `String`.

prefix="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_06501"
trap 'rm -f "${prefix}"_*' EXIT
echo -e '1\n2' > "${prefix}_a.tsv"
echo -e '3\n4' > "${prefix}_b.tsv"
echo -e '5,"e"' | gzip > "${prefix}_c.csv.gz"

${CLICKHOUSE_CLIENT} -q "CREATE TABLE t (x UInt64, s String DEFAULT '') ENGINE = Memory"

echo "--- client: --param_f"
${CLICKHOUSE_CLIENT} --param_f "${prefix}_a.tsv" -q "INSERT INTO t (x) FROM INFILE {f:String} FORMAT TSV"
${CLICKHOUSE_CLIENT} -q "SELECT count(), sum(x) FROM t"

echo "--- client: SET param_f, an alias of String"
${CLICKHOUSE_CLIENT} -q "SET param_f = '${prefix}_b.tsv'; INSERT INTO t (x) FROM INFILE {f:Text} FORMAT TSV"
${CLICKHOUSE_CLIENT} -q "SELECT count(), sum(x) FROM t"

echo "--- client: SETTINGS param_f in the statement"
${CLICKHOUSE_CLIENT} -q "INSERT INTO t (x) FROM INFILE {f:String} SETTINGS param_f = '${prefix}_a.tsv' FORMAT TSV"
${CLICKHOUSE_CLIENT} -q "SELECT count(), sum(x) FROM t"

echo "--- client: a glob"
${CLICKHOUSE_CLIENT} --param_f "${prefix}_?.tsv" -q "INSERT INTO t (x) FROM INFILE {f:String} FORMAT TSV"
${CLICKHOUSE_CLIENT} -q "SELECT count(), sum(x) FROM t"

echo "--- client: the format and the compression from the name, and COMPRESSION"
${CLICKHOUSE_CLIENT} -q "TRUNCATE TABLE t"
${CLICKHOUSE_CLIENT} --param_f "${prefix}_c.csv.gz" -q "INSERT INTO t FROM INFILE {f:String}"
${CLICKHOUSE_CLIENT} --param_f "${prefix}_c.csv.gz" -q "INSERT INTO t FROM INFILE {f:String} COMPRESSION 'gzip' FORMAT CSV"
${CLICKHOUSE_CLIENT} -q "SELECT * FROM t"

echo "--- client: errors"
${CLICKHOUSE_CLIENT} -q "INSERT INTO t FROM INFILE {f:String} FORMAT TSV" 2>&1 | grep -o -m1 'UNKNOWN_QUERY_PARAMETER'
for type in 'Int32' 'Nullable(String)' 'LowCardinality(String)'; do
    ${CLICKHOUSE_CLIENT} --param_f "1" -q "INSERT INTO t FROM INFILE {f:${type}} FORMAT TSV" 2>&1 | grep -o -m1 'BAD_QUERY_PARAMETER'
done

echo "--- local: --param_f, SET param_f and RETURNING"
${CLICKHOUSE_LOCAL} --param_f "${prefix}_a.tsv" -q "
    CREATE TABLE t (x UInt64) ENGINE = Memory;
    INSERT INTO t FROM INFILE {f:String} FORMAT TSV;
    SET param_g = '${prefix}_b.tsv';
    INSERT INTO t RETURNING (SELECT count(), sum(x)) FROM INFILE {g:String} FORMAT TSV;
    INSERT INTO t RETURNING (SELECT x ORDER BY x) FROM INFILE {h:String} SETTINGS param_h = '${prefix}_?.tsv' FORMAT TSV;
    SELECT count(), sum(x) FROM t;
" < /dev/null

echo "--- local: errors"
${CLICKHOUSE_LOCAL} -q "CREATE TABLE t (x UInt64) ENGINE = Memory; INSERT INTO t FROM INFILE {f:String} FORMAT TSV" 2>&1 | grep -o -m1 'UNKNOWN_QUERY_PARAMETER' | head -n1
${CLICKHOUSE_LOCAL} --param_f "1" -q "CREATE TABLE t (x UInt64) ENGINE = Memory; INSERT INTO t RETURNING (SELECT x) FROM INFILE {f:Int32} FORMAT TSV" 2>&1 | grep -o -m1 'BAD_QUERY_PARAMETER' | head -n1

echo "--- a table named infile, with a parameterized alias"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE infile (x UInt64, s String) ENGINE = Memory AS SELECT 7, 'from the table'"
${CLICKHOUSE_CLIENT} --param_z al -q "INSERT INTO t FROM infile {z:Identifier} SELECT al.x, al.s"
${CLICKHOUSE_CLIENT} --param_z al -q "INSERT INTO t FROM infile {z : Identifier }"
${CLICKHOUSE_CLIENT} -q "SELECT * FROM t WHERE x = 7"

echo "--- the placeholder is kept by formatting and by the AST in JSON"
${CLICKHOUSE_FORMAT} --oneline --query "INSERT INTO t FROM INFILE {f:String} COMPRESSION 'gzip' FORMAT CSV"
${CLICKHOUSE_CLIENT} -q "SELECT formatQueryFromJSON(parseQueryToJSON('INSERT INTO t FROM INFILE {f:String} FORMAT CSV'))"
