#!/usr/bin/env bash
# `BSONEachRow` output writes element names (column names, `Tuple` element names, `Map` keys) as they are. It used to
# JSON-escape them (`path/to` became `path\/to`), so a reload lost the columns and changed the keys.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
trap 'rm -f "${DATA_FILE}".*' EXIT

${CLICKHOUSE_LOCAL} --query "
    SELECT 1::UInt32 AS id, 'x' AS \`path/to\`, 9.5 AS \`price\"usd\`, map('url', 'http://a/b', 'dir/name', 'v', 'q\"k', 'w') AS attrs,
        tuple(1, 2)::Tuple(\`a/b\` UInt8, \`e\"f\` UInt8) AS t
    INTO OUTFILE '${DATA_FILE}.bson' TRUNCATE FORMAT BSONEachRow" < /dev/null

echo "backslashes in the file: $(tr -cd '\\' < "${DATA_FILE}.bson" | wc -c)"
${CLICKHOUSE_LOCAL} --query "DESC file('${DATA_FILE}.bson', BSONEachRow); SELECT * FROM file('${DATA_FILE}.bson', BSONEachRow)" < /dev/null

echo "--- a zero byte in a name is written as \\u0000"
${CLICKHOUSE_LOCAL} --query "SELECT map('a' || char(0) || 'b', 1) AS m FORMAT BSONEachRow" < /dev/null \
    | ${CLICKHOUSE_LOCAL} --input-format BSONEachRow --table test --structure "m Map(String, UInt32)" --query "SELECT * FROM test"

echo "--- FixedString map keys are written without their zero padding"
${CLICKHOUSE_LOCAL} --output_format_trim_fixed_string=0 --query "
    SELECT CAST(map('a', 1, 'abcd', 2, '', 3), 'Map(FixedString(4), Int32)') AS m,
        [CAST(map('b', 4), 'Map(LowCardinality(FixedString(4)), Int32)')] AS n, map('k', toFixedString('v', 4)) AS v
    INTO OUTFILE '${DATA_FILE}.fs.bson' TRUNCATE FORMAT BSONEachRow" < /dev/null
${CLICKHOUSE_LOCAL} --query "
    SELECT arrayMap(k -> hex(k), mapKeys(m)), m, n, hex(v['k'])
    FROM file('${DATA_FILE}.fs.bson', BSONEachRow,
        'm Map(FixedString(4), Int32), n Array(Map(LowCardinality(FixedString(4)), Int32)), v Map(String, FixedString(4))')" < /dev/null
${CLICKHOUSE_LOCAL} --query "SELECT m, n FROM file('${DATA_FILE}.fs.bson', BSONEachRow)" < /dev/null

echo "--- a FixedString key with a zero byte before other bytes keeps all its bytes"
${CLICKHOUSE_LOCAL} --output_format_trim_fixed_string=0 --query "
    SELECT map(toFixedString(concat('a', char(0), 'b'), 8), 1, toFixedString(concat('a', char(92), 'u0000b'), 8), 2) AS m
    INTO OUTFILE '${DATA_FILE}.nul.bson' TRUNCATE FORMAT BSONEachRow" < /dev/null
${CLICKHOUSE_LOCAL} --query "SELECT m FROM file('${DATA_FILE}.nul.bson', BSONEachRow, 'm Map(FixedString(8), Int32)')" < /dev/null 2>&1 \
    | grep -o -m1 'TOO_LARGE_STRING_SIZE'
${CLICKHOUSE_LOCAL} --query "SELECT m FROM file('${DATA_FILE}.nul.bson', BSONEachRow)" < /dev/null

echo "--- a FixedString key that the name escaping could change or produce keeps its padding"
${CLICKHOUSE_LOCAL} --output_format_trim_fixed_string=0 --query "
    SELECT map(toFixedString(unhex('C3A9'), 4), 1) AS m INTO OUTFILE '${DATA_FILE}.utf8.bson' TRUNCATE FORMAT BSONEachRow" < /dev/null
${CLICKHOUSE_LOCAL} --query "
    SELECT arrayMap(k -> hex(k), mapKeys(m)) FROM file('${DATA_FILE}.utf8.bson', BSONEachRow, 'm Map(FixedString(4), Int32)')" < /dev/null
for keys in "unhex('FF'), 1, unhex('EFBFBD'), 2" "unhex('FFFFFFFFFFFFFFFFFF'), 1, unhex('EFBFBD5C7530303030'), 2"; do
    ${CLICKHOUSE_LOCAL} --output_format_trim_fixed_string=0 --query "
        SELECT CAST(map(${keys}), 'Map(FixedString(10), Int32)') AS m
        INTO OUTFILE '${DATA_FILE}.invalid.bson' TRUNCATE FORMAT BSONEachRow" < /dev/null
    ${CLICKHOUSE_LOCAL} --query "SELECT m FROM file('${DATA_FILE}.invalid.bson', BSONEachRow, 'm Map(FixedString(10), Int32)')" < /dev/null 2>&1 \
        | grep -o -m1 'TOO_LARGE_STRING_SIZE'
done

echo "--- a FixedString inside a Tuple key keeps its padding"
${CLICKHOUSE_LOCAL} --output_format_trim_fixed_string=0 --query "
    SELECT map(tuple(CAST(toFixedString('2023-02-01', 12) AS Variant(FixedString(12), Date))), 1,
        tuple(CAST(toDate('2023-02-01') AS Variant(FixedString(12), Date))), 2) AS m
    INTO OUTFILE '${DATA_FILE}.variant.bson' TRUNCATE FORMAT BSONEachRow" < /dev/null
${CLICKHOUSE_LOCAL} --query "
    SELECT arrayMap(k -> variantType(k.1), mapKeys(m))
    FROM file('${DATA_FILE}.variant.bson', BSONEachRow, 'm Map(Tuple(Variant(FixedString(12), Date)), Int32)')" < /dev/null
