#!/usr/bin/env bash
# Tags: no-fasttest

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A Paimon schema whose second field uses an unsupported nested MULTISET type.
# Previously the parser threw a bare Exception() with code OK and no message.
# It must now report a descriptive BAD_ARGUMENTS error.
TABLE_DIR="${CLICKHOUSE_USER_FILES_UNIQUE}/paimon_unsupported_type"
rm -rf "${TABLE_DIR}"
mkdir -p "${TABLE_DIR}/schema"

cat > "${TABLE_DIR}/schema/schema-0" <<'EOF'
{ "version": 3, "id": 0,
  "fields": [
    {"id": 0, "name": "c0", "type": "INT"},
    {"id": 1, "name": "c1", "type": {"type": "MULTISET", "element": "INT"}}
  ],
  "highestFieldId": 1, "partitionKeys": [], "primaryKeys": [], "options": {}, "timeMillis": 1751900000000 }
EOF

${CLICKHOUSE_CLIENT} -q "SELECT * FROM paimonLocal('${TABLE_DIR}')" 2>&1 \
    | grep -q "Unsupported Paimon type: MULTISET.*(BAD_ARGUMENTS)" && echo "OK: descriptive error"

rm -rf "${TABLE_DIR}"

# A type whose length or precision is empty or does not fit into 64 bits must be rejected, not abort the server.
i=0
for paimon_type in '"CHAR()"' '"CHAR( )"' '"BINARY()"' '"TIME()"' '"TIMESTAMP()"' \
    '"TIMESTAMP() WITH LOCAL TIME ZONE"' '"DECIMAL()"' '{"type": "ARRAY", "element": "BINARY()"}' '"CHAR(3)"' \
    '"CHAR(99999999999999999999)"' '"DECIMAL(99999999999999999999, 2)"'
do
    i=$((i + 1))
    dir="${CLICKHOUSE_USER_FILES_UNIQUE}/paimon_empty_precision_${i}"
    rm -rf "${dir}"
    mkdir -p "${dir}/schema"
    echo "{\"version\": 3, \"id\": 0, \"fields\": [{\"id\": 0, \"name\": \"c\", \"type\": ${paimon_type}}], \"highestFieldId\": 0, \"partitionKeys\": [], \"primaryKeys\": [], \"options\": {}, \"timeMillis\": 1751900000000}" > "${dir}/schema/schema-0"
    out=$(${CLICKHOUSE_CLIENT} --send_logs_level=fatal -q "DESCRIBE paimonLocal('${dir}')" 2>&1)
    if grep -q "not found precision.*(BAD_ARGUMENTS)" <<< "${out}"; then
        echo "${paimon_type}: BAD_ARGUMENTS"
    elif grep -q "precision is out of range.*(BAD_ARGUMENTS)" <<< "${out}"; then
        echo "${paimon_type}: BAD_ARGUMENTS, out of range"
    else
        echo "${paimon_type}: $(cut -f1,2 <<< "${out}")"
    fi
    rm -rf "${dir}"
done
