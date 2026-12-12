#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the Paimon reader is compiled only with Avro (`#if USE_AVRO` in src/Storages/ObjectStorage/DataLakes/Paimon/PaimonClient.cpp), which the fasttest build does not have.

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=error

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Paimon type declarations that carry no precision, and precision lists that are malformed.
# The defaults are the ones the type table of
# docs/reference/engines/table-engines/integrations/paimon.mdx ("Data Types supported") gives:
# CHAR -> FixedString(1), BINARY(n) -> FixedString(n), DECIMAL(P,S) -> Decimal(P,S) and
# TIMESTAMP(p) -> DateTime64(p, 'UTC'), with the SQL defaults n = 1, (P,S) = (10,0) and p = 6.
# Blanks inside a precision list are insignificant, so `DECIMAL(10, 2 )` is `Decimal(10, 2)`.
# A precision that is not a list of decimal numbers, a type the reader does not support and a
# DECIMAL with three precision values are all rejected with BAD_ARGUMENTS.
# Only a schema file is needed: DESCRIBE does not read a snapshot.
# Two known defects are left out of this test on purpose:
# a type with empty parentheses, like CHAR(), terminates the server
# (https://github.com/ClickHouse/ClickHouse/issues/139017), and the TIME row of the type table
# names Time('UTC') while the reader returns Int64
# (https://github.com/ClickHouse/ClickHouse/issues/139018).

ROOT="${CLICKHOUSE_USER_FILES_UNIQUE}/paimon_type_parse"
rm -rf "${ROOT}"
mkdir -p "${ROOT}/defaults/schema" "${ROOT}/bad_char/schema" "${ROOT}/bad_type/schema" "${ROOT}/bad_decimal/schema"

cat > "${ROOT}/defaults/schema/schema-0" <<'EOF'
{ "version": 3, "id": 0,
  "fields": [
    {"id": 1, "name": "t_timestamp", "type": "TIMESTAMP"},
    {"id": 2, "name": "t_char", "type": "CHAR"},
    {"id": 3, "name": "t_binary", "type": "BINARY"},
    {"id": 4, "name": "t_decimal", "type": "DECIMAL"},
    {"id": 5, "name": "t_decimal_blank", "type": "DECIMAL(10, 2 )"}
  ],
  "highestFieldId": 5, "partitionKeys": [], "primaryKeys": [], "options": {}, "timeMillis": 1751900000000 }
EOF

cat > "${ROOT}/bad_char/schema/schema-0" <<'EOF'
{ "version": 3, "id": 0,
  "fields": [ {"id": 0, "name": "c0", "type": "CHAR(a)"} ],
  "highestFieldId": 0, "partitionKeys": [], "primaryKeys": [], "options": {}, "timeMillis": 1751900000000 }
EOF

cat > "${ROOT}/bad_type/schema/schema-0" <<'EOF'
{ "version": 3, "id": 0,
  "fields": [ {"id": 0, "name": "c0", "type": "VARIANT"} ],
  "highestFieldId": 0, "partitionKeys": [], "primaryKeys": [], "options": {}, "timeMillis": 1751900000000 }
EOF

cat > "${ROOT}/bad_decimal/schema/schema-0" <<'EOF'
{ "version": 3, "id": 0,
  "fields": [ {"id": 0, "name": "c0", "type": "DECIMAL(10, 2, 3)"} ],
  "highestFieldId": 0, "partitionKeys": [], "primaryKeys": [], "options": {}, "timeMillis": 1751900000000 }
EOF

${CLICKHOUSE_CLIENT} -q "DESCRIBE paimonLocal('${ROOT}/defaults')" | cut -f1,2

for dir in bad_char bad_type bad_decimal; do
    echo -n "${dir} "
    ${CLICKHOUSE_CLIENT} -q "DESCRIBE paimonLocal('${ROOT}/${dir}')" 2>&1 >/dev/null | grep -o -m1 'BAD_ARGUMENTS'
done

rm -rf "${ROOT}"
