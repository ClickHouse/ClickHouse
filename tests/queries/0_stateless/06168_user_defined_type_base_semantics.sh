#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

work_dir=$(mktemp -d "${CLICKHOUSE_TMP}/udt-base.XXXXXX")
trap 'rm -rf -- "${work_dir:?}"' EXIT

${CLICKHOUSE_LOCAL} --path "${work_dir}/source" --multiquery <<SQL
    SET async_insert = 0;
    CREATE TYPE PositiveInt AS Int64 CHECK VALUE > 0;
    CREATE TYPE AnotherId AS Int64 CHECK VALUE >= 1;
    CREATE TYPE NonEmptyString AS String CHECK notEmpty(VALUE);
    CREATE TYPE Mac48 AS UInt64 CHECK VALUE < 281474976710656;

    CREATE TABLE events (id PositiveInt, device Mac48, label NonEmptyString) ENGINE = Memory;
    CREATE TABLE keys (k AnotherId) ENGINE = Memory;
    INSERT INTO events VALUES (1, 1, 'a'), (2, 1, 'ab'), (3, 281474976710655, 'abc');
    INSERT INTO keys VALUES (2), (3);
    DESCRIBE TABLE events SETTINGS describe_compact_output = 1;

    SELECT id, id - k - 1, toTypeName(id - k), toString(device), empty(substring(label, 10))
    FROM events INNER JOIN keys ON id = k ORDER BY id;
    SELECT device, sum(id), toTypeName(sum(id)), count(DISTINCT label)
    FROM events GROUP BY device ORDER BY device;

    INSERT INTO events SELECT id - 1, device, label FROM events WHERE id = 1; -- { serverError VIOLATED_CONSTRAINT }
    INSERT INTO events SELECT id, device, substring(label, 10) FROM events WHERE id = 2; -- { serverError VIOLATED_CONSTRAINT }

    SELECT * FROM events ORDER BY id INTO OUTFILE '${work_dir}/events.native' FORMAT Native;
SQL

# The stream carries ordinary data types. The destination supplies its own checks.
${CLICKHOUSE_LOCAL} --path "${work_dir}/target" --multiquery <<SQL
    SET async_insert = 0;
    CREATE TABLE plain (id Int64, device UInt64, label String) ENGINE = Memory;
    INSERT INTO plain FROM INFILE '${work_dir}/events.native' FORMAT Native;
    SELECT * FROM plain ORDER BY id;
    CREATE TYPE PositiveInt AS Int64 CHECK VALUE > 2;
    CREATE TABLE stricter (id PositiveInt, device UInt64, label String) ENGINE = Memory;
    INSERT INTO stricter FROM INFILE '${work_dir}/events.native' FORMAT Native; -- { serverError VIOLATED_CONSTRAINT }
    INSERT INTO stricter SELECT * FROM plain WHERE id > 2;
    SELECT * FROM stricter;
SQL
