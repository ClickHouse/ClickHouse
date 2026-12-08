#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# View definitions that older servers stored, and that cannot be created anymore, still load and work.
# The files hold the text that a server wrote before the definition of a view was analyzed at `CREATE`.

dir="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "${dir:?}"
mkdir -p "${dir}"
trap 'rm -rf "${dir:?}"' EXIT

$CLICKHOUSE_LOCAL --path "${dir}" -q "
    CREATE DATABASE d ENGINE = Atomic;
    CREATE TABLE d.t (x UInt64) ENGINE = MergeTree ORDER BY x;
    INSERT INTO d.t VALUES (1), (2), (3)"

cat > "${dir}/metadata/d/pv_limit.sql" <<'SQL'
ATTACH VIEW _ UUID '79d86f5a-c9ca-4a2b-80fd-2ef1c496fc17'
AS SELECT x
FROM d.t
ORDER BY x ASC
LIMIT {n:UInt64}
SQL

cat > "${dir}/metadata/d/pv_numbers.sql" <<'SQL'
ATTACH VIEW _ UUID '55facef2-138d-49cf-8b43-462b2817799c'
AS SELECT number
FROM numbers({n:UInt64})
SQL

cat > "${dir}/metadata/d/pv_identifier.sql" <<'SQL'
ATTACH VIEW _ UUID 'cad247dc-43b4-4ef8-812b-de92c0c35d55'
AS SELECT {c:Identifier} AS y
FROM d.t
ORDER BY {c:Identifier} DESC
SQL

cat > "${dir}/metadata/d/v_cte.sql" <<'SQL'
ATTACH VIEW _ UUID 'edfa441c-c8c0-4a8e-b328-023ac6378cd7'
(
    `x` UInt64
)
AS WITH
    c AS
    (
        SELECT x + 10 AS x
        FROM d.t
    )
SELECT x
FROM
c
WHERE x IN (
    SELECT x
    FROM
    c
    WHERE x > 11
)
ORDER BY x ASC
SQL

# The table was dropped after the view was created.
cat > "${dir}/metadata/d/v_dropped.sql" <<'SQL'
ATTACH VIEW _ UUID '54ae9a03-5160-4918-a017-c3189371cf5f'
(
    `x` UInt64
)
AS SELECT x
FROM d.gone
SQL

$CLICKHOUSE_LOCAL --path "${dir}" -q "
    SELECT name FROM system.tables WHERE database = 'd' ORDER BY name;
    SELECT 'pv_limit', * FROM d.pv_limit(n = 2);
    SELECT 'pv_numbers', * FROM d.pv_numbers(n = 2);
    SELECT 'pv_identifier', * FROM d.pv_identifier(c = 'x');
    SELECT 'v_cte', * FROM d.v_cte;
    SELECT * FROM d.v_dropped; -- { serverError UNKNOWN_TABLE }
    DETACH TABLE d.pv_limit;
    ATTACH TABLE d.pv_limit;
    SELECT 'pv_limit', * FROM d.pv_limit(n = 1)"
