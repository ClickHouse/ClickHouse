#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Servers before 27.1 kept the names of the `ST_*` aliases in stored definitions. They are still kept,
# so the definitions from a backup of such a server are the same after `RESTORE` and after a restart.

dir="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "${dir:?}"
mkdir -p "${dir}"
local_args=(--path="${dir}/data" -- --backups.allowed_path="${dir}/backup")

$CLICKHOUSE_LOCAL -q "
    CREATE TABLE pts (id UInt32, wkb String, p Point MATERIALIZED ST_PointFromWKB(wkb)) ENGINE = MergeTree ORDER BY id;
    CREATE VIEW v AS SELECT id, ST_PointFromWKB(wkb) FROM pts;
    CREATE MATERIALIZED VIEW mv ENGINE = MergeTree ORDER BY id AS SELECT id, ST_PointFromWKB(wkb) FROM pts;
    CREATE MATERIALIZED VIEW mv_nested ENGINE = MergeTree ORDER BY id AS SELECT * FROM (SELECT id, ST_PointFromWKB(wkb) FROM pts);
    CREATE MATERIALIZED VIEW mv_apply ENGINE = MergeTree ORDER BY id AS SELECT id, COLUMNS('wkb') APPLY (x -> ST_PointFromWKB(x)) FROM pts;
    CREATE MATERIALIZED VIEW mv_lambda ENGINE = MergeTree ORDER BY id
        AS WITH x -> (9., 8.)::Point AS readWKBPoint SELECT id, ST_PointFromWKB(wkb) AS pt FROM pts;
    CREATE MATERIALIZED VIEW mv_lambda_arg ENGINE = MergeTree ORDER BY id
        AS WITH (readWKBPoint -> ST_PointFromWKB(wkb)) AS f SELECT id, f(x -> (9., 8.)::Point) AS pt FROM pts;
    CREATE TABLE pts_proj (id UInt32, wkb String, PROJECTION p (SELECT ST_PointFromWKB(wkb), count() GROUP BY ST_PointFromWKB(wkb)))
        ENGINE = MergeTree ORDER BY id;
    CREATE TABLE pts_proj_key (id UInt32, wkb String, PROJECTION p (SELECT count() GROUP BY ST_PointFromWKB(wkb)))
        ENGINE = MergeTree ORDER BY id;
    CREATE TABLE pts_proj_alias (id UInt32, geom Geometry, PROJECTION p (SELECT ST_AsMVT('l')(geom) AS tile))
        ENGINE = MergeTree ORDER BY id;
    CREATE TABLE pts_proj_with (id UInt32, geom Geometry, PROJECTION p (WITH ST_AsMVT('l')(geom) AS tile SELECT id, tile GROUP BY id))
        ENGINE = MergeTree ORDER BY id;
    INSERT INTO pts (id, wkb) VALUES (1, unhex('0101000000000000000000F03F0000000000000040'));
    INSERT INTO pts_proj SELECT id, wkb FROM pts;
    INSERT INTO pts_proj_key SELECT id, wkb FROM pts;
    INSERT INTO pts_proj_alias VALUES (1, (1., 2.)::Point::Geometry);
    INSERT INTO pts_proj_with SELECT * FROM pts_proj_alias;
    BACKUP DATABASE default TO File('${dir}/backup/') FORMAT Null" "${local_args[@]}"

for table in pts v mv mv_nested mv_apply mv_lambda mv_lambda_arg pts_proj pts_proj_key pts_proj_alias pts_proj_with; do
    echo "${table}: $(grep -oE '\b(ST_PointFromWKB|ST_AsMVT|readWKBPoint|MVTEncode)\(' "${dir}/backup/metadata/default/${table}.sql" | sort | uniq -c | xargs)"
done

rm -rf "${dir:?}/data"
$CLICKHOUSE_LOCAL -q "
    RESTORE DATABASE default FROM File('${dir}/backup/') SETTINGS allow_different_database_def = 1 FORMAT Null;
    INSERT INTO pts (id, wkb) VALUES (2, unhex('010100000000000000000008400000000000001040'))" "${local_args[@]}"

$CLICKHOUSE_LOCAL -q "
    INSERT INTO pts (id, wkb) VALUES (3, unhex('010100000000000000000014400000000000001840'));
    INSERT INTO pts_proj SELECT id, wkb FROM pts WHERE id > 1;
    INSERT INTO pts_proj_key SELECT id, wkb FROM pts WHERE id > 1;
    INSERT INTO pts_proj_alias VALUES (2, (3., 4.)::Point::Geometry);
    INSERT INTO pts_proj_with SELECT * FROM pts_proj_alias WHERE id > 1;
    SELECT 'pts', id, p FROM pts ORDER BY id;
    SELECT 'v', * FROM v ORDER BY id;
    SELECT 'mv', * FROM mv ORDER BY id;
    SELECT 'mv_nested', * FROM mv_nested ORDER BY id;
    SELECT 'mv_apply', * FROM mv_apply ORDER BY id;
    SELECT 'mv_lambda', * FROM mv_lambda ORDER BY id;
    SELECT 'mv_lambda_arg', * FROM mv_lambda_arg ORDER BY id;
    SET force_optimize_projection = 1;
    SELECT 'pts_proj', ST_PointFromWKB(wkb) AS p, count() FROM pts_proj GROUP BY p ORDER BY p;
    SELECT 'pts_proj_key', count() AS c FROM pts_proj_key GROUP BY ST_PointFromWKB(wkb) ORDER BY c;
    SELECT 'pts_proj_alias', length(ST_AsMVT('l')(geom)) > 0 FROM pts_proj_alias;
    SELECT 'pts_proj_with', id, length(ST_AsMVT('l')(geom)) > 0 FROM pts_proj_with GROUP BY id ORDER BY id" "${local_args[@]}"

rm -rf "${dir:?}"
