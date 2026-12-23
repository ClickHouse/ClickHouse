#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Servers before 27.1 did not normalize the `ST_*` aliases, so they wrote them into backups as is.
# Such a backup is emulated by putting the aliases back into the definitions of a new backup, and it is still restored.

dir="${CLICKHOUSE_TMP:?}/06300"
rm -rf "${dir:?}"
mkdir -p "${dir}"
local_args=(--path="${dir}/data" -- --backups.allowed_path="${dir}/backup")

$CLICKHOUSE_LOCAL -q "
    CREATE TABLE pts (id UInt32, wkb String, s String, p Point MATERIALIZED ST_PointFromWKB(wkb), l String MATERIALIZED LCASE(s))
        ENGINE = MergeTree ORDER BY id;
    INSERT INTO pts (id, wkb, s) VALUES (1, unhex('0101000000000000000000F03F0000000000000040'), 'AbC');
    CREATE VIEW v AS SELECT id, ST_PointFromWKB(wkb) AS q FROM pts;
    CREATE MATERIALIZED VIEW mv ENGINE = MergeTree ORDER BY id AS SELECT id, ST_PointFromWKB(wkb) FROM pts;
    CREATE MATERIALIZED VIEW mv_nested ENGINE = MergeTree ORDER BY id AS SELECT * FROM (SELECT id, ST_PointFromWKB(wkb) FROM pts);
    CREATE MATERIALIZED VIEW mv_apply ENGINE = MergeTree ORDER BY id AS SELECT id, COLUMNS('wkb') APPLY (x -> ST_PointFromWKB(x)) FROM pts;
    CREATE MATERIALIZED VIEW mv_lambda ENGINE = MergeTree ORDER BY id
        AS WITH x -> (9., 8.)::Point AS readWKBPoint SELECT id, ST_PointFromWKB(wkb) AS pt FROM pts;
    CREATE MATERIALIZED VIEW mv_lambda_arg ENGINE = MergeTree ORDER BY id
        AS WITH (readWKBPoint -> ST_PointFromWKB(wkb)) AS f SELECT id, f(x -> (9., 8.)::Point) AS pt FROM pts;
    CREATE TABLE pts_proj (id UInt32, wkb String, PROJECTION p (SELECT ST_PointFromWKB(wkb), count() GROUP BY ST_PointFromWKB(wkb)))
        ENGINE = MergeTree ORDER BY id;
    INSERT INTO pts_proj SELECT id, wkb FROM pts;
    CREATE TABLE pts_proj_key (id UInt32, wkb String, PROJECTION p (SELECT count() GROUP BY ST_PointFromWKB(wkb)))
        ENGINE = MergeTree ORDER BY id;
    INSERT INTO pts_proj_key SELECT id, wkb FROM pts;
    CREATE TABLE pts_proj_alias (id UInt32, geom Geometry, PROJECTION p (SELECT ST_AsMVT('l')(geom) AS tile))
        ENGINE = MergeTree ORDER BY id;
    INSERT INTO pts_proj_alias VALUES (1, (1., 2.)::Point::Geometry);
    CREATE TABLE pts_proj_with (id UInt32, geom Geometry, PROJECTION p (WITH ST_AsMVT('l')(geom) AS tile SELECT id, tile GROUP BY id))
        ENGINE = MergeTree ORDER BY id;
    INSERT INTO pts_proj_with SELECT * FROM pts_proj_alias;
    BACKUP TABLE pts, TABLE v, TABLE mv, TABLE mv_nested, TABLE mv_apply, TABLE mv_lambda, TABLE mv_lambda_arg, TABLE pts_proj,
        TABLE pts_proj_key, TABLE pts_proj_alias, TABLE pts_proj_with TO File('${dir}/backup/') FORMAT Null;
    DROP TABLE pts_proj_with;
    DROP TABLE pts_proj_alias;
    DROP TABLE pts_proj_key;
    DROP TABLE pts_proj;
    DROP TABLE mv_lambda_arg;
    DROP TABLE mv_lambda;
    DROP TABLE mv_apply;
    DROP TABLE mv_nested;
    DROP TABLE mv;
    DROP TABLE v;
    DROP TABLE pts" "${local_args[@]}"

for table in pts v mv mv_nested mv_apply mv_lambda mv_lambda_arg pts_proj pts_proj_key pts_proj_alias pts_proj_with; do
    $CLICKHOUSE_LOCAL --param_metadata="${dir}/backup/metadata/default/${table}.sql" --param_copy="${dir}/${table}.sql" -q "
        SET engine_file_truncate_on_insert = 1;
        INSERT INTO FUNCTION file({copy:String}, 'RawBLOB')
            SELECT replaceAll(replaceAll(replaceAll(raw_blob,
                'readWKBPoint(', 'ST_PointFromWKB('),
                'lower(s)', 'LCASE(s)'),
                'MVTEncode(', 'ST_AsMVT(')
            FROM file({metadata:String}, 'RawBLOB');
        INSERT INTO FUNCTION file({metadata:String}, 'RawBLOB') SELECT * FROM file({copy:String}, 'RawBLOB')"
done
grep -c 'ST_PointFromWKB(wkb).*LCASE(s)' "${dir}/backup/metadata/default/pts.sql"
grep -c 'ST_PointFromWKB(wkb)' "${dir}/backup/metadata/default/v.sql"

$CLICKHOUSE_LOCAL -q "
    RESTORE TABLE pts, TABLE v FROM File('${dir}/backup/') FORMAT Null;
    SELECT id, p, l FROM pts;
    SELECT id, q FROM v" "${local_args[@]}"

# Without an alias the column of the view or the projection is named after the old function name, which the restored `SELECT`
# no longer produces, also when the column comes from a subquery or a matcher. A column of a projection keeps that name
# even with an alias. A call renamed to or from the name of a lambda or of a lambda argument would call another function.
for table in mv mv_nested mv_apply mv_lambda mv_lambda_arg pts_proj pts_proj_key pts_proj_alias pts_proj_with; do
    $CLICKHOUSE_LOCAL -q "RESTORE TABLE ${table} FROM File('${dir}/backup/') FORMAT Null" "${local_args[@]}" 2>&1 \
        | grep -o -m1 'CANNOT_RESTORE_TABLE'
done

rm -rf "${dir:?}"
