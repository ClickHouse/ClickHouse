#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A projection is computed from all rows of the tables its subqueries read, so a new projection
# definition must not read a table whose rows a row policy hides from the user who defines it.

U="u_${CLICKHOUSE_DATABASE}"
G="g_${CLICKHOUSE_DATABASE}"
P="p_${CLICKHOUSE_DATABASE}"
F="f_${CLICKHOUSE_DATABASE}"
DB="${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -m -q "
    DROP USER IF EXISTS $U, $G;
    DROP FUNCTION IF EXISTS $F;
    CREATE TABLE src (secret String, visible UInt8) ENGINE = MergeTree ORDER BY visible;
    INSERT INTO src VALUES ('HIDDEN_ROW', 0), ('VISIBLE_ROW', 1);
    CREATE TABLE free (secret String, visible UInt8) ENGINE = MergeTree ORDER BY visible;
    INSERT INTO free VALUES ('FREE_ROW', 0);
    CREATE VIEW v_src SQL SECURITY INVOKER AS SELECT secret, visible FROM src;
    CREATE TABLE m_free (secret String, visible UInt8) ENGINE = Merge(currentDatabase(), '^free\$');
    CREATE TABLE t_alter (y UInt64) ENGINE = MergeTree ORDER BY y;
    CREATE TABLE t_admin (y UInt64, PROJECTION p (SELECT y ORDER BY concat((SELECT secret FROM src ORDER BY visible LIMIT 1), toString(y)))) ENGINE = MergeTree ORDER BY y;
    CREATE TABLE src_ids (visible UInt8) ENGINE = MergeTree ORDER BY visible;
    INSERT INTO src_ids VALUES (0), (1);
    CREATE TABLE nogrant (visible UInt8) ENGINE = MergeTree ORDER BY visible;
    INSERT INTO nogrant VALUES (0), (1);
    CREATE TABLE t_alias (y UInt64, a UInt8 ALIAS toUInt8(y) IN src_ids) ENGINE = MergeTree ORDER BY y;
    CREATE TABLE t_ret (y UInt64, a UInt8 ALIAS toUInt8(y % 2), PROJECTION pr (SELECT y, a ORDER BY y)) ENGINE = MergeTree ORDER BY y;
    CREATE FUNCTION $F AS () -> (SELECT secret FROM ${DB}.src ORDER BY visible LIMIT 1);
    CREATE USER $U;
    GRANT SELECT, INSERT, ALTER, CREATE TABLE, SHOW ON ${DB}.* TO $U;
    GRANT TABLE ENGINE ON MergeTree TO $U;
    CREATE USER $G;
    GRANT CREATE TABLE ON ${DB}.* TO $G;
    GRANT SELECT ON ${DB}.free TO $G;
    GRANT SHOW COLUMNS ON ${DB}.nogrant TO $G;
    GRANT TABLE ENGINE ON MergeTree TO $G;
    CREATE ROW POLICY $P ON ${DB}.src FOR SELECT USING visible = 1 TO $U;
    CREATE ROW POLICY $P ON ${DB}.src_ids FOR SELECT USING visible = 1 TO $U;
"

KEY="concat((SELECT secret FROM src ORDER BY visible LIMIT 1), toString(y))"

function as_user()
{
    $CLICKHOUSE_CLIENT --user "$1" -q "$2" 2>&1 | grep -o -m1 ACCESS_DENIED
}

function projections_of()
{
    $CLICKHOUSE_CLIENT -q "SELECT count() FROM system.projections WHERE database = currentDatabase() AND table = '$1'"
}

echo '1. the policy applies to the user'
$CLICKHOUSE_CLIENT --user "$U" -q "SELECT secret FROM src"

echo '2. aggregate key'
as_user "$U" "CREATE TABLE t1 (y UInt64, PROJECTION p (SELECT concat((SELECT secret FROM src ORDER BY visible LIMIT 1), toString(y)) AS k, count() GROUP BY k)) ENGINE = MergeTree ORDER BY y"

echo '3. normal key'
as_user "$U" "CREATE TABLE t2 (y UInt64, PROJECTION p (SELECT y ORDER BY $KEY)) ENGINE = MergeTree ORDER BY y"

echo '4. IN subquery'
as_user "$U" "CREATE TABLE t3 (y UInt64, PROJECTION p (SELECT y, y IN (SELECT visible FROM src WHERE secret = 'HIDDEN_ROW') AS m ORDER BY y)) ENGINE = MergeTree ORDER BY y"

echo '5. INVOKER view'
as_user "$U" "CREATE TABLE t4 (y UInt64, PROJECTION p (SELECT y ORDER BY concat((SELECT secret FROM v_src ORDER BY visible LIMIT 1), toString(y)))) ENGINE = MergeTree ORDER BY y"

echo '6. SQL UDF'
as_user "$U" "CREATE TABLE t5 (y UInt64, PROJECTION p (SELECT y ORDER BY concat($F(), toString(y)))) ENGINE = MergeTree ORDER BY y"

echo '7. ALTER ADD PROJECTION'
as_user "$U" "ALTER TABLE t_alter ADD PROJECTION p (SELECT y ORDER BY $KEY)"

echo '8. CREATE AS a table with such a projection'
as_user "$U" "CREATE TABLE t_copy AS t_admin"

echo '9. a Merge table is refused even when its tables have no policy'
as_user "$U" "CREATE TABLE t6 (y UInt64, PROJECTION p (SELECT y ORDER BY concat((SELECT secret FROM m_free ORDER BY visible LIMIT 1), toString(y)))) ENGINE = MergeTree ORDER BY y"

echo '10. a table without a policy is accepted'
as_user "$U" "CREATE TABLE t_free (y UInt64, PROJECTION p (SELECT y ORDER BY concat((SELECT secret FROM free ORDER BY visible LIMIT 1), toString(y)))) ENGINE = MergeTree ORDER BY y"
$CLICKHOUSE_CLIENT -q "SELECT toString(sorting_key) LIKE '%FREE_ROW%' FROM system.projections WHERE database = currentDatabase() AND table = 't_free'"

echo '11. a subquery without FROM is accepted'
as_user "$U" "CREATE TABLE t_const (y UInt64, PROJECTION p (SELECT y ORDER BY y + (SELECT 1))) ENGINE = MergeTree ORDER BY y"
projections_of t_const

echo '12. ALTER ADD PROJECTION over a table without a policy is accepted'
as_user "$U" "ALTER TABLE t_alter ADD PROJECTION p_free (SELECT y ORDER BY concat((SELECT secret FROM free ORDER BY visible LIMIT 1), toString(y)))"
projections_of t_alter

echo '13. an ALIAS column that reads a table with a policy'
as_user "$U" "ALTER TABLE t_alias ADD PROJECTION pa (SELECT y, a ORDER BY y)"

echo '14. projection index basic'
as_user "$U" "CREATE TABLE t_idx (y UInt64, PROJECTION p INDEX $KEY TYPE basic) ENGINE = MergeTree ORDER BY y"

echo '15. projection index commit_order'
as_user "$U" "CREATE TABLE t_co (y UInt64, PROJECTION p INDEX y, $KEY TYPE commit_order) ENGINE = MergeTree ORDER BY y SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, allow_commit_order_projection = 1"

echo '16. a WITH alias of a subquery'
as_user "$U" "CREATE TABLE t7 (y UInt64, PROJECTION p (WITH (SELECT secret FROM src ORDER BY visible LIMIT 1) AS s SELECT y ORDER BY concat(s, toString(y)))) ENGINE = MergeTree ORDER BY y"

echo '17. MODIFY PROJECTION changes only the settings and is accepted'
as_user "$U" "ALTER TABLE t_admin MODIFY PROJECTION p (SELECT y ORDER BY $KEY) WITH SETTINGS (index_granularity = 128)"
$CLICKHOUSE_CLIENT -q "SELECT create_table_query LIKE '%index_granularity = 128%' FROM system.tables WHERE database = currentDatabase() AND name = 't_admin'"

echo '18. an ALIAS change that makes an existing projection read a table with a policy'
as_user "$U" "ALTER TABLE t_ret MODIFY COLUMN a UInt8 ALIAS toUInt8(y) IN src_ids"

echo '19. an ALIAS change that reads no table is accepted'
as_user "$U" "ALTER TABLE t_ret MODIFY COLUMN a UInt8 ALIAS toUInt8(y % 3)"
$CLICKHOUSE_CLIENT -q "SELECT default_expression FROM system.columns WHERE database = currentDatabase() AND table = 't_ret' AND name = 'a'"

echo '20. the tables a projection reads need SELECT, not only SHOW COLUMNS'
as_user "$G" "CREATE TABLE t_g (y UInt64, PROJECTION p (SELECT y, toUInt8(y) IN (SELECT visible FROM nogrant) AS m ORDER BY y)) ENGINE = MergeTree ORDER BY y"

echo '21. the same over a table with SELECT is accepted'
as_user "$G" "CREATE TABLE t_g_free (y UInt64, PROJECTION p (SELECT y, toUInt8(y) IN (SELECT visible FROM free) AS m ORDER BY y)) ENGINE = MergeTree ORDER BY y"
projections_of t_g_free

$CLICKHOUSE_CLIENT -m -q "
    DROP ROW POLICY $P ON ${DB}.src, ${DB}.src_ids;
    DROP USER $U, $G;
    DROP FUNCTION $F;
"
