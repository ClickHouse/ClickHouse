#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# A change of a default is checked against the defaults that the projections compute from. Only the columns whose defaults can
# read the changed column are analyzed, or such an `ALTER` of a table with thousands of columns takes minutes.

COLUMNS_COUNT=1500
defaults=$(seq 1 $COLUMNS_COUNT | sed 's/.*/c& UInt64 DEFAULT id + 1/' | paste -sd, -)
projected=$(seq 1 $COLUMNS_COUNT | sed 's/.*/c&/' | paste -sd, -)

${CLICKHOUSE_CLIENT} -q "
    DROP TABLE IF EXISTS t_projection_default_many;
    CREATE TABLE t_projection_default_many
    (
        id UInt64,
        $defaults,
        base UInt64 DEFAULT 1,
        middle UInt64 ALIAS base + 1,
        last UInt64 DEFAULT middle * 2,
        other UInt64 DEFAULT 1,
        PROJECTION p (SELECT id, last, $projected ORDER BY id)
    )
    ENGINE = MergeTree ORDER BY id;
"

echo '--- a column that the projection does not compute from'
${CLICKHOUSE_CLIENT} -q "
    ALTER TABLE t_projection_default_many MODIFY COLUMN other UInt64 DEFAULT 2;
    SELECT default_expression FROM system.columns WHERE database = currentDatabase() AND table = 't_projection_default_many' AND name = 'other';
"

echo '--- a column that it reads through the defaults of other columns'
${CLICKHOUSE_CLIENT} -q "
    ALTER TABLE t_projection_default_many MODIFY COLUMN base UInt64 DEFAULT 2; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
    SELECT default_expression FROM system.columns WHERE database = currentDatabase() AND table = 't_projection_default_many' AND name = 'base';
    DROP TABLE t_projection_default_many;
"

echo '--- other ways to name a column: a subcolumn, a quoted name with a dot, a member of a Nested table'
${CLICKHOUSE_CLIENT} -q "
    DROP TABLE IF EXISTS t_projection_default_names;
    CREATE TABLE t_projection_default_names
    (
        id UInt64,
        tup Tuple(v Tuple(w UInt64)) DEFAULT tuple(tuple(1)),
        \`n.a\` Array(UInt64) DEFAULT [1],
        \`n.b.c\` Array(UInt64) DEFAULT [2],
        r_tup UInt64 DEFAULT tup.v.w,
        r_member UInt64 DEFAULT \`n.a\`[1],
        r_dots UInt64 DEFAULT n.b.c[1],
        other UInt64 DEFAULT 1,
        PROJECTION p (SELECT id, r_tup, r_member, r_dots ORDER BY id),
        PROJECTION q (SELECT r_dots, r_tup, id ORDER BY r_dots)
    )
    ENGINE = MergeTree ORDER BY id;
    ALTER TABLE t_projection_default_names MODIFY COLUMN other UInt64 DEFAULT 2;
    ALTER TABLE t_projection_default_names MODIFY COLUMN tup Tuple(v Tuple(w UInt64)) DEFAULT tuple(tuple(2)); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
    ALTER TABLE t_projection_default_names MODIFY COLUMN \`n.a\` Array(UInt64) DEFAULT [3]; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
    ALTER TABLE t_projection_default_names MODIFY COLUMN \`n.b.c\` Array(UInt64) DEFAULT [3]; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
    SELECT name, default_expression FROM system.columns WHERE database = currentDatabase() AND table = 't_projection_default_names' AND name IN ('tup', 'n.a', 'n.b.c', 'other') ORDER BY name;
    DROP TABLE t_projection_default_names;
"
