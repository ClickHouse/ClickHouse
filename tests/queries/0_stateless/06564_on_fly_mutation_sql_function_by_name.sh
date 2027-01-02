#!/usr/bin/env bash
# Tags: no-shared-catalog
# no-shared-catalog: STOP MERGES will only stop them on the current replica, the second one will
# continue to merge and can materialize the mutation this test needs to stay pending

# A SQL function passed by name stays a name in the stored command and in the definition of an ALIAS column.
# An on-fly read must still see the columns and the tables that the body of the function reads.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

plus_c="plus_c_${CLICKHOUSE_DATABASE}"
plus_c_nested="plus_c_nested_${CLICKHOUSE_DATABASE}"
plus_src="plus_src_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
CREATE FUNCTION ${plus_c} AS x -> x + c;
CREATE FUNCTION ${plus_c_nested} AS x -> ${plus_c}(x) + 1;

CREATE TABLE src (c UInt64) ENGINE = MergeTree ORDER BY c;
INSERT INTO src VALUES (7);
CREATE FUNCTION ${plus_src} AS x -> x + (SELECT max(c) FROM ${CLICKHOUSE_DATABASE}.src);

CREATE TABLE t
(
    c UInt64, al Array(UInt64) ALIAS arrayMap(${plus_c}, [0]), al_src Array(UInt64) ALIAS arrayMap(${plus_src}, [0]),
    b1 Array(UInt64), b2 Array(UInt64), b3 Array(UInt64), b4 Array(UInt64), b5 Array(UInt64)
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t (c) VALUES (1);
SYSTEM STOP MERGES t;

SET mutations_sync = 0, alter_sync = 0, apply_mutations_on_fly = 1;
ALTER TABLE t UPDATE c = 10 WHERE 1;
ALTER TABLE t UPDATE
    b1 = al, b2 = arrayMap(${plus_c}, [0]), b3 = arrayMap(${plus_c_nested}, [0]),
    b4 = al_src, b5 = arrayMap(${plus_src}, [0])
WHERE 1;

SELECT b1 FROM t;
SELECT b2 FROM t;
SELECT b3 FROM t;
SELECT b4 FROM t; -- { serverError BAD_ARGUMENTS }
SELECT b5 FROM t; -- { serverError BAD_ARGUMENTS }

SYSTEM START MERGES t;
ALTER TABLE t UPDATE c = c WHERE 1 SETTINGS mutations_sync = 2;
SELECT b1, b2, b3, b4, b5 FROM t;

DROP TABLE t;
DROP TABLE src;
DROP FUNCTION ${plus_c_nested};
DROP FUNCTION ${plus_c};
DROP FUNCTION ${plus_src};
"
