#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

UUID=$(${CLICKHOUSE_CLIENT} --query "SELECT generateUUIDv4()")

${CLICKHOUSE_CLIENT} --multiquery <<EOF
-- A skip index over an ALIAS column that expands to IN <table> is accepted only for a definition loaded
-- from before that check existed (here: a full ATTACH TABLE). It must not spread to new definitions:
-- neither to a table copied with CREATE TABLE ... AS, nor through an ALTER that changes the expanded
-- expression of the index.

DROP TABLE IF EXISTS t_legacy_copy;
DROP TABLE IF EXISTS t_legacy;
DROP TABLE IF EXISTS t_legacy_keys_set;
DROP TABLE IF EXISTS t_legacy_keys_mt;

CREATE TABLE t_legacy_keys_set (p UInt8) ENGINE = Set;
INSERT INTO t_legacy_keys_set VALUES (1);
CREATE TABLE t_legacy_keys_mt (p UInt8) ENGINE = MergeTree ORDER BY p;
INSERT INTO t_legacy_keys_mt VALUES (2);

ATTACH TABLE t_legacy UUID '$UUID' (p UInt8, flag UInt8 ALIAS p IN t_legacy_keys_set, INDEX i flag TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY p;

CREATE TABLE t_legacy_copy AS t_legacy; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_legacy_copy CLONE AS t_legacy; -- { serverError BAD_ARGUMENTS }

ALTER TABLE t_legacy MODIFY COLUMN flag UInt8 ALIAS p IN t_legacy_keys_mt; -- { serverError BAD_ARGUMENTS }

INSERT INTO t_legacy VALUES (1), (2);
SELECT p, flag FROM t_legacy ORDER BY p;

DROP TABLE t_legacy;
DROP TABLE t_legacy_keys_set;
DROP TABLE t_legacy_keys_mt;
EOF
