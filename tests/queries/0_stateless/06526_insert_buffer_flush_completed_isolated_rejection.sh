#!/usr/bin/env bash

# Two completed queries leave their rows in one `Buffer`, and a materialized view hidden behind the buffer
# was accepted by the `Too many parts` check of the first query and rejected by the isolated check of the
# second one (its errors are ignored there, so the second query succeeded through its direct branch).
# A flush of the buffer writes the rows of both queries at once, borrowing the decision of the first query:
# the hidden view must still observe the rejection made for the second one and not write.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

STRICT="u_strict_${CLICKHOUSE_DATABASE}"
LOOSE="u_loose_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --async_insert=0 --send_logs_level=error --multiquery "
DROP USER IF EXISTS ${STRICT}, ${LOOSE};
CREATE USER ${STRICT} IDENTIFIED WITH no_password SETTINGS parts_to_throw_insert = 1;
CREATE USER ${LOOSE} IDENTIFIED WITH no_password SETTINGS materialized_views_ignore_errors = 1;

CREATE TABLE dst (n UInt64) ENGINE = MergeTree ORDER BY n SETTINGS parts_to_throw_insert = 1000;
SYSTEM STOP MERGES dst;
CREATE TABLE hidden (n UInt64) ENGINE = Null;
CREATE TABLE deeper (n UInt64) ENGINE = Null;
CREATE TABLE alias ENGINE = Alias('deeper');
CREATE TABLE buf (n UInt64) ENGINE = Buffer(${CLICKHOUSE_DATABASE}, hidden, 1, 1000000, 1000000, 1000000, 1000000, 1000000, 1000000);
CREATE TABLE src (n UInt64) ENGINE = Null;

GRANT SELECT ON ${CLICKHOUSE_DATABASE}.deeper TO ${STRICT};
GRANT INSERT ON ${CLICKHOUSE_DATABASE}.dst TO ${STRICT};
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.hidden TO ${LOOSE};
GRANT INSERT ON ${CLICKHOUSE_DATABASE}.alias TO ${LOOSE};
GRANT INSERT ON ${CLICKHOUSE_DATABASE}.deeper TO ${LOOSE};

CREATE MATERIALIZED VIEW hidden_view TO dst DEFINER = ${STRICT} SQL SECURITY DEFINER AS SELECT n + 1000 AS n FROM deeper;
CREATE MATERIALIZED VIEW deeper_view TO alias DEFINER = ${LOOSE} SQL SECURITY DEFINER AS SELECT n FROM hidden;
CREATE MATERIALIZED VIEW mv_direct TO dst AS SELECT n FROM src;
CREATE MATERIALIZED VIEW mv_buffer TO buf AS SELECT n FROM src;

INSERT INTO src VALUES (1);
INSERT INTO src VALUES (2);
OPTIMIZE TABLE buf;
SELECT groupArray(n) FROM (SELECT n FROM dst ORDER BY n);
"

${CLICKHOUSE_CLIENT} --multiquery "DROP TABLE hidden_view SYNC; DROP TABLE deeper_view SYNC; DROP TABLE mv_direct; DROP TABLE mv_buffer; DROP TABLE src; DROP TABLE buf; DROP TABLE alias; DROP TABLE deeper; DROP TABLE hidden; DROP TABLE dst; DROP USER IF EXISTS ${STRICT}, ${LOOSE}"
