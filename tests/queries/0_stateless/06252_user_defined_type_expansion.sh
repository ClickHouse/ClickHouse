#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

columns="a Bounded, b Bounded, c Bounded, d Bounded, e Bounded, f Bounded, g Bounded, h Bounded"
${CLICKHOUSE_LOCAL} --multiquery <<SQL
    CREATE TYPE Bounded AS Int64 CHECK VALUE > 0 CHECK VALUE < 100;
    SET max_expanded_ast_elements = 64;
    CREATE TABLE small (a Bounded) ENGINE = Memory;
    CREATE TABLE wide (${columns}) ENGINE = Memory; -- { serverError TOO_BIG_AST }
    EXISTS TABLE wide;

    SET max_expanded_ast_elements = 256;
    CREATE TABLE wide (${columns}) ENGINE = Memory;
    INSERT INTO wide VALUES (1, 2, 3, 4, 5, 6, 7, 100); -- { serverError VIOLATED_CONSTRAINT }
    INSERT INTO wide VALUES (1, 2, 3, 4, 5, 6, 7, 99);
    SELECT a, h FROM wide;
SQL
