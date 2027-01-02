#!/usr/bin/env bash
# Tags: no-darwin
# Tag no-darwin: the server cannot keep databases differing only in case on a case-insensitive filesystem.
# `--dump-schema-dir` refuses databases whose files would collide on a case-insensitive filesystem.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./04836_client_dump_schema.lib
. "$CUR_DIR"/04836_client_dump_schema.lib
exec < /dev/null

run "CREATE DATABASE ${D}_X; CREATE DATABASE ${D}_x"
error $CLICKHOUSE_CLIENT --dump-schema="${D}_X,${D}_x" --dump-schema-dir="$WORK/dir"
drop "${D}_X" "${D}_x"
rm -rf "$WORK"
