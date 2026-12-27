#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: polyglot requires Rust build, and the AI agent of the client is not compiled in the fast test build.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

python3 "$CUR_DIR"/06413_client_ai_recent_queries_polyglot_insert_values.python
