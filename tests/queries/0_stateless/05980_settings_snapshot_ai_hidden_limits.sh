#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the AI client is not compiled in the fast test build.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
set -e

user="user_${CLICKHOUSE_DATABASE}"
profile="profile_${CLICKHOUSE_DATABASE}"
cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}; DROP SETTINGS PROFILE IF EXISTS ${profile}"
}
trap cleanup EXIT
cleanup

$CLICKHOUSE_CLIENT -q "CREATE SETTINGS PROFILE ${profile} SETTINGS max_execution_time = 20.5, max_execution_time_leaf = 19.5, max_memory_usage = 1000000000, max_memory_usage_for_user = 2000000000"
$CLICKHOUSE_CLIENT -q "CREATE USER ${user} SETTINGS PROFILE '${profile}'"
$CLICKHOUSE_CLIENT -q "GRANT SELECT, SHOW ON *.* TO ${user}"

# Reuse the local mock provider and terminal driver. Hidden server limits force
# `ClientBase::runQueryForAI` to update its copied `Settings` through setters.
CLICKHOUSE_AI_TEST_USER="${user}" python3 - "$CUR_DIR/05395_client_ai_readonly_sandbox_keeps_hidden_profile_limits.python" "$CUR_DIR/05980_settings_snapshot_ai_hidden_limits.sh" <<'PYCODE'
import importlib.machinery
import importlib.util
import os
import sys

loader = importlib.machinery.SourceFileLoader("hidden_limits", sys.argv[1])
spec = importlib.util.spec_from_loader(loader.name, loader)
module = importlib.util.module_from_spec(spec)
loader.exec_module(module)
module.__file__ = sys.argv[2]
module.DEBUG_LOG = os.path.join(os.environ["CLICKHOUSE_TMP"], os.path.basename(module.__file__) + ".debuglog")
query = (
    "SELECT getSetting('max_execution_time'), getSetting('max_execution_time_leaf'), "
    "getSetting('max_memory_usage'), getSetting('max_memory_usage_for_user') FROM numbers(1)"
)
module.CASES = [
    ("readonly_query", "run_readonly_query", {"query": query}, "20.5\t19.5\t1000000000\t2000000000"),
]
module.main()
PYCODE

# The server profile still carries all original limits after the AI session ends.
$CLICKHOUSE_CLIENT --user "${user}" -q "SELECT getSetting('max_execution_time'), getSetting('max_execution_time_leaf'), getSetting('max_memory_usage'), getSetting('max_memory_usage_for_user')"
