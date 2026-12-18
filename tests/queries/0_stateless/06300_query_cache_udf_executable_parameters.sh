#!/usr/bin/env bash
# A query that calls an executable user-defined function with parameters can use the query cache.
# Before a result is stored, the query cache asks whether every function of the query is deterministic.
# That question is asked by the name of the function only, so it must not fail because the function needs parameters.
#
# `test_function_parameter` and `test_function_parameter_deterministic` are defined in `tests/config/test_function.xml`.
# Both return the argument plus the parameter; only the second one is declared deterministic.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Runs the query with the query cache: scenario `$1`, function `$2`, extra settings `$3` (may be empty).
# Prints the rows, or only the name of the error, and then the number of entries the query left in the query cache.
# Each scenario has a tag of its own, so it counts only its own entries and nothing has to be cleared.
function run_with_cache()
{
    local name="$1"
    local function_name="$2"
    local extra_settings="$3"
    local tag="${CLICKHOUSE_DATABASE}_${name}"

    echo "-- ${name}"
    ${CLICKHOUSE_CLIENT} --query "
        SELECT ${function_name}(1)(number) FROM numbers(2)
        SETTINGS use_query_cache = 1, query_cache_tag = '${tag}'${extra_settings:+, ${extra_settings}}" 2>&1 \
        | grep -o -E '^[0-9]+$|\([A-Z_]{4,}\)' | tr -d '()'
    echo "entries: $(${CLICKHOUSE_CLIENT} --query "SELECT count() FROM system.query_cache WHERE tag = '${tag}'")"
}

# The function really takes a parameter: 0 + 1 and 1 + 1.
echo "-- without cache"
${CLICKHOUSE_CLIENT} --query "SELECT test_function_parameter(1)(number) FROM numbers(2)"

# The function is not declared deterministic, and by default such a query is refused. Nothing is stored.
run_with_cache "throw" "test_function_parameter" ""

# The same function, but the setting allows to store the result.
run_with_cache "save" "test_function_parameter" "query_cache_nondeterministic_function_handling = 'save'"

# The same function, the query runs and its result is not stored.
run_with_cache "ignore" "test_function_parameter" "query_cache_nondeterministic_function_handling = 'ignore'"

# The function is declared deterministic, so the result is stored with the default settings.
run_with_cache "deterministic" "test_function_parameter_deterministic" ""
