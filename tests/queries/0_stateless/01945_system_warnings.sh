#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

build_type=`${CLICKHOUSE_CLIENT} -q "SELECT value FROM system.build_options WHERE name='BUILD_TYPE'"`

if [[ $build_type == "Debug" ]]; then
    ${CLICKHOUSE_CLIENT} -q "SELECT message FROM system.warnings WHERE message LIKE '%built in debug mode%'"
else
    echo "ClickHouse was built in debug mode. It will work slowly."
fi

${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.warnings WHERE message LIKE '%Obsolete setting%'"
${CLICKHOUSE_CLIENT} -q "SELECT message FROM system.warnings WHERE message LIKE '%Obsolete setting%' SETTINGS multiple_joins_rewriter_version = 42"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.warnings WHERE message LIKE '%Obsolete setting%' SETTINGS cloud_mode = 1, multiple_joins_rewriter_version = 42"

# Avoid duplicated warnings
${CLICKHOUSE_CLIENT} -q "SELECT count() = countDistinct(message) FROM system.warnings"

# Avoid too many warnings, especially in CI. The bound includes the warning about the
# passwordless `default` user of the test configuration, which listens on all addresses.
# The warnings about the limits from `max_num_to_warn.xml` are not counted: the limits are tiny in CI,
# so most of these warnings are always present, and the remaining ones (for example, about the number of
# attached dictionaries) appear and disappear depending on the tests that run concurrently.
${CLICKHOUSE_CLIENT} -q "SELECT count() < 11 FROM system.warnings WHERE message NOT LIKE '%exceeds the warning limit%'"

