#!/usr/bin/env bash
# Tags: no-darwin
# Tag no-darwin: macOS has no /dev/full, which is how the test makes a write fail.

# clickhouse-local must still answer a query when it cannot write its own log.
# writeRetry() (src/Common/IO.cpp) is the write loop behind every such report:
# "A failure to write is ignored: the server must start when its stderr is
# closed or full, too." (src/Loggers/Loggers.cpp:171). The log channel ignores
# write errors the same way (src/Loggers/OwnSplitChannel.cpp:790), and reports
# them with a string literal, for which the documented size argument is
# "len of @data or 0 to use strlen()" (src/Common/IO.h:11).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

LOG="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.log"

# The startup report "Logging trace to <path>" goes to a stderr that is always
# full, so the write fails outright and writeRetry returns false.
${CLICKHOUSE_LOCAL} --logger.log="${LOG}" --logger.level=trace --query "SELECT 1 + 1" 2>/dev/full
echo "exit code: $?"

# Here the log file itself can never be written. Every message makes the
# channel report the failure, and the report is passed as a string literal, so
# writeRetry has to take its length from strlen().
${CLICKHOUSE_LOCAL} --logger.log=/dev/full --logger.level=trace --query "SELECT sum(number) FROM numbers(10)" 2>/dev/null
echo "exit code: $?"

rm -f "${LOG}"
