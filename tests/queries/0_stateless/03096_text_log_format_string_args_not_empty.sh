#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

query_id=$(random_str 12)
$CLICKHOUSE_CLIENT -m --query_id ${query_id}_1 --query "select unknown_identifier; -- { serverError UNKNOWN_IDENTIFIER }"
$CLICKHOUSE_CLIENT -m --query_id ${query_id}_2 --query "select conut(); -- { serverError UNKNOWN_FUNCTION }"

$CLICKHOUSE_CLIENT -m -q "
system flush logs text_log;

SET max_rows_to_read = 0; -- system.text_log can be really big
SET max_threads = 0; -- override random settings, scanning text_log with 1 thread under TSan is too slow


select count() > 0 from system.text_log where event_date >= yesterday() AND event_time >= now() - 600 and level = 'Error' and message_format_string = 'Unknown {}{} identifier {}{}. In scope {}' and value1 = 'expression' and value3 = '\`unknown_identifier\`' and value5 = 'SELECT unknown_identifier' and query_id = '${query_id}_1';

select count() > 0 from system.text_log where event_date >= yesterday() AND event_time >= now() - 600 and level = 'Error' and message_format_string = 'Function with name {} does not exist{}. In scope {}' and value1 = '\`conut\`' and value2 != '' and value3 = 'SELECT conut()' and query_id = '${query_id}_2';
"

# The columns not checked above, on the first row. The hostname can have a suffix after the FQDN.
$CLICKHOUSE_CLIENT -m -q "
SET max_rows_to_read = 0;
SET max_threads = 0;

select min(startsWith(hostname, FQDN()) and clickhouse_version = version() and revision = revision()
    and system_processor = (select value from system.build_options where name = 'SYSTEM_PROCESSOR')
    and event_date = toDate(event_time, serverTimezone()) and toStartOfSecond(event_time_microseconds) = event_time
    and thread_name != '' and thread_id != 0 and logger_name != '' and message like '%unknown_identifier%'
    and source_file like '%.cpp%' and source_line != 0)
from system.text_log where event_date >= yesterday() AND event_time >= now() - 600 and level = 'Error' and message_format_string = 'Unknown {}{} identifier {}{}. In scope {}' and query_id = '${query_id}_1';
"
