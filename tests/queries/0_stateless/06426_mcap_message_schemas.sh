#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FILE="$CUR_DIR/data_mcap/schemas.mcap"

$CLICKHOUSE_LOCAL --print_pretty_type_names 0 -q "
SELECT '=== a ROS 2 schema that has each definition twice ===';
SELECT toTypeName(message), message FROM file('$FILE', MCAP) SETTINGS input_format_mcap_topic = '/repeated';
SELECT message FROM file('$FILE', MCAP) WHERE topic = '/repeated';

SELECT '=== a ROS 2 schema with an array whose elements take no bytes ===';
SELECT message FROM file('$FILE', MCAP) WHERE topic = '/no_bytes'; -- { serverError INCORRECT_DATA }
SELECT message FROM file('$FILE', MCAP, 'message Tuple(values Array(Tuple(x Array(UInt8))))') SETTINGS input_format_mcap_topic = '/no_bytes'; -- { serverError INCORRECT_DATA }
"
