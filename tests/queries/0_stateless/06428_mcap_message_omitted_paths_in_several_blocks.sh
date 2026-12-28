#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# 100 messages of ROS 2 with an array of 20000 bytes, which is too long for the type JSON. They take several blocks.
RECORDING="concat(
    unhex('894d434150300d0a010d000000000000000000000005000000726570726f032600000000000000010003000000702f4d07000000726f73326d73670e00000075696e74385b5d20696d6167650a04150000000000000001000100020000002f780300000063647200000000'),
    repeat(concat(unhex('053e4e0000000000000100000000000000000000000000000000000000000000010000204e0000'), repeat('a', 20000)), 100),
    unhex('0f0400000000000000000000000214000000000000000000000000000000000000000000000000000000894d434150300d0a'))"

$CLICKHOUSE_LOCAL -q "
SELECT '=== only the paths ===';
SELECT count(), groupUniqArray(message_omitted_paths) FROM format(MCAP, 'message_omitted_paths Array(String)', $RECORDING);

SELECT '=== only the messages ===';
SELECT count(), groupUniqArray(message) FROM format(MCAP, 'message String', $RECORDING);

SELECT '=== the paths and a field ===';
SELECT count(), groupUniqArray(message_omitted_paths), sum(length(message.image))
FROM format(MCAP, 'message_omitted_paths Array(String), message Tuple(image Array(UInt8))', $RECORDING);"
