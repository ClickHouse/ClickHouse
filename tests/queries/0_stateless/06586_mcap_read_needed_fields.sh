#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs S3 and the Protobuf library

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="$CUR_DIR/data_mcap"
TMP_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_mcap"
trap 'rm -rf "$TMP_DIR"' EXIT
python3 "$CUR_DIR/data_mcap/generate.py" "$TMP_DIR"

echo "=== the fields after the needed one are damaged, so they are not read ==="
FILE="$TMP_DIR/messages/damaged_message.mcap"
for topic in "" "/damaged"; do
    $CLICKHOUSE_LOCAL -q "
        SELECT message.x FROM file('$FILE', MCAP) SETTINGS input_format_mcap_topic = '$topic';
        SELECT count() FROM file('$FILE', MCAP) WHERE message.x = 1 SETTINGS input_format_mcap_topic = '$topic';
        SELECT message.x, message.y FROM file('$FILE', MCAP) SETTINGS input_format_mcap_topic = '$topic'; -- { serverError INCORRECT_DATA }
        SELECT message.x, message FROM file('$FILE', MCAP) SETTINGS input_format_mcap_topic = '$topic'; -- { serverError INCORRECT_DATA }"
done
$CLICKHOUSE_LOCAL -q "
    SELECT message.^x, message.x.:Int32 FROM file('$FILE', MCAP);
    SELECT message.x FROM file('$FILE', MCAP, 'message JSON(x Int64)');
    SELECT message.x FROM file('$FILE', MCAP) WHERE message IS NOT NULL; -- { serverError INCORRECT_DATA }"

echo "=== S3 and URL ==="
S3_FILE="s3(s3_conn, filename = '${CLICKHOUSE_TEST_UNIQUE_NAME}.mcap', format = 'RawBLOB')"
$CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION $S3_FILE SETTINGS s3_truncate_on_insert = 1 FORMAT RawBLOB" < "$FILE"
HEX=$(xxd -p "$FILE" | tr -d '\n')
for source in "${S3_FILE/RawBLOB/MCAP}" "url('${CLICKHOUSE_URL}&query=SELECT+unhex(%27$HEX%27)+FORMAT+RawBLOB', MCAP)"; do
    for topic in "" "/damaged"; do
        $CLICKHOUSE_CLIENT -q "
            SELECT message.x FROM $source SETTINGS input_format_mcap_topic = '$topic';
            SELECT message.x, message.y FROM $source SETTINGS input_format_mcap_topic = '$topic'; -- { serverError INCORRECT_DATA }"
    done
done

# A path has the same value when the whole message is read.
function check()
{
    local file=$1
    local topic=$2
    shift 2
    echo "--- $topic ---"
    for path in "$@"; do
        echo "
            SELECT '$path', needed.values, needed.values = whole.values
            FROM (SELECT groupArray(toString(message.$path)) AS values FROM file('$file', MCAP) WHERE topic = '$topic') AS needed,
                (SELECT groupArray(toString(m.$path)) AS values FROM (SELECT materialize(message) AS m FROM file('$file', MCAP) WHERE topic = '$topic')) AS whole
            FORMAT TSVRaw;"
    done | $CLICKHOUSE_LOCAL --session_timezone UTC --max_threads 1
}

echo "=== ROS 2 ==="
check "$DATA_DIR/ros2.mcap" "/sample" "header.stamp" "header.stamp.sec" "^header" "@header" "points[].y" "points" "name.x"
check "$TMP_DIR/messages/field_null.mcap" "/fields" "part.null" "part.x" "^part" "parts[].null" "id"

echo "=== Protobuf ==="
check "$TMP_DIR/messages/protobuf.mcap" "/state" "stamp" "stamp.seconds" "pose.x" "^pose" "poses[].x" "named.a.x" "named" "^named" "^numbers" "node.name" "node.child.name" "level"
check "$TMP_DIR/messages/protobuf_field_null.mcap" "/fields" "part.null" "part.x" "id"
