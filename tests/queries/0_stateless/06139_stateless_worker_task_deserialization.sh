#!/usr/bin/env bash

# A coordinator dispatches a distributed query fragment by POSTing a serialized task description to
# the worker's `stateless_worker/<endpoint>` interserver endpoint (`StatelessWorkerClient::sendTask`),
# and the worker parses the body with `deserializeTask`. Here the payloads are crafted by hand, the
# way a corrupt or a newer coordinator would send them, to check that each one is refused with the
# documented error code instead of being accepted or taking the worker down.
#
# The wire format is defined by the symmetric `serializeTask` in
# src/Server/StatelessWorker/StatelessWorkerEndpoint.cpp, and the accepted payload versions by
# DBMS_DISTRIBUTED_TASK_SERIALIZATION_VERSION (4) and
# DBMS_MIN_DISTRIBUTED_TASK_SERIALIZATION_VERSION_WITH_RUNTIME_FILTERS (4) in src/Core/ProtocolDefines.h.
#
# Every count and every string length below stays under 128, so each one is a single varuint byte,
# and a binary string is its length followed by its bytes: "\0000" is therefore the empty string.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# version, initial_query_id, task_id, serialized_query_plan, parameters, input and output streams
HEAD_V1="\0001\0000\0000\0000\0000\0000\0000"
HEAD_V4="\0004\0000\0000\0000\0000\0000\0000"

# A runtime filter geometry on the wire: four varuints, a Float64, a varuint and a Float64
# (`RuntimeFilterGeometry::write`). This one is deliberately *inside* the bounds of
# `RuntimeFilterGeometry::validateTransported` (64 bloom bytes, 1 hash function, an exact bytes
# limit of 64), so that a descriptor carrying it is refused only by the descriptor checks this test
# is about and never by the geometry check that follows them.
GEOMETRY="\0000\0100\0100\0001"
GEOMETRY+="\0000\0000\0000\0000\0000\0000\0000\0000"
GEOMETRY+="\0000"
GEOMETRY+="\0000\0000\0000\0000\0000\0000\0000\0000"

# POST one payload as a task start request and print the name of the error the worker answered with.
# The code comes from the `X-ClickHouse-Exception-Code` response header, so no exception text is read.
function start_task()
{
    local case_name="$1"
    local payload="$2"
    local code
    code=$(printf '%b' "$payload" | ${CLICKHOUSE_CURL} -sS -X POST \
        -H 'Content-Type: application/octet-stream' --data-binary @- -D - -o /dev/null \
        "${CLICKHOUSE_URL_INTERSERVER}?endpoint=stateless_worker%2Flocalhost&operation=start&compress=false&task_id=task_${CLICKHOUSE_DATABASE}_${case_name}&temp_path=tmp_${CLICKHOUSE_DATABASE}_${case_name}" \
        | tr -d '\r' | awk 'tolower($1) == "x-clickhouse-exception-code:" { print $2 }')
    echo -n "${case_name} "
    ${CLICKHOUSE_CLIENT} --query "SELECT errorCodeToName(${code:-0})"
}

# A payload from a coordinator that is newer than this worker: version 5 is past the last version
# the worker knows how to read, so nothing after the version byte is even parsed.
start_task "unsupported_version" "\0005"

# An exchange whose kind is neither Persisted (1) nor Streaming (2).
start_task "unknown_exchange_kind" "${HEAD_V1}\0001\0001\0145\0007"

# One exchange stream source in a version 1 payload. Only version 2 and later carry the source's
# port, so the body ends right after its host and the settings block that must follow is missing.
start_task "truncated_after_stream_source" "${HEAD_V1}\0000\0001\0001\0163\0001\0150"

# More runtime filter receive descriptors than the worker accepts: 1001 against a limit of 1000.
start_task "too_many_filter_descriptors" "${HEAD_V4}\0000\0000\0000\0351\0007"

# One runtime filter receive descriptor with the filter key "k", the name "f", the key column type
# UInt8 (0x01) and the in-bounds geometry above, while the descriptor count claims two descriptors,
# so the body ends in the middle of the second one. The two cases below differ in a single field,
# the exchange id of the first descriptor, and in nothing else.
DESCRIPTOR_HEAD="${HEAD_V4}\0000\0000\0000\0002\0001\0153\0001\0146\0001${GEOMETRY}"

# No exchange to receive the filter on: the exchange id is the empty string. The worker must refuse
# the descriptor right there, before it looks at anything else.
start_task "filter_descriptor_without_exchange" "${DESCRIPTOR_HEAD}\0000\0000\0000"

# The control for the case above: the same descriptor with the exchange id "e". Nothing is left to
# refuse about it, so the filter key, the duplicate and the geometry checks all pass and the worker
# reads on into the truncated second descriptor. A worker that stopped refusing an empty exchange id
# would answer this for both cases, which makes the two answers differ only because of that check.
start_task "filter_descriptor_with_exchange_truncated" "${DESCRIPTOR_HEAD}\0001\0145\0000\0000"
# Temporary line to make the flaky check run this test.
