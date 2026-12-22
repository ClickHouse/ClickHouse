#!/usr/bin/env bash

# A coordinator dispatches the tasks of a distributed query to a worker by POSTing a serialized batch to
# the worker's `stateless_worker/<endpoint>` interserver endpoint (`start_tasks`, `StatelessWorkerClient::sendTaskBatch`),
# and the worker parses the body with `deserializeTaskBatch` before it looks at the query's token. Here the payloads
# are crafted by hand, the way a corrupt or a newer coordinator would send them, to check that each one is refused
# with the documented error code instead of being accepted or taking the worker down.
#
# The wire format is defined by the symmetric `serializeTaskBatch` in
# src/Server/StatelessWorker/StatelessWorkerEndpoint.cpp, and the accepted payload version by
# DBMS_DISTRIBUTED_TASK_SERIALIZATION_VERSION (7),
# DBMS_MIN_DISTRIBUTED_TASK_SERIALIZATION_VERSION_WITH_TASK_BATCHES (5),
# DBMS_MIN_DISTRIBUTED_TASK_SERIALIZATION_VERSION_WITH_WORKER_PAYLOADS (6) and
# DBMS_MIN_DISTRIBUTED_TASK_SERIALIZATION_VERSION_WITH_QUERY_SECRETS (7) in src/Core/ProtocolDefines.h.
#
# Every count and every string length below stays under 128, so each one is a single varuint byte
# (except the two counts spelled out in their cases), and a binary string is its length followed by its bytes: "\0000" is therefore the empty string.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# version 5, initial_query_id, no exchanges, no settings changes, one stage (name, plan) with one task: task_id,
# parameters, input and output streams
TASK_HEAD="\0005\0000\0000\0000\0001\0000\0000\0001\0000\0000\0000\0000"

# A runtime filter geometry on the wire: four varuints, a Float64, a varuint and a Float64
# (`RuntimeFilterGeometry::write`). This one is deliberately *inside* the bounds of
# `RuntimeFilterGeometry::validateTransported` (64 bloom bytes, 1 hash function, an exact bytes
# limit of 64), so that a descriptor carrying it is refused only by the descriptor checks this test
# is about and never by the geometry check that follows them.
GEOMETRY="\0000\0100\0100\0001"
GEOMETRY+="\0000\0000\0000\0000\0000\0000\0000\0000"
GEOMETRY+="\0000"
GEOMETRY+="\0000\0000\0000\0000\0000\0000\0000\0000"

# POST one payload as a `start_tasks` request and print the name of the error the worker answered with.
# The code comes from the `X-ClickHouse-Exception-Code` response header, so no exception text is read.
function start_tasks()
{
    local case_name="$1"
    local payload="$2"
    local code
    code=$(printf '%b' "$payload" | ${CLICKHOUSE_CURL} -sS -X POST \
        -H 'Content-Type: application/octet-stream' --data-binary @- -D - -o /dev/null \
        "${CLICKHOUSE_URL_INTERSERVER}?endpoint=stateless_worker%2Flocalhost&operation=start_tasks&compress=false&query_id=query_${CLICKHOUSE_DATABASE}_${case_name}&token=token_${CLICKHOUSE_DATABASE}_${case_name}" \
        | tr -d '\r' | awk 'tolower($1) == "x-clickhouse-exception-code:" { print $2 }')
    echo -n "${case_name} "
    ${CLICKHOUSE_CLIENT} --query "SELECT errorCodeToName(${code:-0})"
}

# A payload from a coordinator that is newer than this worker: version 8 is past the last version
# the worker knows how to read, so nothing after the version byte is even parsed.
start_tasks "unsupported_version" "\0010"

# A payload of a version before batches: version 4 carried one task per request.
start_tasks "version_without_batches" "\0004"

# An exchange whose kind is neither Persisted (1) nor Streaming (2).
start_tasks "unknown_exchange_kind" "\0005\0000\0001\0001\0145\0007"

# One exchange stream source whose body ends right after its host, so its port is missing.
start_tasks "truncated_after_stream_source" "${TASK_HEAD}\0001\0001\0163\0001\0150"

# More runtime filter receive descriptors than the worker accepts: 1001 against a limit of 1000.
start_tasks "too_many_filter_descriptors" "${TASK_HEAD}\0000\0351\0007"

# One runtime filter receive descriptor with the filter key "k", the name "f", the key column type
# UInt8 (0x01) and the in-bounds geometry above, while the descriptor count claims two descriptors,
# so the body ends in the middle of the second one. The two cases below differ in a single field,
# the exchange id of the first descriptor, and in nothing else.
DESCRIPTOR_HEAD="${TASK_HEAD}\0000\0002\0001\0153\0001\0146\0001${GEOMETRY}"

# No exchange to receive the filter on: the exchange id is the empty string. The worker must refuse
# the descriptor right there, before it looks at anything else.
start_tasks "filter_descriptor_without_exchange" "${DESCRIPTOR_HEAD}\0000\0000\0000"

# The control for the case above: the same descriptor with the exchange id "e". Nothing is left to
# refuse about it, so the filter key, the duplicate and the geometry checks all pass and the worker
# reads on into the truncated second descriptor. A worker that stopped refusing an empty exchange id
# would answer this for both cases, which makes the two answers differ only because of that check.
start_tasks "filter_descriptor_with_exchange_truncated" "${DESCRIPTOR_HEAD}\0001\0145\0000\0000"

# From version 6, the worker payloads of a stage follow its tasks: a count, then for each payload a name and its blobs.
# This is the task of TASK_HEAD at version 6, with no stream sources and no runtime filter descriptors, so the payloads
# of its stage come next.
BATCH="\0006${TASK_HEAD:5}\0000\0000"

# Two payloads named "p", each without blobs. A step finds its payload by name, so the second would be ignored.
start_tasks "duplicate_worker_payload_name" "${BATCH}\0002\0001\0160\0000\0001\0160\0000"

# One payload named "p" that claims 10000001 blobs (a four-byte varuint), one more than a batch may hold. The
# worker refuses the count before it reads a blob.
start_tasks "too_many_worker_payload_blobs" "${BATCH}\0001\0001\0160\0201\0255\0342\0004"

# From version 7, the values that the messages of the query hide follow the settings changes: a count, then the values.
# Version 7, an empty initial query id, no exchanges, no settings changes, one value "a" and no stages. The batch is
# read whole, and the worker then answers without an error code because the query is not open on it: the control for
# the case below.
start_tasks "query_secrets_accepted" "\0007\0000\0000\0000\0001\0001\0141\0000"

# 100001 values (a three-byte varuint), one more than a batch may hold. The worker refuses the count before it reads a value.
start_tasks "too_many_query_secrets" "\0007\0000\0000\0000\0241\0215\0006"
