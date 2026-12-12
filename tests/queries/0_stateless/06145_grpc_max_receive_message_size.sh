#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: In fasttest, ENABLE_LIBRARIES=0, so the grpc library is not built

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The default `grpc.max_receive_message_size` is 16 MiB. The credentials are inside the first `QueryInfo`,
# so the limit bounds the memory of a client before authentication. A larger message is rejected by its
# declared size, and a compressed one when its decompression reaches the limit.
$CLICKHOUSE_CLIENT -q "CREATE TABLE t (s String) ENGINE = Memory"

python3 - "$CUR_DIR/../../../utils/grpc-client/pb2" "$CLICKHOUSE_DATABASE" <<'EOF'
import os
import sys
sys.path.insert(0, sys.argv[1])
import grpc
import clickhouse_grpc_pb2
import clickhouse_grpc_pb2_grpc

database = sys.argv[2]
address = f"localhost:{os.environ.get('CLICKHOUSE_PORT_GRPC', '9100')}"
MiB = 1024 * 1024


def insert(compression, size):
    with grpc.insecure_channel(address, compression=compression) as channel:
        stub = clickhouse_grpc_pb2_grpc.ClickHouseStub(channel)
        query_info = clickhouse_grpc_pb2.QueryInfo(
            query="INSERT INTO t FORMAT TSV", database=database, input_data=b"x" * size + b"\n")
        try:
            result = stub.ExecuteQuery(query_info, timeout=60)
        except grpc.RpcError as e:
            return e.code().name
        return result.exception.display_text if result.HasField("exception") else "OK"


for compression in (grpc.Compression.NoCompression, grpc.Compression.Gzip):
    print(compression.name, insert(compression, 1 * MiB), insert(compression, 17 * MiB))
EOF

$CLICKHOUSE_CLIENT -q "SELECT count(), max(length(s)) FROM t"
