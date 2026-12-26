#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs the SZ3 library.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The Huffman trees, the radius of the quantizer, the size of a prediction block and the numbers of predictor selections and
# regression coefficients are stored in the SZ3 block. Every block below has a valid frame and configuration, so its fields
# reach the decoder, which has to use them within bounds or to reject the block. The blocks are sent as the data of an INSERT
# in the RowBinary format.

BLOCKS="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
URL="${CLICKHOUSE_URL}&decompress=1&http_native_compression_disable_checksumming_on_decompress=1&allow_experimental_codecs_in_received_data=1"

python3 - "$BLOCKS" <<'PYTHON'
import struct
import sys

INT_MIN, INT_MAX = -(2**31), 2**31 - 1


def zstd_frame(data):
    """A zstd frame of raw blocks."""
    frame = b"\x28\xb5\x2f\xfd\xe0" + struct.pack("<Q", len(data))
    chunks = [data[i : i + 131072] for i in range(0, len(data), 131072)]
    for i, chunk in enumerate(chunks):
        is_last = i + 1 == len(chunks)
        frame += struct.pack("<I", len(chunk) << 3 | is_last)[:3] + chunk
    return frame


def quantizer(radius=0):
    """The state of a quantizer with an error bound of 0.5 and without unpredictable values."""
    return struct.pack("<BdiQ", 2, 0.5, radius, 0)


def huffman(nodes, bits, offset, states=None):
    """`nodes` is the tree: (left child, right child) or a symbol. `bits` are the codes of the values."""
    index = "B" if len(nodes) <= 256 else "H" if len(nodes) <= 65536 else "I"
    is_leaf = [isinstance(node, int) for node in nodes]
    children = [(0, 0) if leaf else node for node, leaf in zip(nodes, is_leaf)]
    symbols = [node if leaf else 0 for node, leaf in zip(nodes, is_leaf)]
    bits += "0" * (-len(bits) % 8)

    data = struct.pack("<i", offset) + struct.pack(">ii", len(nodes), len(nodes) if states is None else states) + b"\0"
    data += struct.pack(f"<{len(nodes)}{index}", *(left for left, _ in children))
    data += struct.pack(f"<{len(nodes)}{index}", *(right for _, right in children))
    data += struct.pack(f"<{len(nodes)}i", *symbols) + bytes(is_leaf)
    return data + struct.pack("<Q", len(bits) // 8) + int(bits or "0", 2).to_bytes(len(bits) // 8, "big")


LORENZO, LORENZO_2, REGRESSION = 0x80, 0x40, 0x20


def write_block(
    name,
    nodes,
    bits,
    count,
    states=None,
    radius=0,
    prediction_block_size=128,
    predictors=LORENZO,
    predictor_data=b"",
    dims=None,
):
    """
    A block with `count` Float64 values: value[i] = prediction[i] + symbol + 1 - radius. The prediction of the Lorenzo
    predictor is value[i - 1].
    """
    inner = predictor_data + quantizer(radius) + struct.pack("<Q", count) + huffman(nodes, bits, 1, states)
    payload = struct.pack("<Q", len(inner)) + zstd_frame(inner)

    dims = dims or [count]
    config = struct.pack(f"<BB{len(dims)}IQ", len(dims), 32, *dims, count)  # The dimensions have 32 bits.
    config += struct.pack("<BBd", 0, 0, 0.5)  # ALGO_LORENZO_REG, an absolute error bound.
    config += struct.pack("<BBiiB", predictors, 1, 65536, prediction_block_size, 1)
    config = bytes([len(config) + 1]) + config

    data = b"\x08" + b"\x10\xf3\x42\xf3\x00\x02\x03\x03" + struct.pack("<Q", len(payload)) + payload + config
    with open(f"{sys.argv[1]}_{name}", "wb") as out:
        out.write(b"\0" * 16 + b"\x9d" + struct.pack("<II", len(data) + 9, count * 8) + data)


TREE = [(1, 2), 0, 1]
write_block("valid", TREE, "0101", 4)

# The decoder does not need the number of states.
write_block("no_states", TREE, "0101", 4, states=0)
write_block("many_states", TREE, "0101", 4, states=5000000)

# Both children of a node are the next node.
write_block("shared_child", [(i + 1, i + 1) for i in range(40)] + [0], "01" * 80, 4)

# Every left child is the next node, every right child is the last one.
depth = 100000
write_block("deep_tree", [(i + 1, depth) for i in range(depth)] + [0], "1" * 200000, 200000)

write_block("radius_min", TREE, "0101", 4, radius=INT_MIN)
write_block("radius_and_symbol_max", [(1, 2), 0, INT_MAX], "0101", 4, radius=INT_MAX)
write_block("single_symbol_max", [INT_MAX], "0", 4)

# The symbols of the values are in the valid child of the root.
write_block("missing_child", [(1, 0), 0, 1], "0000", 4)
write_block("own_child", [(1, 2), 0, (3, 2), 1], "0000", 4)
write_block("child_out_of_range", [(1, 3), 0, 1], "0000", 4)
write_block("missing_left_child", [(0, 2), 0, 1], "1111", 4)
write_block("left_child_out_of_range", [(3, 2), 0, 1], "1111", 4)

write_block("prediction_block_size_0", TREE, "0101", 4, prediction_block_size=0)

# The values are in one prediction block, so there is one selection, of the first predictor. A tree of one symbol needs no
# bits, so the number of selections does not follow from the size of the data.
for name, selections in ("selections", 1), ("too_many_selections", 1000000):
    data = struct.pack("<Q", selections) + huffman([0], "", 0)
    write_block(name, TREE, "0101", 4, predictors=LORENZO | LORENZO_2, predictor_data=data)

# Both coefficients are 1, so prediction[i] = i + 1.
for name, coefficients in ("coefficients", 2), ("too_many_coefficients", 1000000):
    data = struct.pack("<Q", coefficients) + quantizer() + quantizer() + huffman([1], "", 0)
    write_block(name, TREE, "0101", 4, predictors=REGRESSION, predictor_data=data)

# A row has one value, which is too few for the regression predictor, so the values are predicted from the previous row.
write_block("fallback_predictor", TREE, "0101", 4, predictors=REGRESSION, predictor_data=struct.pack("<Q", 0), dims=[4, 1])
PYTHON

${CLICKHOUSE_CLIENT} --query "CREATE TABLE t (x Float64) ENGINE = Memory"

# The SELECT after every block also shows that the server is alive.
function insert_block()
{
    echo "$1"
    ${CLICKHOUSE_CURL} -sS "${URL}&query_id=${CLICKHOUSE_TEST_UNIQUE_NAME}_$1&query=INSERT+INTO+t+FORMAT+RowBinary" --data-binary "@${BLOCKS}_$1" 2>&1 \
        | grep -oE 'Cannot decompress SZ3 data: SZ3 [a-zA-Z0-9 :]+|CORRUPTED_DATA'
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "SELECT count(), $2 FROM t"
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "TRUNCATE TABLE t"
    rm "${BLOCKS}_$1"
}

for name in valid no_states many_states radius_min radius_and_symbol_max single_symbol_max \
    missing_child own_child child_out_of_range missing_left_child left_child_out_of_range shared_child \
    selections too_many_selections coefficients too_many_coefficients fallback_predictor
do
    insert_block $name "groupArray(x)"
done

insert_block deep_tree "max(x)"
insert_block prediction_block_size_0 "groupArray(x)"

echo "memory of many_states"
# The query can be logged after the response.
for _ in {1..60}
do
    ${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
    result=$(${CLICKHOUSE_CLIENT} --query "
        SELECT memory_usage < 100000000 FROM system.query_log
        WHERE event_date >= yesterday() AND current_database = currentDatabase()
            AND query_id = '${CLICKHOUSE_TEST_UNIQUE_NAME}_many_states' AND type = 'QueryFinish'")
    [[ -n "$result" ]] && break
    sleep 0.5
done
echo "$result"

${CLICKHOUSE_CLIENT} --query "DROP TABLE t"
