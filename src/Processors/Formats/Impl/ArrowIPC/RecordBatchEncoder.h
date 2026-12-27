#pragma once

#include "config.h"

#if USE_ARROW

#include <Processors/Formats/Impl/ArrowIPC/FlatBuffersCommon.h>
#include <Processors/Formats/Impl/ArrowIPC/BufferCompression.h>
#include <Columns/IColumn.h>
#include <DataTypes/IDataType.h>
#include <Formats/FormatSettings.h>
#include <Common/PODArray.h>
#include <Common/VectorWithMemoryTracking.h>

#include <bit>
#include <optional>

namespace DB::ArrowIPC
{

/// Encodes ClickHouse columns into the buffers of one Arrow IPC record batch, without the Apache
/// Arrow library. The result is a flattened pre-ordered list of FieldNodes and Buffers plus a single
/// 8-byte-aligned body, ready to be written by `MessageWriter`. Supports flat and nested types and
/// uncompressed bodies; `LowCardinality` is materialized to its full column before encoding.
class RecordBatchEncoder
{
public:
    /// `byte_order_` is the byte order of the values in the body. Arrow IPC is written as little-endian on every host.
    explicit RecordBatchEncoder(const FormatSettings & settings_, std::endian byte_order_ = std::endian::little)
        : settings(settings_), byte_order(byte_order_)
    {
    }

    struct EncodedBatch
    {
        VectorWithMemoryTracking<flatbuf::FieldNode> nodes;
        VectorWithMemoryTracking<flatbuf::Buffer> buffers;
        PODArray<char> body;
        Int64 num_rows = 0;
        /// Set when the body buffers were compressed; the writer then adds a BodyCompression to the batch.
        std::optional<CompressionCodec> codec;
    };

    /// Encodes rows [begin, end) of `columns`. A range rather than a whole column, so that a chunk too
    /// large for one record batch is written as several without copying a slice of it per batch.
    EncodedBatch encode(const Columns & columns, const DataTypes & types, size_t begin, size_t end);

    /// Appends a buffer to the body (8-byte aligned start) and records its {offset, length}.
    void appendBuffer(const void * data, size_t length);

    /// Appends a buffer of numbers in `byte_order`.
    template <typename T>
    void appendValues(const T * values, size_t count);

private:
    void encodeField(const IColumn & column, const DataTypePtr & type, size_t begin, size_t end);
    /// `null_map_column` (the outer `ColumnNullable`'s null map, or null for a non-nullable column) lets
    /// leaf encoders skip work for null rows — e.g. `DateTime64` rescaling, which would otherwise overflow
    /// on the arbitrary value a null row may carry.
    void encodeValues(
        const IColumn & column, const DataTypePtr & type, size_t begin, size_t end, const IColumn * null_map_column = nullptr);
    /// Encodes a Variant column as an Arrow dense union (no validity buffer; a types and an offsets
    /// buffer, the variant children in global order, and a trailing single-element null child).
    void encodeVariant(const IColumn & column, const DataTypePtr & type, size_t begin, size_t end);
    /// Encodes a Variant column as a `Utf8` column holding the JSON text of each value
    /// (`output_format_arrow_variant_as_json_string`). A NULL value is an Arrow null if `nullable`, and the text `null`
    /// otherwise (for a map key, which Arrow does not allow to be nullable).
    void encodeVariantAsJSONText(const IColumn & column, const DataTypePtr & type, size_t begin, size_t end, bool nullable);
    /// Writes a column with no first-class Arrow mapping as a variable-width Arrow column (an int32
    /// offsets buffer and the concatenated per-row serialized values). `arrowOpaqueValueIsText` chooses
    /// between `serializeText` and `serializeBinary`, and thereby between the `Utf8` and `Binary` Arrow
    /// types; `SchemaConverter::buildField` asks it the same question for the schema. Both Arrow types read
    /// back as `String`. `null_map_column` (when set) marks rows to emit as zero-length, so a NULL row's
    /// nested bytes are not written.
    void encodeAsOpaque(
        const IColumn & column,
        const DataTypePtr & type,
        size_t begin,
        size_t end,
        const IColumn * null_map_column = nullptr);

    void appendEmptyBuffer();
    /// Emits the validity buffer: a packed LSB-first bitmap (1 = valid) for nullable columns, or an
    /// empty buffer otherwise. Returns the null count.
    Int64 appendValidity(const IColumn * null_map_column, size_t begin, size_t end);
    /// Emits a `List`/`Map` offsets buffer, rebased so that the range's first row starts at 0.
    void appendOffsets(IColumn::OffsetsView ch_offsets, size_t begin, size_t end);

    const FormatSettings & settings;
    const std::endian byte_order;
    VectorWithMemoryTracking<flatbuf::FieldNode> nodes;
    VectorWithMemoryTracking<flatbuf::Buffer> buffers;
    PODArray<char> body;
};

}

#endif
