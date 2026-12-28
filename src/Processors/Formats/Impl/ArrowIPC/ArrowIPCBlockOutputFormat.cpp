#include <Processors/Formats/Impl/ArrowIPC/ArrowIPCBlockOutputFormat.h>

#if USE_ARROW

#include <Formats/FormatFactory.h>
#include <Processors/Formats/Impl/ArrowBatchRowLimit.h>
#include <Processors/Formats/Impl/ArrowIPC/FlatBuffersCommon.h>
#include <Processors/Port.h>
#include <Core/Block.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnMap.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeMap.h>
#include <Common/assert_cast.h>
#include <Common/checkStackSize.h>
#include <IO/WriteBuffer.h>
#include <IO/NetUtils.h>

#include <algorithm>
#include <utility>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE;
}

namespace
{
constexpr std::string_view ARROW_MAGIC = "ARROW1";

/// Builds the integer index column (and its type) for a dictionary-encoded field from global indices.
std::pair<DataTypePtr, MutableColumnPtr> makeIndexColumn(
    PaddedSpan<const Int64> indexes, const ArrowIPC::OutputDictionary & dict)
{
    auto fill = [&](auto * column)
    {
        using ColumnType = std::decay_t<decltype(*column)>;
        using ValueType = typename ColumnType::ValueType;
        auto & data = column->getData();
        data.resize(indexes.size());
        for (size_t i = 0; i < indexes.size(); ++i)
        {
            /// The accumulated global index must fit the configured Arrow dictionary index type; once the
            /// dictionary grows past that type's range the narrowing cast would wrap a valid index into a
            /// wrong (possibly negative) one. Reject it, matching the Apache Arrow library writer's
            /// `checkIfIndexesTypeIsExceeded`, instead of silently corrupting the indices.
            if (!std::in_range<ValueType>(indexes[i]))
                throw Exception(
                    ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
                    "Arrow IPC dictionary index {} does not fit the {}-bit {} index type: the dictionary is too large",
                    indexes[i], dict.index_bit_width, dict.index_is_signed ? "signed" : "unsigned");
            data[i] = static_cast<ValueType>(indexes[i]);
        }
    };

    if (dict.index_bit_width == 64)
    {
        if (dict.index_is_signed)
        {
            auto col = ColumnInt64::create();
            fill(col.get());
            return {make_intrusive<DataTypeInt64>(), std::move(col)};
        }
        auto col = ColumnUInt64::create();
        fill(col.get());
        return {make_intrusive<DataTypeUInt64>(), std::move(col)};
    }
    if (dict.index_is_signed)
    {
        auto col = ColumnInt32::create();
        fill(col.get());
        return {make_intrusive<DataTypeInt32>(), std::move(col)};
    }
    auto col = ColumnUInt32::create();
    fill(col.get());
    return {make_intrusive<DataTypeUInt32>(), std::move(col)};
}

template <typename T>
void mapIndexesToGlobal(
    PaddedSpan<const T> local_indexes, PaddedSpan<const Int64> local_to_global,
    PaddedPODArray<Int64> & out, PaddedPODArray<UInt8> * out_null_map)
{
    for (size_t row = 0; row < local_indexes.size(); ++row)
    {
        const Int64 global = local_to_global[local_indexes[row]];
        out[row] = global < 0 ? 0 : global;
        if (out_null_map)
            (*out_null_map)[row] = global < 0 ? 1 : 0;
    }
}

/// Translates a LowCardinality column's per-batch local dictionary indexes into accumulated global ones.
void mapIndexesToGlobal(
    const IColumn & local_indexes, PaddedSpan<const Int64> local_to_global,
    PaddedPODArray<Int64> & out, PaddedPODArray<UInt8> * out_null_map)
{
    switch (local_indexes.getDataType())
    {
        case TypeIndex::UInt8:
            mapIndexesToGlobal(assert_cast<const ColumnUInt8 &>(local_indexes).getData(), local_to_global, out, out_null_map); break;
        case TypeIndex::UInt16:
            mapIndexesToGlobal(assert_cast<const ColumnUInt16 &>(local_indexes).getData(), local_to_global, out, out_null_map); break;
        case TypeIndex::UInt32:
            mapIndexesToGlobal(assert_cast<const ColumnUInt32 &>(local_indexes).getData(), local_to_global, out, out_null_map); break;
        default:
            mapIndexesToGlobal(assert_cast<const ColumnUInt64 &>(local_indexes).getData(), local_to_global, out, out_null_map); break;
    }
}

/// One past the largest dictionary id in a column's plan (0 if it has no dictionaries).
size_t countDictionaries(const ArrowIPC::DictPlan & plan)
{
    size_t n = plan.here ? static_cast<size_t>(plan.here->id) + 1 : 0;
    for (const auto & child : plan.children)
        n = std::max(n, countDictionaries(child));
    return n;
}
}

ArrowIPCBlockOutputFormat::ArrowIPCBlockOutputFormat(
    WriteBuffer & out_, SharedHeader header_, bool stream_, const FormatSettings & format_settings_)
    : IOutputFormat(header_, out_), stream(stream_), format_settings(format_settings_)
{
    const Block & header = *header_;
    column_names.reserve(header.columns());
    column_types.reserve(header.columns());
    for (const auto & column : header)
    {
        column_names.push_back(column.name);
        column_types.push_back(column.type);
    }
    message_writer.emplace(out);
    encoder = std::make_unique<ArrowIPC::RecordBatchEncoder>(format_settings);

    column_dict_plans = ArrowIPC::assignOutputDictionaries(column_types, format_settings);
    size_t num_dictionaries = 0;
    for (const auto & plan : column_dict_plans)
        num_dictionaries = std::max(num_dictionaries, countDictionaries(plan));
    dictionary_states.resize(num_dictionaries);
}

void ArrowIPCBlockOutputFormat::writeSchemaIfNeeded()
{
    if (schema_written)
        return;

    /// The file format begins with "ARROW1" + 2 padding bytes so the first message body stays aligned.
    if (!stream)
        message_writer->writeRaw("ARROW1\0\0", ARROW_MAGIC.size() + 2);

    flatbuffers::FlatBufferBuilder builder;
    ArrowIPC::buildSchemaMessage(builder, column_names, column_types, format_settings);
    message_writer->writeMessage(builder.GetBufferPointer(), builder.GetSize(), nullptr, 0);
    schema_written = true;
}

ArrowIPC::MessageWriter::WrittenMessage ArrowIPCBlockOutputFormat::writeBatchMessage(
    const ArrowIPC::RecordBatchEncoder::EncodedBatch & batch, std::optional<Int64> dictionary_id, bool is_delta)
{
    flatbuffers::FlatBufferBuilder builder;
    flatbuffers::Offset<ArrowIPC::flatbuf::BodyCompression> compression_off = 0;
    if (batch.codec)
    {
        const auto codec_type = *batch.codec == ArrowIPC::CompressionCodec::Zstd
            ? ArrowIPC::flatbuf::CompressionType_ZSTD
            : ArrowIPC::flatbuf::CompressionType_LZ4_FRAME;
        compression_off = ArrowIPC::flatbuf::CreateBodyCompression(
            builder, codec_type, ArrowIPC::flatbuf::BodyCompressionMethod_BUFFER);
    }
    auto nodes_vec = builder.CreateVectorOfStructs(batch.nodes.data(), batch.nodes.size());
    auto buffers_vec = builder.CreateVectorOfStructs(batch.buffers.data(), batch.buffers.size());
    auto record_batch = ArrowIPC::flatbuf::CreateRecordBatch(builder, batch.num_rows, nodes_vec, buffers_vec, compression_off);

    flatbuffers::Offset<void> header_off;
    ArrowIPC::flatbuf::MessageHeader header_type = ArrowIPC::flatbuf::MessageHeader_NONE;
    if (dictionary_id)
    {
        header_type = ArrowIPC::flatbuf::MessageHeader_DictionaryBatch;
        header_off = ArrowIPC::flatbuf::CreateDictionaryBatch(builder, *dictionary_id, record_batch, is_delta).Union();
    }
    else
    {
        header_type = ArrowIPC::flatbuf::MessageHeader_RecordBatch;
        header_off = record_batch.Union();
    }

    auto message = ArrowIPC::flatbuf::CreateMessage(
        builder, ArrowIPC::flatbuf::MetadataVersion_V5, header_type, header_off,
        static_cast<Int64>(batch.body.size()));
    builder.Finish(message);

    return message_writer->writeMessage(
        builder.GetBufferPointer(), builder.GetSize(), batch.body.data(), batch.body.size());
}

std::pair<ColumnPtr, DataTypePtr> ArrowIPCBlockOutputFormat::encodeDictionaryColumn(
    const ColumnPtr & low_cardinality_column, const DataTypePtr & low_cardinality_type, const ArrowIPC::OutputDictionary & dict)
{
    auto & state = dictionary_states[dict.id];
    const DataTypePtr value_type = removeLowCardinality(low_cardinality_type);
    const bool value_nullable = value_type->isNullable();
    if (!state.values)
        state.values = value_type->createColumn();

    /// Deduplicate at the dictionary level (a few values), not per row: map each entry of this batch's
    /// LowCardinality dictionary to a global index, extending the accumulated dictionary with any new
    /// values (emitted as a delta). The null placeholder maps to -1 (marked via the index validity bitmap,
    /// never referenced from the Arrow dictionary).
    /// Export only the dictionary values that the rows reference. A dictionary can hold values of rows that were
    /// filtered out, e.g. by a row policy: a `MergeTree` part dictionary that the reader shares with the column, or
    /// a dictionary that `filter` left unchanged. The accumulated Arrow dictionary would otherwise disclose them.
    const auto & source_low_cardinality = assert_cast<const ColumnLowCardinality &>(*low_cardinality_column);
    /// Keep the binary representation of the values: different `NaN` values of a legacy dictionary stay different.
    const auto compacted_column = source_low_cardinality.compactPreservingEncodings();
    const auto & low_cardinality = *compacted_column;
    const ColumnPtr & batch_dictionary = low_cardinality.getDictionary().getNestedColumn();
    const size_t dict_size = batch_dictionary->size();
    const size_t rows = low_cardinality.size();

    const size_t delta_start = state.values->size();
    PaddedPODArray<Int64> local_to_global(dict_size);
    for (size_t e = 0; e < dict_size; ++e)
    {
        if (value_nullable && batch_dictionary->isNullAt(e))
        {
            local_to_global[e] = -1;
            continue;
        }
        const std::string_view value = batch_dictionary->getDataAt(e);
        if (auto it = state.value_to_index.find(value); it != state.value_to_index.end())
        {
            local_to_global[e] = it->second;
            continue;
        }
        const auto global_index = static_cast<Int64>(state.values->size());
        state.value_to_index.emplace(StringWithMemoryTracking(value.data(), value.size()), global_index);
        state.values->insertFrom(*batch_dictionary, e);
        local_to_global[e] = global_index;
    }

    PaddedPODArray<Int64> indexes(rows);
    auto index_null_map = value_nullable ? ColumnUInt8::create() : nullptr;
    if (index_null_map)
        index_null_map->getData().resize(rows);
    mapIndexesToGlobal(
        low_cardinality.getIndexes(), local_to_global, indexes, index_null_map ? &index_null_map->getData() : nullptr);

    /// Emit the new dictionary values (a delta, except the first batch which registers the id).
    const size_t delta_size = state.values->size() - delta_start;
    if (!state.emitted || delta_size > 0)
    {
        ColumnPtr delta = state.values->cut(delta_start, delta_size);
        auto dict_batch = encoder->encode({delta}, {value_type}, 0, delta_size);
        auto written = writeBatchMessage(dict_batch, dict.id, /*is_delta=*/state.emitted);
        if (!stream)
            dictionary_blocks.push_back({written.offset, written.metadata_length, written.body_length});
        state.emitted = true;
    }

    auto [index_type, index_column] = makeIndexColumn(indexes, dict);
    if (value_nullable)
        return {ColumnNullable::create(std::move(index_column), std::move(index_null_map)), make_intrusive<DataTypeNullable>(index_type)};
    return {std::move(index_column), std::move(index_type)};
}

std::pair<ColumnPtr, DataTypePtr> ArrowIPCBlockOutputFormat::substituteDictionaries(
    const ColumnPtr & column, const DataTypePtr & type, const ArrowIPC::DictPlan & plan)
{
    checkStackSize();

    if (!plan.hasAnyDictionary())
        return {column, type};

    /// `substituteDictionaries` runs before `RecordBatchEncoder` materializes constants, so a `ColumnConst`
    /// — a constant `LowCardinality` value, or a constant container with a nested `LowCardinality` — would
    /// reach the `ColumnLowCardinality`/container `assert_cast`s below and throw a bad cast. Materialize it
    /// to a full column first (only needed on the dictionary path; plain constants are handled downstream).
    if (isColumnConst(*column))
        return substituteDictionaries(column->convertToFullColumnIfConst(), type, plan);

    /// Same for a lazily-replicated column (`ColumnReplicated`): materialize it before the
    /// `ColumnLowCardinality`/container casts below, matching the Apache Arrow library writer. (Defensive
    /// parity — we could not reproduce a `ColumnReplicated` reaching this writer.)
    if (column->isReplicated())
        return substituteDictionaries(column->convertToFullColumnIfReplicated(), type, plan);

    if (plan.here)
        return encodeDictionaryColumn(column, type, *plan.here);

    /// A nullable container (e.g. the experimental `Nullable(Tuple(...))`): unwrap the `ColumnNullable`
    /// together with the type, recurse into the nested column with the same plan (the plan strips
    /// `Nullable` before assigning ids), then re-wrap the substituted result with the original null map.
    if (type->isNullable())
    {
        const auto & nullable = assert_cast<const ColumnNullable &>(*column);
        auto [nested, nested_type] = substituteDictionaries(nullable.getNestedColumnPtr(), removeNullable(type), plan);
        return {ColumnNullable::create(nested, nullable.tryGetNullMapColumnPtr()), make_intrusive<DataTypeNullable>(nested_type)};
    }

    /// No dictionary at this node, but a descendant has one: rebuild the container with its children
    /// substituted.
    const DataTypePtr t = removeNullable(type);
    const WhichDataType which(t);
    if (which.isArray())
    {
        const auto & array = assert_cast<const ColumnArray &>(*column);
        const auto & array_type = assert_cast<const DataTypeArray &>(*t);
        auto [child, child_type] = substituteDictionaries(array.getDataPtr(), array_type.getNestedType(), plan.children.at(0));
        return {ColumnArray::create(child, array.getOffsetsPtr()), make_intrusive<DataTypeArray>(child_type)};
    }
    if (which.isTuple())
    {
        const auto & tuple = assert_cast<const ColumnTuple &>(*column);
        const auto & tuple_type = assert_cast<const DataTypeTuple &>(*t);
        const auto & elems = tuple_type.getElements();
        Columns sub_columns;
        DataTypes sub_types;
        sub_columns.reserve(elems.size());
        sub_types.reserve(elems.size());
        for (size_t i = 0; i < elems.size(); ++i)
        {
            auto [sub_col, sub_type] = substituteDictionaries(tuple.getColumnPtr(i), elems[i], plan.children.at(i));
            sub_columns.push_back(std::move(sub_col));
            sub_types.push_back(std::move(sub_type));
        }
        auto new_type = tuple_type.hasExplicitNames()
            ? make_intrusive<DataTypeTuple>(sub_types, tuple_type.getElementNames())
            : make_intrusive<DataTypeTuple>(sub_types);
        return {ColumnTuple::create(sub_columns), std::move(new_type)};
    }
    if (which.isMap())
    {
        const auto & map = assert_cast<const ColumnMap &>(*column);
        const auto & map_type = assert_cast<const DataTypeMap &>(*t);
        const ColumnArray & nested_array = map.getNestedColumn();
        const auto & entries = assert_cast<const ColumnTuple &>(nested_array.getData());
        /// Mirror the schema: the key uses the non-nullable key type, then the value.
        auto [sub_key, sub_key_type]
            = substituteDictionaries(entries.getColumnPtr(0), removeNullable(map_type.getKeyType()), plan.children.at(0));
        auto [sub_value, sub_value_type] = substituteDictionaries(entries.getColumnPtr(1), map_type.getValueType(), plan.children.at(1));
        return {
            ColumnMap::create(sub_key, sub_value, nested_array.getOffsetsPtr()),
            make_intrusive<DataTypeMap>(sub_key_type, sub_value_type)};
    }

    /// `hasAnyDictionary()` was true but no container matched — should not happen, since a dictionary only
    /// lives in a LowCardinality node (handled above) or inside the containers handled here.
    return {column, type};
}

void ArrowIPCBlockOutputFormat::checkRowGroupSize() const
{
    if (format_settings.arrow.row_group_size == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Setting output_format_arrow_row_group_size must be greater than 0");
}

void ArrowIPCBlockOutputFormat::writeRecordBatch(
    const Columns & columns, const DataTypes & types, size_t begin, size_t end)
{
    auto batch = encoder->encode(columns, types, begin, end);
    auto written = writeBatchMessage(batch);
    if (!stream)
        record_blocks.push_back({written.offset, written.metadata_length, written.body_length});
}

void ArrowIPCBlockOutputFormat::consume(Chunk chunk)
{
    checkRowGroupSize();

    /// Not in `writeChunk`: a reader gets the schema on the first chunk even when batches are combined.
    writeSchemaIfNeeded();

    const size_t target_rows = format_settings.arrow.output_record_batch_rows;
    const size_t target_bytes = format_settings.arrow.output_record_batch_bytes;
    if (!target_rows && !target_bytes)
    {
        writeChunk(std::move(chunk));
        return;
    }

    if (chunk.getNumRows() == 0)
        return;

    /// `ColumnConst::insertRangeFrom` advances the row count without copying the value, and a lazily sparse
    /// or replicated column cannot be appended to a materialized one. It also has to precede the size
    /// measured below, which `ColumnConst::byteSize` reports as a single stored value.
    materializeChunk(chunk);

    auto reached = [&](size_t rows, size_t bytes)
    { return (target_rows && rows >= target_rows) || (target_bytes && bytes >= target_bytes); };

    /// A chunk that already fills a batch is written as it stands, so a large block is neither copied nor
    /// combined with its neighbours. `Chunk::append` also requires at least one column.
    if (chunk.getNumColumns() == 0 || reached(chunk.getNumRows(), chunk.bytes()))
    {
        if (staged.getNumRows())
            writeChunk(std::move(staged));
        writeChunk(std::move(chunk));
        return;
    }

    if (staged.getNumRows())
        staged.append(chunk);
    else
        staged = std::move(chunk);

    if (reached(staged.getNumRows(), staged.bytes()))
        writeChunk(std::move(staged));
}

void ArrowIPCBlockOutputFormat::writeChunk(Chunk chunk)
{
    const size_t num_rows = chunk.getNumRows();
    const Columns & columns = chunk.getColumns();

    /// Dictionary-encoded columns are replaced in the record batch by their integer index column; their
    /// values go into separate DictionaryBatch messages, written here so they precede every record batch
    /// of this chunk (extended across chunks via deltas).
    Columns record_columns(columns.begin(), columns.end());
    DataTypes record_types = column_types;
    for (size_t i = 0; i < columns.size(); ++i)
    {
        auto [substituted_column, substituted_type] = substituteDictionaries(columns[i], column_types[i], column_dict_plans[i]);
        record_columns[i] = std::move(substituted_column);
        record_types[i] = std::move(substituted_type);
    }

    /// One record batch per chunk, unless the chunk has more rows than `output_format_arrow_row_group_size`
    /// or exceeds what a record batch can address; then it is written as several batches over successive
    /// row ranges. Smaller chunks are not combined here. The byte limit is measured on the chunk's own
    /// columns, since a dictionary-encoded one is already reduced to fixed-width indexes by now.
    const size_t max_rows = format_settings.arrow.row_group_size;
    size_t offset = 0;
    do
    {
        /// Cap the range before measuring it: the byte limiter scans (and for `Variant` as JSON, serializes)
        /// the whole range it is given, so passing `num_rows` would remeasure later batches every iteration.
        const size_t end = max_rows ? offset + std::min(max_rows, num_rows - offset) : num_rows;
        size_t rows = maxRowsFittingOneArrowBatch(
            columns,
            column_types,
            offset,
            end,
            format_settings.arrow.output_fixed_string_as_fixed_byte_array,
            format_settings.arrow.output_max_record_batch_bytes,
            format_settings.arrow.output_variant_as_json_string ? &format_settings : nullptr);
        /// A row that does not fit on its own cannot be represented at all; let the encoder reject it.
        rows = std::min(std::max<size_t>(rows, 1), end - offset);

        writeRecordBatch(record_columns, record_types, offset, offset + rows);
        offset += rows;
    } while (offset < num_rows);
}

void ArrowIPCBlockOutputFormat::finalizeImpl()
{
    checkRowGroupSize();

    /// The whole output of a result that never reached a target leaves through here.
    if (staged.getNumRows())
        writeChunk(std::move(staged));

    /// Make sure even an empty result produces a valid stream/file (schema, then EOS or footer).
    writeSchemaIfNeeded();

    if (stream)
    {
        message_writer->writeEOS();
        return;
    }

    /// File format trailer: <footer FlatBuffer> <int32 footer length LE> <"ARROW1">.
    flatbuffers::FlatBufferBuilder builder;
    ArrowIPC::buildFooter(builder, column_names, column_types, format_settings, dictionary_blocks, record_blocks);
    out.write(reinterpret_cast<const char *>(builder.GetBufferPointer()), builder.GetSize());

    Int32 footer_length = DB::toLittleEndian(static_cast<Int32>(builder.GetSize()));
    out.write(reinterpret_cast<const char *>(&footer_length), sizeof(footer_length));
    out.write(ARROW_MAGIC.data(), ARROW_MAGIC.size());
}

void ArrowIPCBlockOutputFormat::resetFormatterImpl()
{
    /// `finalizeImpl` drains it on every normal path; this also covers a reset after an interrupted one.
    staged.clear();
    message_writer.emplace(out);
    schema_written = false;
    dictionary_blocks.clear();
    record_blocks.clear();
    for (auto & state : dictionary_states)
        state = DictionaryColumnState{};
}

void registerOutputFormatArrow(FormatFactory & factory);
void registerOutputFormatArrow(FormatFactory & factory)
{
    factory.registerOutputFormat(
        "Arrow",
        [](WriteBuffer & buf,
           const Block & sample,
           const FormatSettings & format_settings,
           FormatFilterInfoPtr /*format_filter_info*/) -> OutputFormatPtr
        {
            return std::make_shared<ArrowIPCBlockOutputFormat>(buf, std::make_shared<const Block>(sample), false, format_settings);
        });
    factory.markFormatHasNoAppendSupport("Arrow");
    factory.markOutputFormatNotTTYFriendly("Arrow");
    factory.setContentType("Arrow", "application/octet-stream");

    factory.registerOutputFormat(
        "ArrowStream",
        [](WriteBuffer & buf,
           const Block & sample,
           const FormatSettings & format_settings,
           FormatFilterInfoPtr /*format_filter_info*/) -> OutputFormatPtr
        {
            return std::make_shared<ArrowIPCBlockOutputFormat>(buf, std::make_shared<const Block>(sample), true, format_settings);
        });
    factory.markFormatHasNoAppendSupport("ArrowStream");
    factory.markOutputFormatPrefersLargeBlocks("ArrowStream");
    factory.markOutputFormatNotTTYFriendly("ArrowStream");
    factory.setContentType("ArrowStream", "application/octet-stream");
}

}

#endif
