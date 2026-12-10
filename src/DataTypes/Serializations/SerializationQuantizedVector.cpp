#include <DataTypes/Serializations/SerializationQuantizedVector.h>
#include <DataTypes/Serializations/SerializationNamed.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/TypeTree.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnsNumber.h>
#include <IO/ReadBuffer.h>
#include <Common/CurrentThread.h>
#include <Common/ProductQuantizer.h>
#include <Common/VectorQuantizer.h>
#include <Common/Exception.h>
#include <Common/SipHash.h>
#include <Common/assert_cast.h>
#include <Common/quoteString.h>
#include <Common/typeid_cast.h>

#include <algorithm>
#include <cstring>
#include <vector>

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int LOGICAL_ERROR;
    extern const int SIZES_OF_ARRAYS_DONT_MATCH;
    extern const int SIZES_OF_COLUMNS_DOESNT_MATCH;
}

namespace
{

/// Read the vector at `row` of an Array(Float32|Float64|BFloat16|Int8|UInt8) column into `result`. The elements of an
/// Array(UInt8) column are shifted by `-uint8_shift`, see `quantizedCodecShiftsUInt8`.
void readVectorRow(const ColumnArray & col_arr, size_t row, float uint8_shift, std::vector<float> & result)
{
    const IColumn & arr_data = col_arr.getData();
    const auto & arr_offsets = col_arr.getOffsets();
    const size_t begin = row == 0 ? 0 : arr_offsets[static_cast<ssize_t>(row) - 1];
    const size_t size = arr_offsets[row] - begin;
    result.resize(size);

    if (const auto * f32 = typeid_cast<const ColumnFloat32 *>(&arr_data))
    {
        for (size_t i = 0; i < size; ++i)
            result[i] = f32->getData()[begin + i];
    }
    else if (const auto * f64 = typeid_cast<const ColumnFloat64 *>(&arr_data))
    {
        for (size_t i = 0; i < size; ++i)
            result[i] = static_cast<float>(f64->getData()[begin + i]);
    }
    else if (const auto * bf16 = typeid_cast<const ColumnBFloat16 *>(&arr_data))
    {
        for (size_t i = 0; i < size; ++i)
            result[i] = static_cast<float>(bf16->getData()[begin + i]);
    }
    else if (const auto * i8 = typeid_cast<const ColumnInt8 *>(&arr_data))
    {
        for (size_t i = 0; i < size; ++i)
            result[i] = static_cast<float>(i8->getData()[begin + i]);
    }
    else if (const auto * u8 = typeid_cast<const ColumnUInt8 *>(&arr_data))
    {
        for (size_t i = 0; i < size; ++i)
            result[i] = static_cast<float>(u8->getData()[begin + i]) - uint8_shift;
    }
    else
        throw Exception(ErrorCodes::ILLEGAL_COLUMN,
            "Column with a Quantize codec must be Array(Float32|Float64|BFloat16|Int8|UInt8)");
}

/// Maximum number of vectors used for training the per-part codebook (bounds the costs for k-means)
constexpr size_t PRODUCT_QUANTIZATION_MAX_TRAINING_VECTORS = 100'000;

/// Maximum number of training sample by a byte budget
constexpr size_t PRODUCT_QUANTIZATION_MAX_TRAINING_BYTES = 256 * 1024 * 1024;

/// Number of vectors a codebook is trained on, within the caps above: a larger sample costs k-means time for little recall.
constexpr size_t PRODUCT_QUANTIZATION_TRAINING_SAMPLE_SIZE = 16'384;

/// Write state for the `product` method: the codebook is trained from the first block (or passed by a merge or a
/// mutation) and reused for the whole part, then written once at the suffix.
struct SerializedStateProductQuantization : public ISerialization::SerializeBinaryBulkState
{
    ISerialization::SerializeBinaryBulkStatePtr nested; /// the full-precision array's own write state
    VectorWithMemoryTracking<float> codebook;
    bool trained = false;
};

/// Holds the part's single codebook value once read. Broadcasted to every granule without re-reading the stream.
struct DeserializedStateProductQuantization : public ISerialization::DeserializeBinaryBulkState
{
    ColumnPtr codebook; /// a one-row column, or null until the first granule reads it
};

/// Read serialization for the codebook subcolumn. The codebook is stored as a SINGLE value per part (written
/// once at the suffix; every granule's mark points at it).
class SerializationProductQuantizationCodebook final : public SerializationWrapper
{
public:
    SerializationProductQuantizationCodebook(const SerializationPtr & nested_, const DataTypePtr & value_type_)
        : SerializationWrapper(nested_)
        , value_type(value_type_)
    {}

    /// Created via the serialization pool so it carries a stable hash (required when attached to a column), mirroring
    /// SerializationNamed::create.
    static SerializationPtr create(const SerializationPtr & nested_, const DataTypePtr & value_type_)
    {
        if (!nested_->supportsPooling())
            return std::shared_ptr<ISerialization>(new SerializationProductQuantizationCodebook(nested_, value_type_));
        SipHash hash;
        hash.update("ProductQuantizationCodebook");
        hash.update(nested_->getHash());
        return ISerialization::pooled(hash.get128(), [&] { return new SerializationProductQuantizationCodebook(nested_, value_type_); });
    }

    void deserializeBinaryBulkStatePrefix(
        DeserializeBinaryBulkSettings & /*settings*/,
        DeserializeBinaryBulkStatePtr & state,
        SubstreamsDeserializeStatesCache * /*cache*/) const override
    {
        state = std::make_shared<DeserializedStateProductQuantization>();
    }

    /// The codebook is a single per-part value broadcast to the whole range. Create it as an empty `ColumnConst`;
    /// deserialize sets its value and grows its size, so the (large) codebook is never materialized per row.
    MutableColumnPtr createColumnForDeserialization(const IDataType & type) const override
    {
        auto column = type.createColumn();
        column->insertDefault(); /// placeholder single value; the real one is set during deserialization
        return ColumnConst::create(std::move(column), 0);
    }

    void deserializeBinaryBulkWithMultipleStreams(
        IColumn & column,
        size_t limit,
        DeserializeBinaryBulkSettings & settings,
        DeserializeBinaryBulkStatePtr & state,
        SubstreamsCache * /*cache*/) const override
    {
        /// The reader keeps `state` across granules (it is `deserialize_binary_bulk_state_map[name]`). Ensure it is our
        /// type and reuse it; if a prior pass populated the map with a different state, replace it on the first call.
        auto * state_pq = typeid_cast<DeserializedStateProductQuantization *>(state.get());
        if (!state_pq)
        {
            auto new_state = std::make_shared<DeserializedStateProductQuantization>();
            state_pq = new_state.get();
            state = std::move(new_state);
        }

        auto & const_column = assert_cast<ColumnConst &>(column);

        /// Read the part's single codebook value exactly once (the stream holds one value for the whole part); every
        /// granule reuses it.
        if (!state_pq->codebook)
        {
            settings.path.push_back(Substream::Regular);
            ReadBuffer * stream = settings.getter(settings.path);
            /// Seek the codebook stream to the current granule's mark explicitly. The wide reader's getter seeks only
            /// conditionally (skipped on prefetch / continue_reading), so this single-value stream may otherwise be
            /// left at a sibling substream's offset, yielding a short read. Done after the getter so the stream exists.
            if (stream && settings.seek_stream_to_current_mark_callback)
                settings.seek_stream_to_current_mark_callback(settings.path);
            settings.path.pop_back();
            if (!stream)
                return;

            auto value = value_type->createColumn();
            nested_serialization->deserializeBinaryBulk(*value, *stream, /*limit=*/1, /*avg_value_size_hint=*/0.0);
            if (value->size() != 1)
                throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH,
                    "Expected exactly one per-part PQ codebook value but read {}", value->size());
            state_pq->codebook = std::move(value);
        }

        /// Set the broadcast value (idempotent across granules and freshly-created result columns) and extend the
        /// range by `limit` rows (O(1) for ColumnConst).
        const_column.setValue(state_pq->codebook);
        const_column.insertManyFrom(*state_pq->codebook, 0, limit);
    }

private:
    DataTypePtr value_type;
};

}

SerializationQuantizedVector::SerializationQuantizedVector(const SerializationPtr & nested_, const QuantizedCodecParams & params_)
    : SerializationWrapper(nested_)
    , params(params_)
    , is_product_quantization(params_.method == "product")
    , bytes_per_vector(is_product_quantization
          ? ProductQuantizer::bytesPerVector(params_.dimensions, params_.m, params_.bits)
          : VectorQuantizer::bytesPerVector(params_.method, params_.dimensions, params_.bits))
    , codes_type(std::make_shared<DataTypeFixedString>(bytes_per_vector))
    , codes_serialization(SerializationNamed::create(
          codes_type->getDefaultSerialization(), subcolumn_name, ISerialization::Substream::QuantizedCodes))
{
    if (is_product_quantization)
    {
        codebook_bytes = ProductQuantizer::codebookFloats(params_.dimensions, params_.m, params_.bits) * sizeof(float);
        codebook_type = std::make_shared<DataTypeFixedString>(codebook_bytes);
        codebook_serialization = SerializationNamed::create(
            SerializationProductQuantizationCodebook::create(codebook_type->getDefaultSerialization(), codebook_type),
            product_quantization_subcolumn_name, ISerialization::Substream::ProductQuantizationCodebook);
    }
}

String SerializationQuantizedVector::getCustomSerializationIdentity() const
{
    return fmt::format("QuantizedVector({},{},{},{})", params.method, params.dimensions, params.bits, params.m);
}

void SerializationQuantizedVector::enumerateStreams(
    EnumerateStreamsSettings & settings, const StreamCallback & callback, const SubstreamData & data) const
{
    /// The derived code stream, exposed as the `<column>.quantized` subcolumn.
    settings.path.push_back(Substream::QuantizedCodes);
    settings.path.back().name_of_substream = subcolumn_name;

    auto codes_data = SubstreamData(codes_serialization)
                          .withType(data.type ? codes_type : nullptr)
                          .withColumn(nullptr)
                          .withSerializationInfo(data.serialization_info);

    /// The codes need the trained codebook, which is not available at enumerate time, so no lazy creator for `product`.
    if (!is_product_quantization && data.column && typeid_cast<const ColumnArray *>(data.column.get()))
        codes_data.withLazyColumnCreator([this, col = data.column]() -> ColumnPtr { return encodeCodes(*col, 0, col->size(), nullptr); });

    settings.path.back().data = codes_data;
    callback(settings.path);
    settings.path.pop_back();

    /// The per-part trained codebook, exposed as the `<column>.product_quantization_codebook` subcolumn (`product` only).
    if (is_product_quantization)
    {
        settings.path.push_back(Substream::ProductQuantizationCodebook);
        settings.path.back().name_of_substream = product_quantization_subcolumn_name;
        settings.path.back().data = SubstreamData(codebook_serialization)
                                        .withType(data.type ? codebook_type : nullptr)
                                        .withColumn(nullptr)
                                        .withSerializationInfo(data.serialization_info);
        callback(settings.path);
        settings.path.pop_back();
    }

    /// The full-precision array streams, at the top level: their layout is identical to a plain Array column, so a
    /// reader that only needs the vectors reads them exactly as it would without the codec.
    nested_serialization->enumerateStreams(settings, callback, data);
}

void SerializationQuantizedVector::serializeBinaryBulkStatePrefix(
    const IColumn & column, SerializeBinaryBulkSettings & settings, SerializeBinaryBulkStatePtr & state) const
{
    if (!is_product_quantization)
    {
        nested_serialization->serializeBinaryBulkStatePrefix(column, settings, state);
        return;
    }

    auto state_pq = std::make_shared<SerializedStateProductQuantization>();
    nested_serialization->serializeBinaryBulkStatePrefix(column, settings, state_pq->nested);
    if (const auto * codebook = settings.product_quantization_codebook)
    {
        if (codebook->size() * sizeof(float) != codebook_bytes)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Passed a PQ codebook of {} floats for a codebook of {} bytes",
                codebook->size(), codebook_bytes);
        state_pq->codebook = *codebook;
        state_pq->trained = true;
    }
    state = std::move(state_pq);
}

void SerializationQuantizedVector::serializeBinaryBulkWithMultipleStreams(
    const IColumn & column,
    size_t offset,
    size_t limit,
    SerializeBinaryBulkSettings & settings,
    SerializeBinaryBulkStatePtr & state) const
{
    SerializedStateProductQuantization * state_pq = is_product_quantization ? assert_cast<SerializedStateProductQuantization *>(state.get()) : nullptr;

    /// Full-precision data, written exactly like a plain Array column (uses the array state from the prefix).
    SerializeBinaryBulkStatePtr & nested_state = is_product_quantization ? state_pq->nested : state;
    nested_serialization->serializeBinaryBulkWithMultipleStreams(column, offset, limit, settings, nested_state);

    /// The codes (and codebook) are written only into on-disk parts, never into transport (Native) streams: in Native
    /// the column is reconstructed from its type name alone, so a reader would not consume them and the stream desyncs.
    if (settings.native_format)
        return;

    size_t count = limit;
    if (count == 0 || offset + count > column.size())
        count = column.size() - offset;

    const float * codebook = nullptr;
    if (is_product_quantization)
    {
        /// Train the codebook once, on rows spread over the part's first block (an INSERT's whole block), then reuse it.
        if (!state_pq->trained)
        {
            state_pq->codebook = trainCodebook(column, offset, column.size() - offset);
            state_pq->trained = true;
        }
        codebook = state_pq->codebook.data();
    }

    auto codes_column = encodeCodes(column, offset, count, codebook);
    SerializeBinaryBulkStatePtr codes_state;
    codes_serialization->serializeBinaryBulkWithMultipleStreams(*codes_column, 0, codes_column->size(), settings, codes_state);
}

void SerializationQuantizedVector::deserializeBinaryBulkWithMultipleStreams(
    IColumn & column,
    size_t limit,
    DeserializeBinaryBulkSettings & settings,
    DeserializeBinaryBulkStatePtr & state,
    SubstreamsCache * cache) const
{
    /// Only a Compact part interleaves the codes with this granule's array bytes, so only there can the array streams
    /// be left mid-granule. Wide gives each substream its own file, and Native writes no codes at all.
    if (settings.data_part_type != MergeTreeDataPartType::Compact)
    {
        nested_serialization->deserializeBinaryBulkWithMultipleStreams(column, limit, settings, state, cache);
        return;
    }

    /// A Compact reader may skip the per-granule seek and inherit the stream position, which the unread codes make
    /// wrong. Re-assert it absolutely from this granule's mark; a no-op when already positioned.
    if (settings.seek_stream_to_current_mark_callback)
    {
        settings.path.push_back(Substream::ArraySizes);
        settings.seek_stream_to_current_mark_callback(settings.path);
        settings.path.pop_back();

        nested_serialization->deserializeBinaryBulkWithMultipleStreams(column, limit, settings, state, cache);
        return;
    }

    /// No marks to seek to, so consume this granule's codes instead. Only valid if the nested read actually advanced
    /// the stream: served from the substreams cache it does not, and consuming then would itself desync it.
    settings.path.push_back(Substream::ArraySizes);
    const ReadBuffer * array_stream = settings.getter(settings.path);
    settings.path.pop_back();
    const size_t bytes_before = array_stream ? array_stream->count() : 0;

    nested_serialization->deserializeBinaryBulkWithMultipleStreams(column, limit, settings, state, cache);

    if (!array_stream || array_stream->count() == bytes_before)
        return;

    /// Consume this granule's codes through the codes serialization rather than by byte arithmetic;
    /// a no-op if the getter has no codes stream.
    auto codes = codes_type->createColumn();
    DeserializeBinaryBulkStatePtr codes_state;
    codes_serialization->deserializeBinaryBulkWithMultipleStreams(
        *codes, limit, settings, codes_state, /*cache=*/nullptr);
}

void SerializationQuantizedVector::serializeBinaryBulkStateSuffix(
    SerializeBinaryBulkSettings & settings, SerializeBinaryBulkStatePtr & state) const
{
    if (!is_product_quantization)
    {
        nested_serialization->serializeBinaryBulkStateSuffix(settings, state);
        return;
    }

    auto * state_pq = assert_cast<SerializedStateProductQuantization *>(state.get());
    nested_serialization->serializeBinaryBulkStateSuffix(settings, state_pq->nested);

    if (settings.native_format)
        return;

    /// Write the trained codebook once for the whole part (a single FixedString value in the `product_quantization_codebook` substream).
    auto codebook_column = ColumnFixedString::create(codebook_bytes);
    auto & chars = codebook_column->getChars();
    chars.resize_fill(codebook_bytes, 0);
    if (state_pq->trained)
        std::memcpy(chars.data(), state_pq->codebook.data(), codebook_bytes);

    SerializeBinaryBulkStatePtr codebook_state;
    codebook_serialization->serializeBinaryBulkWithMultipleStreams(*codebook_column, 0, 1, settings, codebook_state);
}

size_t SerializationQuantizedVector::getMaxTrainingVectors() const
{
    const size_t budget_vectors = std::max<size_t>(1, PRODUCT_QUANTIZATION_MAX_TRAINING_BYTES / (params.dimensions * sizeof(float)));
    return std::min(PRODUCT_QUANTIZATION_MAX_TRAINING_VECTORS, budget_vectors);
}

size_t SerializationQuantizedVector::getTrainingSampleSize() const
{
    return std::min(getMaxTrainingVectors(), PRODUCT_QUANTIZATION_TRAINING_SAMPLE_SIZE);
}

size_t SerializationQuantizedVector::appendTrainingVector(const IColumn & column, size_t row, VectorWithMemoryTracking<float> & out) const
{
    /// A constant vector expression (e.g. `INSERT INTO t SELECT [1., ...] FROM numbers(N)`) could reach the serializer as
    /// a `ColumnConst`: all its rows are the one value of its nested column.
    const IColumn * data = &column;
    size_t data_row = row;
    if (const auto * col_const = typeid_cast<const ColumnConst *>(&column))
    {
        data = &col_const->getDataColumn();
        data_row = 0;
    }
    const auto * col_arr = typeid_cast<const ColumnArray *>(data);
    if (!col_arr)
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Column with a Quantized codec must be an Array");

    std::vector<float> buf;
    const float uint8_shift = quantizedCodecShiftsUInt8(params.method) ? QUANTIZED_CODEC_UINT8_SHIFT : 0.0f;
    readVectorRow(*col_arr, data_row, uint8_shift, buf);
    if (buf.size() == params.dimensions)
        out.insert(out.end(), buf.begin(), buf.end());
    return buf.size();
}

VectorWithMemoryTracking<float> SerializationQuantizedVector::trainCodebook(const float * vectors, size_t n, const std::function<void()> & check_cancelled) const
{
    return ProductQuantizer::trainCodebook(vectors, n, params.dimensions, params.m, params.bits, /*seed=*/ 0, check_cancelled);
}

VectorWithMemoryTracking<float> SerializationQuantizedVector::trainCodebook(const IColumn & column, size_t offset, size_t rows) const
{
    const size_t n = std::min(rows, getTrainingSampleSize());
    VectorWithMemoryTracking<float> flat;
    flat.reserve(n * params.dimensions);
    for (size_t i = 0; i < n; ++i)
    {
        const size_t row = offset + i * rows / n;
        if (const size_t size = appendTrainingVector(column, row, flat); size != params.dimensions)
            throw Exception(ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH,
                "Vector at row {} has {} elements but the Quantize codec was declared with {} dimensions",
                row, size, params.dimensions);
    }
    return trainCodebook(flat.data(), n, [] { CurrentThread::checkIfNotCancelled(); });
}

ColumnPtr SerializationQuantizedVector::encodeCodes(const IColumn & column, size_t offset, size_t count, const float * codebook) const
{
    /// Materialize a possible `ColumnConst` (e.g. from a constant vector expression in an INSERT) before the cast; a
    /// no-op for an already-full column.
    const auto full = column.convertToFullColumnIfConst();
    const auto * col_arr = typeid_cast<const ColumnArray *>(full.get());
    if (!col_arr)
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Column with a Quantized codec must be an Array");

    auto result = ColumnFixedString::create(bytes_per_vector);
    auto & chars = result->getChars();
    chars.resize_fill(count * bytes_per_vector, 0);

    /// Build the encoder once and reuse it for every row, so the per-codebook setup (pq) or the deterministic projection
    /// (the data-independent methods) is not recomputed per row.
    ProductQuantizer::EncoderPtr encoder_pq;
    VectorQuantizer::EncoderPtr encoder_flat;
    if (is_product_quantization)
        encoder_pq = ProductQuantizer::createEncoder(codebook, params.dimensions, params.m, params.bits);
    else
        encoder_flat = VectorQuantizer::createEncoder(params.method, params.dimensions, params.bits);

    std::vector<float> buf;
    const float uint8_shift = quantizedCodecShiftsUInt8(params.method) ? QUANTIZED_CODEC_UINT8_SHIFT : 0.0f;
    for (size_t i = 0; i < count; ++i)
    {
        readVectorRow(*col_arr, offset + i, uint8_shift, buf);
        if (buf.size() != params.dimensions)
            throw Exception(ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH,
                "Vector at row {} has {} elements but the Quantize codec was declared with {} dimensions",
                offset + i, buf.size(), params.dimensions);

        char * dst = reinterpret_cast<char *>(&chars[i * bytes_per_vector]);
        if (is_product_quantization)
            ProductQuantizer::encode(*encoder_pq, buf.data(), dst);
        else
            VectorQuantizer::encode(*encoder_flat, buf.data(), dst);
    }

    return result;
}

void checkNoQuantizedCodec(const NamesAndTypesList & columns, const String & engine_name)
{
    for (const auto & column : columns)
    {
        const bool has_quantized_codec = anyInTypeTree(*column.type, [](const IDataType & type)
        {
            return typeid_cast<const SerializationQuantizedVector *>(type.getCustomSerialization()) != nullptr;
        });
        if (has_quantized_codec)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Engine {} doesn't support the Quantized codec of column {}",
                engine_name, backQuote(column.name));
    }
}

}
