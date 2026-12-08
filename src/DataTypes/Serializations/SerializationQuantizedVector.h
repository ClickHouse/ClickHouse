#pragma once

#include <DataTypes/Serializations/SerializationWrapper.h>
#include <Compression/CompressionCodecQuantized.h>
#include <Core/NamesAndTypes.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

class IDataType;

/// Serialization of a dense vector column (e.g. `Array(Float32)`) that is encoded with a `Quantized(...)` codec.
///
/// On top of the normal array streams (that contain the original, full-precision vectors), it writes one extra
/// stream storing a compact quantized code. The codes is exposed as subcolumn `<column>.quantized` of type
/// `FixedString(bytesPerVector)`. The code stream is only read when the subcolumn is explicitly requested.
///
/// Used by vector search to rank vectors quickly by reading only `<column>.quantized` + rescoring the
/// result vectors against the full-precision vectors, i.e. reading `<column>`.
class SerializationQuantizedVector final : public SerializationWrapper
{
public:
    SerializationQuantizedVector(const SerializationPtr & nested_, const QuantizedCodecParams & params_);

    static constexpr auto subcolumn_name = "quantized";

    /// Only for the `pq` method: the codebook, exposed as the subcolumn `<column>.product_quantization_codebook`.
    static constexpr auto product_quantization_subcolumn_name = "product_quantization_codebook";

    /// This is a per-column custom serialization attached directly (not via ISerialization::pooled), so its
    /// cached_hash is never set. It must not be pooled: getHash() would fire "Hash is not set for serialization".
    bool supportsPooling() const override { return false; }

    /// Configured from the codec, not from the type, so the identity carries the parameters.
    String getCustomSerializationIdentity() const override;

    void enumerateStreams(
        EnumerateStreamsSettings & settings,
        const StreamCallback & callback,
        const SubstreamData & data) const override;

    /// Overridden only for `pq` (a trained codebook needs per-part write state); other methods keep the stateless path.
    void serializeBinaryBulkStatePrefix(
        const IColumn & column,
        SerializeBinaryBulkSettings & settings,
        SerializeBinaryBulkStatePtr & state) const override;

    void serializeBinaryBulkWithMultipleStreams(
        const IColumn & column,
        size_t offset,
        size_t limit,
        SerializeBinaryBulkSettings & settings,
        SerializeBinaryBulkStatePtr & state) const override;

    void serializeBinaryBulkStateSuffix(
        SerializeBinaryBulkSettings & settings,
        SerializeBinaryBulkStatePtr & state) const override;

    void deserializeBinaryBulkWithMultipleStreams(
        IColumn & column,
        size_t limit,
        DeserializeBinaryBulkSettings & settings,
        DeserializeBinaryBulkStatePtr & state,
        SubstreamsCache * cache) const override;

    bool isProductQuantization() const { return is_product_quantization; }
    size_t getDimensions() const { return params.dimensions; }
    size_t getBytesPerVector() const { return bytes_per_vector; }

    /// The rest is `pq` only.
    size_t getCodebookBytes() const { return codebook_bytes; }

    /// The maximum number of training vectors (by count and by bytes).
    size_t getMaxTrainingVectors() const;

    /// The number of vectors a codebook is trained on, unless fewer are available: `getMaxTrainingVectors` or fewer, by
    /// the number of centroids.
    size_t getTrainingSampleSize() const;

    /// Append the `dimensions` floats of the vector at `row` of `column`, converted as for encoding.
    void appendTrainingVector(const IColumn & column, size_t row, VectorWithMemoryTracking<float> & out) const;

    /// Train a codebook on `n` vectors of `dimensions` floats each.
    VectorWithMemoryTracking<float> trainCodebook(const float * vectors, size_t n, const std::function<void()> & check_cancelled) const;

private:
    QuantizedCodecParams params;
    bool is_product_quantization;         /// trained Product Quantization (codebook + codes) vs data-independent codes
    size_t bytes_per_vector;
    DataTypePtr codes_type;               /// FixedString(bytes_per_vector)
    SerializationPtr codes_serialization; /// SerializationNamed(FixedString, "quantized", QuantizedCodes)

    /// `pq` only: the per-part trained codebook, written once per part as the `product_quantization_codebook` substream.
    size_t codebook_bytes = 0;            /// FixedString size of the flat codebook (ProductQuantization::codebookFloats * 4)
    DataTypePtr codebook_type;
    SerializationPtr codebook_serialization; /// SerializationNamed(FixedString, "product_quantization_codebook", ProductQuantizationCodebook)

    /// Encode rows [offset, offset + count) into a FixedString(bytes_per_vector) column. For `pq`, `codebook` is the
    /// trained centroids (`ProductQuantization`); for the data-independent methods it is null.
    ColumnPtr encodeCodes(const IColumn & column, size_t offset, size_t count, const float * codebook) const;

    /// `pq` only: train a codebook on up to `getTrainingSampleSize` vectors spread evenly over rows [offset, offset + rows).
    VectorWithMemoryTracking<float> trainCodebook(const IColumn & column, size_t offset, size_t rows) const;
};

/// Throws ILLEGAL_COLUMN if a column, or a type nested in it, has the serialization of a `Quantized` codec.
void checkNoQuantizedCodec(const NamesAndTypesList & columns, const String & engine_name);

}
