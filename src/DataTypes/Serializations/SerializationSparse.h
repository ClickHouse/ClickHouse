#pragma once

#include <DataTypes/Serializations/SerializationNumber.h>
#include <DataTypes/Serializations/ISerialization.h>

namespace DB
{

/// Serialization for sparse representation.
/// Only '{serialize,deserialize}BinaryBulk' makes sense.
/// Format:
///   Values and offsets are written to separate substreams.
///   There are written only non-default values.
///
///   Offsets have position independent format: as i-th offset there
///   is written number of default values, that precedes the i-th non-default value.
///   Offsets are written in VarInt encoding.
///   Additionally at the end of every call of 'serializeBinaryBulkWithMultipleStreams'
///   there is written number of default values in the suffix of part of column,
///   that we currently writing. This value also marked with a flag, that means the end of portion of data.
///   This value is used, e.g. to allow independent reading of granules in MergeTree.
///
/// Sparse serialization of Nullable columns is supported too.
/// In that case NULL is used as implicit default value,
/// null map is not written but can be restored from offsets.
class SerializationSparse final : public ISerialization
{
private:
    explicit SerializationSparse(const SerializationPtr & nested_);

public:
    static UInt128 getHash(const SerializationPtr & nested_);
    static SerializationPtr create(const SerializationPtr & nested_);
    size_t allocatedBytes() const override;
    bool supportsPooling() const override { return nested->supportsPooling(); }

    KindStack getKindStack() const override;
    const SerializationPtr & getNested() const { return nested; }
    MutableColumnPtr createColumnForDeserialization(const IDataType & type) const override;

    void enumerateStreams(
        EnumerateStreamsSettings & settings,
        const StreamCallback & callback,
        const SubstreamData & data) const override;

    void serializeBinaryBulkStatePrefix(
        const IColumn & column,
        SerializeBinaryBulkSettings & settings,
        SerializeBinaryBulkStatePtr & state) const override;

    void serializeBinaryBulkStateSuffix(
        SerializeBinaryBulkSettings & settings,
        SerializeBinaryBulkStatePtr & state) const override;

    void deserializeBinaryBulkStatePrefix(
        DeserializeBinaryBulkSettings & settings,
        DeserializeBinaryBulkStatePtr & state,
        SubstreamsDeserializeStatesCache * cache) const override;

    /// Allows to write ColumnSparse and full columns in sparse serialization.
    void serializeBinaryBulkWithMultipleStreams(
        const IColumn & column,
        size_t offset,
        size_t limit,
        SerializeBinaryBulkSettings & settings,
        SerializeBinaryBulkStatePtr & state) const override;

    /// Allows to read only ColumnSparse.
    void deserializeBinaryBulkWithMultipleStreams(
        IColumn & column,
        size_t limit,
        DeserializeBinaryBulkSettings & settings,
        DeserializeBinaryBulkStatePtr & state,
        SubstreamsCache * cache) const override;

    void serializeBinary(const Field & field, WriteBuffer & ostr, const FormatSettings & settings) const override;
    void deserializeBinary(Field & field, ReadBuffer & istr, const FormatSettings & settings) const override;

    void serializeBinary(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const override;
    void deserializeBinary(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;

    void serializeTextEscaped(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;
    void deserializeTextEscaped(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;

    void serializeTextQuoted(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;
    void deserializeTextQuoted(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;

    void serializeTextCSV(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;
    void deserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;

    void serializeText(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;
    void deserializeWholeText(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;

    void serializeTextJSON(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;
    void deserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;

    void serializeTextXML(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const override;
    void serializeTextMarkdown(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const override;

    void serializeTextRaw(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const override;
    void deserializeTextRaw(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const override;

private:
    struct SubcolumnCreator : public ISubcolumnCreator
    {
        const ColumnPtr offsets;
        const size_t size;

        SubcolumnCreator(const ColumnPtr & offsets_, size_t size_)
            : offsets(offsets_), size(size_) {}

        [[nodiscard]] DataTypePtr create(const DataTypePtr & prev) const override { return prev; }
        [[nodiscard]] SerializationPtr create(const SerializationPtr & prev, const DataTypePtr &) const override;
        [[nodiscard]] ColumnPtr create(const ColumnPtr & prev, const DataTypePtr &) const override;
    };

    struct NullMapSubcolumnCreator : public ISubcolumnCreator
    {
        const ColumnPtr offsets;
        const size_t size;

        NullMapSubcolumnCreator(const ColumnPtr & offsets_, size_t size_)
            : offsets(offsets_), size(size_) {}

        [[nodiscard]] DataTypePtr create(const DataTypePtr & prev) const override { return prev; }
        [[nodiscard]] SerializationPtr create(const SerializationPtr & prev, const DataTypePtr &) const override { return prev; }
        [[nodiscard]] ColumnPtr create(const ColumnPtr & prev, const DataTypePtr &) const override;
    };

    template <typename Reader>
    void deserialize(IColumn & column, Reader && reader) const;

    /// Serialization of nested column.
    SerializationPtr nested;

    /// Serialization of null map.
    SerializationPtr sparse_null_map;
};


/// Special serialization that allows to read ".null" (which represents null map)
/// subcolumn from Nullable column written in Sparse serialziaton.
/// It modifies only 'enumerateStreams' and 'deserializeBinaryBulkWithMultipleStreams'
/// methods and builds a null map in full serialization from offset of Sparse column.
class SerializationSparseNullMap final : public SerializationNumber<UInt8>
{
private:
    /// Every row is NULL, also a stored one, as in `Nullable(Nothing)`.
    const bool only_null;

    explicit SerializationSparseNullMap(bool only_null_) : only_null(only_null_) {}

public:
    using Base = SerializationNumber<UInt8>;

    static UInt128 getHash(bool only_null_);
    static SerializationPtr create(bool only_null_);
    size_t allocatedBytes() const override;

    void serializeBinaryBulkStatePrefix(
        const IColumn & column,
        SerializeBinaryBulkSettings & settings,
        SerializeBinaryBulkStatePtr & state) const override;

    void serializeBinaryBulkStateSuffix(
        SerializeBinaryBulkSettings & settings,
        SerializeBinaryBulkStatePtr & state) const override;

    void serializeBinaryBulkWithMultipleStreams(
        const IColumn & column,
        size_t offset,
        size_t limit,
        SerializeBinaryBulkSettings & settings,
        SerializeBinaryBulkStatePtr & state) const override;

    void enumerateStreams(
        EnumerateStreamsSettings & settings,
        const StreamCallback & callback,
        const SubstreamData & data) const override;

    void deserializeBinaryBulkStatePrefix(
        DeserializeBinaryBulkSettings & settings,
        DeserializeBinaryBulkStatePtr & state,
        SubstreamsDeserializeStatesCache * cache) const override;

    void deserializeBinaryBulkWithMultipleStreams(
        IColumn & column,
        size_t limit,
        DeserializeBinaryBulkSettings & settings,
        DeserializeBinaryBulkStatePtr & state,
        SubstreamsCache * cache) const override;

private:
    static void assertSettings(const SerializeBinaryBulkSettings & settings);
};

struct SubstreamsCacheSparseOffsetsElement : public ISerialization::ISubstreamsCacheElement
{
    explicit SubstreamsCacheSparseOffsetsElement(
        ColumnPtr offsets_,
        size_t old_size_,
        size_t read_rows_)
        : offsets(std::move(offsets_))
        , old_size(old_size_)
        , read_rows(read_rows_)
    {
    }

    ColumnPtr offsets;
    size_t old_size = 0;
    size_t read_rows = 0;
};

}
