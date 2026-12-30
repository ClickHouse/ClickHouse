#pragma once

#include <DataTypes/IDataType_fwd.h>
#include <DataTypes/Serializations/SimpleTextSerialization.h>

namespace DB
{

class ColumnArray;

class SerializationArray final : public SimpleTextSerialization
{
private:
    static void restoreArrayAfterFailedRead(IColumn & column, size_t initial_size);

    SerializationPtr nested;
    /// Used only for the defaults of null elements. Not part of the pool key: the key of the nested serialization already
    /// determines the default of its type.
    DataTypePtr nested_type;
    /// Cached `nested->supportsPooling`, so that the check is O(1) instead of a walk over the whole nested
    /// chain: `create` asks it of every level, which is quadratic in the depth for a deeply nested `Array`.
    bool nested_supports_pooling;
    bool nested_has_fast_binary_range;

    SerializationArray(const SerializationPtr & nested_, const DataTypePtr & nested_type_)
        : nested(nested_), nested_type(nested_type_), nested_supports_pooling(nested->supportsPooling())
        , nested_has_fast_binary_range(nested->hasFastSerializeBinaryRange())
    {
    }

public:
    static UInt128 getHash(const SerializationPtr & nested_);
    static SerializationPtr create(const SerializationPtr & nested_, const DataTypePtr & nested_type_);
    bool supportsPooling() const override { return nested_supports_pooling; }

    /// Whether a resolved subcolumn is really the array sizes, which its name alone cannot tell.
    /// `Map` sizes are the same substream, so this covers them too.
    static bool isArraySizesSubcolumn(const SubstreamPath & path);

    /// Same question for a column read request: is `<column>.size0` the outer array sizes, or a
    /// same-named subcolumn resolved from the data, as in Array(JSON)?
    static bool isTopLevelArraySizesSubcolumn(const NameAndTypePair & column);

    void serializeBinary(const Field & field, WriteBuffer & ostr, const FormatSettings & settings) const override;
    void deserializeBinary(Field & field, ReadBuffer & istr, const FormatSettings & settings) const override;
    void serializeBinary(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const override;
    void deserializeBinary(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const override;

    void serializeForHashCalculation(const IColumn & column, size_t row_num, WriteBuffer & ostr) const override;

    void serializeText(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;
    void deserializeText(IColumn & column, ReadBuffer & istr, const FormatSettings &, bool whole) const override;
    bool tryDeserializeText(IColumn & column, ReadBuffer & istr, const FormatSettings &, bool whole) const override;

    void serializeTextJSON(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;
    void deserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;
    bool tryDeserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;
    void serializeTextJSONPretty(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings, size_t indent) const override;

    void serializeTextXML(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;

    void serializeTextCSV(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;
    void deserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;
    bool tryDeserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;
    void serializeTextHive(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;

    /** Streaming serialization of arrays is arranged in a special way:
      * - elements placed in a row are written/read without array sizes;
      * - the sizes are written/read in a separate stream,
      * This is necessary, because when implementing nested structures, several arrays can have common sizes.
      */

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

    void serializeBinaryBulkWithMultipleStreams(
            const IColumn & column,
            size_t offset,
            size_t limit,
            SerializeBinaryBulkSettings & settings,
            SerializeBinaryBulkStatePtr & state) const override;

    void deserializeBinaryBulkWithMultipleStreams(
        IColumn & column,
        size_t limit,
        DeserializeBinaryBulkSettings & settings,
        DeserializeBinaryBulkStatePtr & state,
        SubstreamsCache * cache) const override;

    bool supportsRowRanges() const override { return nested->supportsRowRanges(); }

    static void serializeOffsetsBinaryBulk(const IColumn & offsets_column, size_t offset, size_t limit, SerializeBinaryBulkSettings & settings);
    static void serializeOffsetsBinaryBulk(const IColumn & offsets_column, size_t offset, size_t limit, WriteBuffer & stream, bool position_independent_encoding);
    static bool deserializeOffsetsBinaryBulk(IColumn & offsets_column, size_t limit, DeserializeBinaryBulkSettings & settings, SubstreamsCache * cache);
    static size_t deserializeOffsetsBinaryBulkAndGetNestedLimit(IColumn & offsets_column, size_t limit, DeserializeBinaryBulkSettings & settings, SubstreamsCache * cache);

    /// Calls `read_func`, which appends one array to `column`, and removes what it appended if it throws.
    template <typename ReadFunc>
    static void readArraySafe(IColumn & column, ReadFunc && read_func)
    {
        const size_t initial_size = column.size();
        try
        {
            read_func();
        }
        catch (...)
        {
            restoreArrayAfterFailedRead(column, initial_size);
            throw;
        }
    }

    struct SubcolumnCreator : public ISubcolumnCreator
    {
        const ColumnPtr offsets;

        explicit SubcolumnCreator(const ColumnPtr & offsets_) : offsets(offsets_) {}

        [[nodiscard]] DataTypePtr create(const DataTypePtr & prev) const override;
        [[nodiscard]] SerializationPtr create(const SerializationPtr & prev, const DataTypePtr &) const override;
        [[nodiscard]] ColumnPtr create(const ColumnPtr & prev, const DataTypePtr &) const override;
    };

    const SerializationPtr & getNestedSerialization() const { return nested; }

private:
    void deserializeElementsWithRowRanges(
        ColumnArray & column_array,
        size_t limit,
        DeserializeBinaryBulkSettings & settings,
        DeserializeBinaryBulkStatePtr & state,
        SubstreamsCache * cache) const;

    template <typename ReturnType>
    ReturnType deserializeTextJSONImpl(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const;
};

/// Converts the offsets of an array (a `ColumnArray::ColumnOffsets`) to the sizes of its elements.
ColumnPtr arrayOffsetsToSizes(const IColumn & column);

}
