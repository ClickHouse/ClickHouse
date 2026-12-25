#pragma once

#include <Core/MergeTreeSerializationEnums.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <base/unit.h>

namespace DB
{

class ColumnString;

struct DeserializeBinaryBulkStateStringWithoutSizeStream : public ISerialization::DeserializeBinaryBulkState
{
    /// Whether full string data is required during deserialization
    bool need_string_data = false;

    ISerialization::DeserializeBinaryBulkStatePtr cloneImpl(ISerialization::DeserializeBinaryBulkStateCloneContext &) const override;
};

class SerializationString final : public ISerialization
{
private:
    explicit SerializationString(MergeTreeStringSerializationVersion version_ = MergeTreeStringSerializationVersion::SINGLE_STREAM);

public:
    /// Arbitrary guard against absurd sizes from corrupted input, large enough for any real string.
    static constexpr size_t MAX_STRING_SIZE = 16_GiB;

    /// Throws `TOO_LARGE_STRING_SIZE` if a string of `size` bytes is over the limits of the binary format:
    /// `format_binary_max_string_size`, a user-facing limit that can be disabled by setting it to `0`, and
    /// `MAX_STRING_SIZE`, a hard limit that is always enforced. A size that comes from the data has to pass
    /// it before it is used to resize anything.
    static void checkStringSize(UInt64 size, const FormatSettings & settings);

    static UInt128 getHash(MergeTreeStringSerializationVersion version_);
    static SerializationPtr create(MergeTreeStringSerializationVersion version_ = MergeTreeStringSerializationVersion::SINGLE_STREAM);

    /// Whether a resolved subcolumn is really the string lengths, which its name alone cannot tell.
    /// Covers both the stored size stream and the virtual one computed from the data.
    static bool isStringSizesSubcolumn(const SubstreamPath & path);

    void serializeBinary(const Field & field, WriteBuffer & ostr, const FormatSettings & settings) const override;
    void deserializeBinary(Field & field, ReadBuffer & istr, const FormatSettings & settings) const override;
    void serializeBinary(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const override;
    void serializeBinaryRange(const IColumn & column, size_t begin, size_t end, WriteBuffer & ostr, const FormatSettings & settings) const override;
    [[nodiscard]] bool hasFastSerializeBinaryRange() const override;
    void deserializeBinary(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const override;
    void deserializeBinary(std::string_view & value, std::string_view & input, const FormatSettings & settings) const;

    void enumerateStreams(EnumerateStreamsSettings & settings, const StreamCallback & callback, const SubstreamData & data) const override;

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

    void deserializeBinaryBulkStatePrefix(DeserializeBinaryBulkSettings & settings, DeserializeBinaryBulkStatePtr & state, SubstreamsDeserializeStatesCache * cache) const override;

    void serializeBinaryBulk(const IColumn & column, WriteBuffer & ostr, size_t offset, size_t limit) const override;
    void deserializeBinaryBulk(IColumn & column, ReadBuffer & istr, size_t limit, double avg_value_size_hint) const override;

    void serializeText(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;
    void deserializeWholeText(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;
    bool tryDeserializeWholeText(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;

    void serializeTextEscaped(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;
    void deserializeTextEscaped(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;
    bool tryDeserializeTextEscaped(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;

    void serializeTextQuoted(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;
    void deserializeTextQuoted(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;
    bool tryDeserializeTextQuoted(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;

    void serializeTextJSON(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;
    void deserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;
    bool tryDeserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;

    void serializeTextXML(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;

    void serializeTextCSV(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;
    void deserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;
    bool tryDeserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;
    void serializeTextHive(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;

    void serializeTextMarkdown(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;

private:
    MergeTreeStringSerializationVersion version;

    /// dispatch helpers for enumerateStreams
    void enumerateStreamsWithSize(EnumerateStreamsSettings & settings, const StreamCallback & callback, const SubstreamData & data) const;
    void enumerateStreamsWithoutSize(EnumerateStreamsSettings & settings, const StreamCallback & callback, const SubstreamData & data) const;

    /// dispatch helpers for serializeBinaryBulkWithMultipleStreams
    void serializeBinaryBulkWithSizeStream(
        const IColumn & column,
        size_t offset,
        size_t limit,
        SerializeBinaryBulkSettings & settings,
        SerializeBinaryBulkStatePtr & state) const;
    void serializeBinaryBulkWithoutSizeStream(
        const IColumn & column,
        size_t offset,
        size_t limit,
        SerializeBinaryBulkSettings & settings,
        SerializeBinaryBulkStatePtr & state) const;

    /// dispatch helpers for deserializeBinaryBulkWithMultipleStreams
    /// Reads the size/offset stream (branching on position_independent_encoding), appends the read
    /// offsets to column's offsets, and returns the number of data bytes to read next.
    /// Precondition: settings.path.back() == Substream::StringSizes.
    size_t deserializeStringOffsetsAndGetDataSize(
        ColumnString & column,
        size_t limit,
        DeserializeBinaryBulkSettings & settings,
        SubstreamsCache * cache) const;
    void deserializeBinaryBulkWithSizeStream(
        IColumn & column,
        size_t limit,
        DeserializeBinaryBulkSettings & settings,
        SubstreamsCache * cache) const;
    void deserializeBinaryBulkWithoutSizeStream(
        IColumn & column,
        size_t limit,
        DeserializeBinaryBulkSettings & settings,
        DeserializeBinaryBulkStatePtr & state,
        SubstreamsCache * cache) const;

    /// Reads the sizes of up to `limit` values from the stream of sizes, which `settings.path` points to,
    /// or takes them from the substreams cache. Returns the column of the sizes and the number of the values
    /// read: their sizes are the last ones in the column. Returns no column if there is no such stream.
    static std::pair<ColumnPtr, size_t> deserializeStringSizes(
        size_t limit,
        DeserializeBinaryBulkSettings & settings,
        SubstreamsCache * cache);

    /// Reads the values into a `ColumnReplicated`, storing the repeated ones once, see `StringDeduplicator`.
    void deserializeBinaryBulkDeduplicated(
        IColumn & column,
        size_t limit,
        DeserializeBinaryBulkSettings & settings,
        SubstreamsCache * cache) const;
};

}
