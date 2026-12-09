#pragma once

#include <DataTypes/Serializations/ISerialization.h>
#include <DataTypes/Serializations/SerializationVariantElement.h>
#include <DataTypes/Serializations/SerializationVariantElementNullMap.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}


/// Class for serializing/deserializing column with Variant type.
/// It supports both text and binary bulk serializations/deserializations.
///
/// During text serialization it checks discriminator of the current row and
/// uses corresponding text serialization of this variant.
///
/// During text deserialization it tries all variants deserializations
/// (using tryDeserializeText* methods of ISerialization) in predefined order
/// and inserts data in the first variant with succeeded deserialization.
///
/// During binary bulk serialization it transforms local discriminators
/// to global and serializes them into a separate stream VariantDiscriminators.
/// There are 2 modes of serialising discriminators:
/// Basic mode, when all discriminators are serialized as is row by row.
/// Compact mode, when we avoid writing the same discriminators in granules when there is
/// only one variant (or only NULLs) in the granule.
/// In compact mode we serialize granules in the following format:
/// <number of rows in granule><granule format><granule data>
/// There are 2 different formats of granule - plain and compact.
/// Plain format is used when there are different discriminators in this granule,
/// in this format all discriminators are serialized as is row by row.
/// Compact format is used when all discriminators are the same in this granule,
/// in this case only this single discriminator is serialized.
/// Each variant is serialized into a separate stream with path VariantElements/VariantElement
/// (VariantElements stream is needed for correct sub-columns creation). We store and serialize
/// variants in a sparse form (the size of a variant column equals to the number of its discriminator
/// in the discriminators column), so during deserialization the limit for each variant is
/// calculated according to discriminators column.
/// Offsets column is not serialized and stored only in memory.
///
/// The mode of discriminators is written as a prefix of the bulk serialization. The exception is
/// a serialization created without this prefix (see `DiscriminatorsModePrefix`): it always uses the
/// basic mode, so a column without rows is serialized to zero bytes.
///
/// During binary bulk deserialization we first deserialize discriminators from corresponding stream
/// and use them to calculate the limit for each variant. Each variant is deserialized from
/// corresponding stream using calculated limit. Offsets column is not deserialized and constructed
/// according to discriminators.
class SerializationVariant final : public ISerialization
{
public:
    struct DiscriminatorsSerializationMode
    {
        enum Value
        {
            BASIC = 0,    /// Store the whole discriminators column.
            COMPACT = 1,  /// Don't write discriminators in granule if all of them are the same.
        };

        static void checkMode(UInt64 mode)
        {
            if (mode > Value::COMPACT)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid version for SerializationVariant discriminators column.");
        }

        explicit DiscriminatorsSerializationMode(UInt64 mode) : value(static_cast<Value>(mode)) { checkMode(mode); }

        Value value;
    };

    /// Whether the bulk serialization starts with the mode of discriminators (a `UInt64`).
    ///
    /// The prefix is written even for a column without rows. It is a problem for a `Variant` nested into
    /// an alternative that was added to an existing `Variant` later, like the elements of `GeometryCollection`
    /// inside `Geometry`: in the formats where all alternatives are written one after another (the `Native`
    /// format and protocol, compact parts without marks of substreams) the prefix would appear in every
    /// column of the outer type, so the data written before the alternative was added could not be read,
    /// and the older versions could not read the new data even when the new alternative is not used.
    /// Without the prefix, an alternative without values takes no bytes, the same way as an array does.
    enum class DiscriminatorsModePrefix : UInt8
    {
        Present,
        /// Discriminators are always in the basic mode, and nothing is written in the prefix.
        Absent,
    };

    using VariantSerializations = VectorWithMemoryTracking<SerializationPtr>;
    using VariantTypes = VectorWithMemoryTracking<DataTypePtr>;

private:
    explicit SerializationVariant(
        const DataTypes & variant_types_,
        const VariantSerializations & variant_serializations_,
        const Names & variant_names_,
        const String & variant_name_,
        DiscriminatorsModePrefix discriminators_mode_prefix_);

public:
    static UInt128 getHash(
        const VariantSerializations & variant_serializations_,
        const String & variant_name_,
        DiscriminatorsModePrefix discriminators_mode_prefix_ = DiscriminatorsModePrefix::Present);
    static SerializationPtr create(
        const DataTypes & variant_types_,
        const VariantSerializations & variant_serializations_,
        const Names & variant_names_,
        const String & variant_name_,
        DiscriminatorsModePrefix discriminators_mode_prefix_ = DiscriminatorsModePrefix::Present);

    /// Whether a resolved subcolumn is really this variant, which its name alone cannot tell: a
    /// sibling element can flatten to the same name.
    static bool isElementSubcolumn(const SubstreamPath & path, const String & element_name);
    size_t allocatedBytes() const override;
    bool supportsPooling() const override;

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

    void serializeBinaryBulkWithMultipleStreamsAndUpdateVariantStatistics(
        const IColumn & column,
        size_t offset,
        size_t limit,
        SerializeBinaryBulkSettings & settings,
        SerializeBinaryBulkStatePtr & state,
        UnorderedMapWithMemoryTracking<String, size_t> & variants_statistics,
        size_t & total_size_of_variants) const;

    void deserializeBinaryBulkWithMultipleStreams(
        IColumn & column,
        size_t limit,
        DeserializeBinaryBulkSettings & settings,
        DeserializeBinaryBulkStatePtr & state,
        SubstreamsCache * cache) const override;

    void serializeBinary(const Field & field, WriteBuffer & ostr, const FormatSettings & settings) const override;
    void deserializeBinary(Field & field, ReadBuffer & istr, const FormatSettings & settings) const override;

    void serializeBinary(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const override;
    void deserializeBinary(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const override;

    void serializeForHashCalculation(const IColumn & column, size_t row_num, WriteBuffer & ostr) const override;

    void serializeTextEscaped(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const override;
    void deserializeTextEscaped(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const override;
    bool tryDeserializeTextEscaped(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const override;

    void serializeTextQuoted(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const override;
    void deserializeTextQuoted(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const override;
    bool tryDeserializeTextQuoted(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const override;

    void serializeText(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const override;
    void deserializeWholeText(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const override;
    bool tryDeserializeWholeText(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const override;

    void serializeTextCSV(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const override;
    void deserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const override;
    bool tryDeserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const override;

    void serializeTextJSON(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const override;
    void serializeTextJSONPretty(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings, size_t indent) const override;
    void deserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const override;
    bool tryDeserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const override;

    void serializeTextRaw(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const override;
    void deserializeTextRaw(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const override;
    bool tryDeserializeTextRaw(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const override;

    void serializeTextXML(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const override;

    /// Determine the order in which we should try to deserialize variants.
    /// In some cases the text representation of a value can be deserialized
    /// into several types (for example, almost all text values can be deserialized
    /// into String type), so we uses some heuristics to determine the more optimal order.
    /// The exception is the `GeometryCollection` alternative: it is tried after the alternatives
    /// that it can hold as members, so in `Geometry` it is the last one.
    static VectorWithMemoryTracking<size_t> getVariantsDeserializeTextOrder(const DataTypes & variant_types);

private:
    friend SerializationVariantElement;
    friend SerializationVariantElementNullMap;

    void addVariantElementToPath(SubstreamPath & path, size_t i) const;

    /// For each variant: true if the discriminators of the Variant at `path` are in storage but no stream of the variant is,
    /// e.g. the part was written before the variant was added to the type. Such a variant is read as empty.
    std::vector<bool> getVariantsAbsentInStorage(
        const std::function<bool(const SubstreamPath &)> & check_stream_exists,
        const SubstreamPath & path,
        const SerializationInfoPtr & serialization_info,
        bool use_specialized_prefixes_and_suffixes_substreams) const;

    /// The same for one variant.
    static bool isVariantAbsentInStorage(
        const std::function<bool(const SubstreamPath &)> & check_stream_exists,
        const SubstreamPath & path,
        const String & variant_element_name,
        const SubstreamData & variant_data,
        bool use_specialized_prefixes_and_suffixes_substreams);

    enum CompactDiscriminatorsGranuleFormat
    {
        PLAIN = 0,   /// Granule has different discriminators and they are serialized as is row by row.
        COMPACT = 1, /// Granule has single discriminator for all rows and it is serialized as single value.
    };

    struct DeserializeBinaryBulkStateVariantDiscriminators : public ISerialization::DeserializeBinaryBulkState
    {
        explicit DeserializeBinaryBulkStateVariantDiscriminators(UInt64 mode_) : mode(mode_)
        {
        }

        DiscriminatorsSerializationMode mode;

        /// Deserialize state of currently read granule in compact mode.
        CompactDiscriminatorsGranuleFormat granule_format = CompactDiscriminatorsGranuleFormat::PLAIN;
        size_t remaining_rows_in_granule = 0;
        ColumnVariant::Discriminator compact_discr = 0;

        ISerialization::DeserializeBinaryBulkStatePtr cloneImpl(ISerialization::DeserializeBinaryBulkStateCloneContext &) const override
        {
            return std::make_shared<DeserializeBinaryBulkStateVariantDiscriminators>(*this);
        }
    };

    static DeserializeBinaryBulkStatePtr deserializeDiscriminatorsStatePrefix(
        DeserializeBinaryBulkSettings & settings,
        SubstreamsDeserializeStatesCache * cache,
        DiscriminatorsModePrefix discriminators_mode_prefix = DiscriminatorsModePrefix::Present);

    std::vector<size_t> deserializeCompactDiscriminators(
        IColumn & discriminators_column,
        size_t limit,
        ReadBuffer * stream,
        bool continuous_reading,
        DeserializeBinaryBulkStateVariantDiscriminators & state,
        const DeserializeBinaryBulkSettings & settings) const;

    /// Reads the compact-discriminators granule header and validates the compact discriminator
    /// against num_variants when num_variants > 0.
    static void readDiscriminatorsGranuleStart(
        DeserializeBinaryBulkStateVariantDiscriminators & state,
        ReadBuffer * stream,
        size_t num_variants,
        const DeserializeBinaryBulkSettings & settings);

    /// Shared implementation for Escaped and Raw text deserialization.
    /// Checks for NULL representation in the raw buffer before escape processing
    /// (using three-path approach similar to `SerializationNullable`),
    /// then reads the field and tries to deserialize it as each variant.
    /// ReadField signature: void(String & field, ReadBuffer & buf).
    /// TryDeserializeVariant signature: bool(IColumn &, const SerializationPtr &, ReadBuffer &, const FormatSettings &).
    template <typename ReadField, typename TryDeserializeVariant>
    bool tryDeserializeTextEscapedOrRawImpl(
        IColumn & column, ReadBuffer & istr, const FormatSettings & settings,
        ReadField && read_field, TryDeserializeVariant && try_deserialize_variant) const;

    /// Try to deserialize the field as each variant type in priority order.
    /// Returns true if any variant matched.
    bool tryDeserializeVariantFromField(
        IColumn & column,
        const String & field,
        std::function<bool(IColumn & variant_column, const SerializationPtr & variant_serialization, ReadBuffer &, const FormatSettings &)> try_deserialize_nested,
        const FormatSettings & settings) const;

    bool tryDeserializeTextQuotedImpl(IColumn & column, const String & field, const FormatSettings & settings) const;
    bool tryDeserializeWholeTextImpl(IColumn & column, const String & field, const FormatSettings & settings) const;
    bool tryDeserializeTextCSVImpl(IColumn & column, const String & field, const FormatSettings & settings) const;
    bool tryDeserializeTextJSONImpl(IColumn & column, const String & field, const FormatSettings & settings) const;

    bool tryDeserializeImpl(
        IColumn & column,
        const String & field,
        std::function<bool(ReadBuffer &)> check_for_null,
        std::function<bool(IColumn & variant_column, const SerializationPtr & variant_serialization, ReadBuffer &, const FormatSettings &)> try_deserialize_nested,
        const FormatSettings & settings) const;

    VariantTypes variant_types;
    VariantSerializations variant_serializations;
    std::vector<String> variant_names;
    VectorWithMemoryTracking<size_t> deserialize_text_order;
    /// Name of Variant data type for better exception messages.
    String variant_name;
    DiscriminatorsModePrefix discriminators_mode_prefix;
};

}
