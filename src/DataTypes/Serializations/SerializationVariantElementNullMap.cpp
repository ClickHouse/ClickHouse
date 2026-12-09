#include <Common/SipHash.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/Serializations/SerializationNumber.h>
#include <DataTypes/Serializations/SerializationVariant.h>
#include <DataTypes/Serializations/SerializationVariantElement.h>
#include <DataTypes/Serializations/SerializationVariantElementNullMap.h>
#include <IO/ReadHelpers.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

struct DeserializeBinaryBulkStateVariantElementNullMap : public ISerialization::DeserializeBinaryBulkState
{
    ISerialization::DeserializeBinaryBulkStatePtr discriminators_state;

    ISerialization::DeserializeBinaryBulkStatePtr cloneImpl(ISerialization::DeserializeBinaryBulkStateCloneContext & context) const override
    {
        auto new_state = std::make_shared<DeserializeBinaryBulkStateVariantElementNullMap>();
        new_state->discriminators_state = discriminators_state ? discriminators_state->clone(context) : nullptr;
        return new_state;
    }
};


UInt128 SerializationVariantElementNullMap::getHash(const String & variant_element_name_, ColumnVariant::Discriminator variant_discriminator_, size_t num_variants_, bool has_discriminators_mode_prefix_)
{
    SipHash hash;
    /// A different tag rather than one more field, so that the hashes of the serializations with the prefix do not change.
    hash.update(has_discriminators_mode_prefix_ ? "VariantElementNullMap" : "VariantElementNullMapWithoutDiscriminatorsModePrefix");
    hash.update(variant_element_name_.size());
    hash.update(variant_element_name_);
    hash.update(variant_discriminator_);
    hash.update(num_variants_);
    return hash.get128();
}

SerializationPtr SerializationVariantElementNullMap::create(
    const String & variant_element_name_,
    ColumnVariant::Discriminator variant_discriminator_,
    size_t num_variants_,
    bool has_discriminators_mode_prefix_)
{
    return ISerialization::pooled(
        getHash(variant_element_name_, variant_discriminator_, num_variants_, has_discriminators_mode_prefix_),
        [&] { return new SerializationVariantElementNullMap(variant_element_name_, variant_discriminator_, num_variants_, has_discriminators_mode_prefix_); });
}

void SerializationVariantElementNullMap::enumerateStreams(
    DB::ISerialization::EnumerateStreamsSettings & settings,
    const DB::ISerialization::StreamCallback & callback,
    const DB::ISerialization::SubstreamData &) const
{
    /// We will need stream for discriminators during deserialization.
    if (settings.use_specialized_prefixes_and_suffixes_substreams && has_discriminators_mode_prefix)
    {
        settings.path.push_back(Substream::VariantDiscriminatorsPrefix);
        callback(settings.path);
        settings.path.pop_back();
    }

    settings.path.push_back(Substream::VariantDiscriminators);
    callback(settings.path);
    settings.path.pop_back();
}

void SerializationVariantElementNullMap::serializeBinaryBulkStatePrefix(
    const IColumn &, SerializeBinaryBulkSettings &, SerializeBinaryBulkStatePtr &) const
{
    throw Exception(
        ErrorCodes::NOT_IMPLEMENTED, "Method serializeBinaryBulkStatePrefix is not implemented for SerializationVariantElementNullMap");
}

void SerializationVariantElementNullMap::serializeBinaryBulkStateSuffix(SerializeBinaryBulkSettings &, SerializeBinaryBulkStatePtr &) const
{
    throw Exception(
        ErrorCodes::NOT_IMPLEMENTED, "Method serializeBinaryBulkStateSuffix is not implemented for SerializationVariantElementNullMap");
}

void SerializationVariantElementNullMap::deserializeBinaryBulkStatePrefix(
    DeserializeBinaryBulkSettings & settings, DeserializeBinaryBulkStatePtr & state, SubstreamsDeserializeStatesCache * cache) const
{
    DeserializeBinaryBulkStatePtr discriminators_state = SerializationVariant::deserializeDiscriminatorsStatePrefix(
        settings,
        cache,
        has_discriminators_mode_prefix ? SerializationVariant::DiscriminatorsModePrefix::Present : SerializationVariant::DiscriminatorsModePrefix::Absent);
    if (!discriminators_state)
        return;

    auto variant_element_null_map_state = std::make_shared<DeserializeBinaryBulkStateVariantElementNullMap>();
    variant_element_null_map_state->discriminators_state = std::move(discriminators_state);
    state = std::move(variant_element_null_map_state);
}

void SerializationVariantElementNullMap::serializeBinaryBulkWithMultipleStreams(
    const IColumn &, size_t, size_t, SerializeBinaryBulkSettings &, SerializeBinaryBulkStatePtr &) const
{
    throw Exception(
        ErrorCodes::NOT_IMPLEMENTED,
        "Method serializeBinaryBulkWithMultipleStreams is not implemented for SerializationVariantElementNullMap");
}

void SerializationVariantElementNullMap::deserializeBinaryBulkWithMultipleStreams(
    IColumn & result_column,
    size_t limit,
    DeserializeBinaryBulkSettings & settings,
    DeserializeBinaryBulkStatePtr & state,
    SubstreamsCache * cache) const
{
    /// Deserialize discriminators from Variant column.
    settings.path.push_back(Substream::VariantDiscriminators);

    std::optional<size_t> variant_limit;
    size_t num_read_discriminators = 0;
    ColumnPtr discriminators;
    if (auto cached_column_with_num_read_rows = getColumnWithNumReadRowsFromSubstreamsCache(cache, settings.path))
    {
        std::tie(discriminators, num_read_discriminators) = *cached_column_with_num_read_rows;
    }
    else if (auto * discriminators_stream = settings.getter(settings.path))
    {
        auto * variant_element_null_map_state = checkAndGetState<DeserializeBinaryBulkStateVariantElementNullMap>(state);
        auto * discriminators_state = checkAndGetState<SerializationVariant::DeserializeBinaryBulkStateVariantDiscriminators>(
            variant_element_null_map_state->discriminators_state);

        /// Deserialize discriminators into a fresh column according to serialization mode.
        if (discriminators_state->mode.value == SerializationVariant::DiscriminatorsSerializationMode::BASIC)
        {
            auto mutable_discriminators = ColumnVariant::ColumnDiscriminators::create();
            SerializationNumber<ColumnVariant::Discriminator>::create()->deserializeBinaryBulk(
                *mutable_discriminators, *discriminators_stream, limit, 0);
            discriminators = std::move(mutable_discriminators);
        }
        else
        {
            auto mutable_discriminators = ColumnVariant::ColumnDiscriminators::create();
            variant_limit = SerializationVariantElement::deserializeCompactDiscriminators(
                *mutable_discriminators,
                variant_discriminator,
                limit,
                discriminators_stream,
                settings.continuous_reading,
                variant_element_null_map_state->discriminators_state,
                settings,
                num_variants,
                this);
            discriminators = std::move(mutable_discriminators);
        }

        num_read_discriminators = discriminators->size();
        addColumnWithNumReadRowsToSubstreamsCache(cache, settings.path, discriminators, num_read_discriminators);
    }
    else
    {
        /// There is no such stream or cached data, it means that there is no Variant column in this part (it could happen after alter table add column).
        /// In such cases columns are filled with default values, but for null-map column default value should be 1, not 0. Fill column with 1 here instead.
        auto & data = assert_cast<ColumnUInt8 &>(result_column).getData();
        data.resize_fill(data.size() + limit, 1);
        settings.path.pop_back();
        return;
    }
    settings.path.pop_back();

    size_t discriminators_offset = discriminators->size() - num_read_discriminators;

    auto & data = assert_cast<ColumnUInt8 &>(result_column).getData();
    /// Check if there are no such variant in read range.
    if (variant_limit && *variant_limit == 0)
    {
        data.resize_fill(data.size() + num_read_discriminators, 1);
    }
    /// Check if there is only our variant in read range.
    else if (variant_limit && *variant_limit == num_read_discriminators)
    {
        data.resize_fill(data.size() + num_read_discriminators, 0);
    }
    /// Iterate through new discriminators to calculate the null map of our variant.
    else
    {
        const auto & discriminators_data
            = assert_cast<const ColumnVariant::ColumnDiscriminators &>(*discriminators).getData();
        for (size_t i = discriminators_offset; i != discriminators_data.size(); ++i)
            data.push_back(discriminators_data[i] != variant_discriminator);
    }
}

SerializationVariantElementNullMap::VariantNullMapSubcolumnCreator::VariantNullMapSubcolumnCreator(
    const ColumnPtr & local_discriminators_,
    const String & variant_element_name_,
    ColumnVariant::Discriminator global_variant_discriminator_,
    ColumnVariant::Discriminator local_variant_discriminator_,
    size_t num_variants_,
    bool has_discriminators_mode_prefix_)
    : local_discriminators(local_discriminators_)
    , variant_element_name(variant_element_name_)
    , global_variant_discriminator(global_variant_discriminator_)
    , local_variant_discriminator(local_variant_discriminator_)
    , num_variants(num_variants_)
    , has_discriminators_mode_prefix(has_discriminators_mode_prefix_)
{
}

DataTypePtr SerializationVariantElementNullMap::VariantNullMapSubcolumnCreator::create(const DB::DataTypePtr &) const
{
    return std::make_shared<DataTypeUInt8>();
}

SerializationPtr SerializationVariantElementNullMap::VariantNullMapSubcolumnCreator::create(const DB::SerializationPtr &, const DataTypePtr &) const
{
    return SerializationVariantElementNullMap::create(variant_element_name, global_variant_discriminator, num_variants, has_discriminators_mode_prefix);
}

ColumnPtr SerializationVariantElementNullMap::VariantNullMapSubcolumnCreator::create(const DB::ColumnPtr &, const DataTypePtr &) const
{
    /// Iterate through discriminators and create null-map for our variant.
    auto null_map_col = ColumnUInt8::create();
    auto & null_map_data = null_map_col->getData();
    null_map_data.reserve(local_discriminators->size());
    const auto & local_discriminators_data = assert_cast<const ColumnVariant::ColumnDiscriminators &>(*local_discriminators).getData();
    for (auto local_discr : local_discriminators_data)
        null_map_data.push_back(local_discr != local_variant_discriminator);

    return null_map_col;
}

size_t SerializationVariantElementNullMap::allocatedBytes() const
{
    return sizeof(*this) + variant_element_name.capacity();
}

}
