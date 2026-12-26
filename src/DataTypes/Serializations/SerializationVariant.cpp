#include <Common/SipHash.h>
#include <Formats/FormatSettings.h>
#include <DataTypes/Serializations/SerializationVariant.h>
#include <DataTypes/Serializations/SerializationVariantElement.h>
#include <DataTypes/Serializations/SerializationVariantElementNullMap.h>
#include <DataTypes/Serializations/SerializationNumber.h>
#include <DataTypes/Serializations/SerializationNullable.h>
#include <DataTypes/Serializations/SerializationNamed.h>
#include <DataTypes/DataTypeCustomGeo.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/NullableUtils.h>
#include <DataTypes/TypeTree.h>
#include <Columns/ColumnVariant.h>

#include <IO/ReadBuffer.h>
#include <IO/PeekableReadBuffer.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteHelpers.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadBufferFromString.h>
#include <Columns/IColumn.h>
#include <bitset>
#include <iterator>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int INCORRECT_DATA;
    extern const int CANNOT_READ_ALL_DATA;
}

/// Validate that a discriminator value is within bounds (< num_variants) or is NULL_DISCRIMINATOR.
/// Throws INCORRECT_DATA in native format (untrusted input) or LOGICAL_ERROR otherwise.
static void checkDiscriminatorValue(ColumnVariant::Discriminator discr, size_t num_variants, bool native_format)
{
    if (discr != ColumnVariant::NULL_DISCRIMINATOR && discr >= num_variants)
        throw Exception(
            native_format ? ErrorCodes::INCORRECT_DATA : ErrorCodes::LOGICAL_ERROR,
            "Invalid discriminator value {} (num_variants = {})",
            static_cast<UInt32>(discr), num_variants);
}

UInt128 SerializationVariant::getHash(const VariantSerializations & variant_serializations_, const String & variant_name_)
{
    SipHash hash;
    hash.update("Variant");
    hash.update(variant_name_.size());
    hash.update(variant_name_);
    for (const auto & serialization : variant_serializations_)
        hash.update(serialization->getHash());
    return hash.get128();
}

struct SerializeBinaryBulkStateVariant : public ISerialization::SerializeBinaryBulkState
{
    explicit SerializeBinaryBulkStateVariant(UInt64 mode) : discriminators_mode(mode)
    {
    }

    SerializationVariant::DiscriminatorsSerializationMode discriminators_mode;
    std::vector<ISerialization::SerializeBinaryBulkStatePtr> variant_states;
};

struct DeserializeBinaryBulkStateVariant : public ISerialization::DeserializeBinaryBulkState
{
    ISerialization::DeserializeBinaryBulkStatePtr discriminators_state;
    std::vector<ISerialization::DeserializeBinaryBulkStatePtr> variant_states;
    std::vector<bool> variants_absent_in_storage;

    ISerialization::DeserializeBinaryBulkStatePtr cloneImpl(ISerialization::DeserializeBinaryBulkStateCloneContext & context) const override
    {
        auto new_state = std::make_shared<DeserializeBinaryBulkStateVariant>();
        new_state->discriminators_state = discriminators_state ? discriminators_state->clone(context) : nullptr;
        new_state->variant_states.reserve(variant_states.size());
        for (const auto & variant_state : variant_states)
            new_state->variant_states.push_back(variant_state ? variant_state->clone(context) : nullptr);
        new_state->variants_absent_in_storage = variants_absent_in_storage;
        return new_state;
    }
};

SerializationPtr SerializationVariant::create(const DataTypes & variant_types_, const VariantSerializations & variant_serializations_, const Names & variant_names_, const String & variant_name_)
{
    for (const auto & serialization : variant_serializations_)
    {
        if (!serialization->supportsPooling())
            return std::shared_ptr<ISerialization>(new SerializationVariant(variant_types_, variant_serializations_, variant_names_, variant_name_));
    }
    return ISerialization::pooled(getHash(variant_serializations_, variant_name_), [&] { return new SerializationVariant(variant_types_, variant_serializations_, variant_names_, variant_name_); });
}

bool SerializationVariant::isElementSubcolumn(const SubstreamPath & path, const String & element_name)
{
    return !path.empty() && path.back().type == Substream::VariantElement && path.back().variant_element_name == element_name;
}

SerializationVariant::SerializationVariant(
    const DataTypes & variant_types_,
    const VariantSerializations & variant_serializations_,
    const Names & variant_names_,
    const String & variant_name_)
    : variant_types(variant_types_.begin(), variant_types_.end())
    , variant_serializations(variant_serializations_)
    , variant_names(variant_names_)
    , deserialize_text_order(getVariantsDeserializeTextOrder(variant_types_))
    , deserialize_text_fallback_order(getVariantsDeserializeTextFallbackOrder(variant_types_))
    , variant_name(variant_name_)
{
    for (const auto & variant_type : variant_types)
    {
        if (anyInTypeTree(*variant_type, [](const IDataType & type) { return isDateTime64(type); }))
            has_datetime64_in_variants = true;

        if (anyInTypeTree(*variant_type, [](const IDataType & type)
            {
                const auto * tuple_type = typeid_cast<const DataTypeTuple *>(&type);
                return tuple_type && tuple_type->hasExplicitNames();
            }))
            has_named_tuple_in_variants = true;
    }
}

bool SerializationVariant::allowsISODateWrapperInJSON(const FormatSettings & settings) const
{
    return has_datetime64_in_variants || (has_named_tuple_in_variants && settings.json.ignore_unknown_keys_in_named_tuple);
}


void SerializationVariant::enumerateStreams(
    EnumerateStreamsSettings & settings,
    const StreamCallback & callback,
    const SubstreamData & data) const
{
    const auto * type_variant = data.type ? &assert_cast<const DataTypeVariant &>(*data.type) : nullptr;
    const auto * column_variant = data.column ? &assert_cast<const ColumnVariant &>(*data.column) : nullptr;
    const auto * variant_deserialize_state = data.deserialize_state ? checkAndGetState<DeserializeBinaryBulkStateVariant>(data.deserialize_state) : nullptr;

    auto discriminators_serialization = SerializationNamed::create(SerializationNumber<ColumnVariant::Discriminator>::create(), "discr", SubstreamType::NamedVariantDiscriminators);
    auto local_discriminators = column_variant ? column_variant->getLocalDiscriminatorsPtr() : nullptr;

    if (settings.use_specialized_prefixes_and_suffixes_substreams)
    {
        settings.path.push_back(Substream::VariantDiscriminatorsPrefix);
        callback(settings.path);
        settings.path.pop_back();
    }

    settings.path.push_back(Substream::VariantDiscriminators);
    auto discriminators_data = SubstreamData(discriminators_serialization)
                             .withType(type_variant ? make_intrusive<DataTypeNumber<ColumnVariant::Discriminator>>() : nullptr)
                             .withColumn(column_variant ? column_variant->getLocalDiscriminatorsPtr() : nullptr)
                             .withSerializationInfo(data.serialization_info);

    settings.path.back().data = discriminators_data;
    callback(settings.path);
    settings.path.pop_back();

    const auto variants_absent_in_storage = variant_deserialize_state
        ? variant_deserialize_state->variants_absent_in_storage
        : getVariantsAbsentInStorage(
              settings.check_stream_exists_callback, settings.path, data.serialization_info,
              settings.use_specialized_prefixes_and_suffixes_substreams);

    settings.path.push_back(Substream::VariantElements);
    settings.path.back().data = data;

    chassert(variant_serializations.size() <= std::numeric_limits<ColumnVariant::Discriminator>::max());
    for (ColumnVariant::Discriminator i = 0; i < static_cast<ColumnVariant::Discriminator>(variant_serializations.size()); ++i)
    {
        if (variants_absent_in_storage[i])
            continue;

        DataTypePtr type = type_variant ? type_variant->getVariant(i) : nullptr;
        const bool make_subcolumn_nullable = !type || canExtractedSubcolumnsBeInsideNullableOrLowCardinalityNullable(type);
        settings.path.back().creator = std::make_shared<SerializationVariantElement::VariantSubcolumnCreator>(
            local_discriminators,
            variant_names[i],
            i,
            column_variant ? column_variant->localDiscriminatorByGlobal(i) : i,
            make_subcolumn_nullable,
            nullptr,
            variant_serializations.size());

        auto variant_data = SubstreamData(variant_serializations[i])
                             .withType(type)
                             .withColumn(column_variant ? column_variant->getVariantPtrByGlobalDiscriminator(i) : nullptr)
                             .withSerializationInfo(data.serialization_info)
                             .withDeserializeState(variant_deserialize_state ? variant_deserialize_state->variant_states[i] : nullptr);

        addVariantElementToPath(settings.path, i);
        settings.path.back().data = variant_data;
        variant_serializations[i]->enumerateStreams(settings, callback, variant_data);
        settings.path.pop_back();
    }

    /// Variant subcolumns like variant.Type have type Nullable(Type), so we want to support reading null map subcolumn from it: variant.Type.null.
    /// Nullable column is created during deserialization of a variant subcolumn according to the discriminators, so we don't have actual Nullable
    /// serialization with null map subcolumn. To be able to read null map subcolumn from the variant subcolumn we use special serialization
    /// SerializationVariantElementNullMap.
    auto null_map_data = SubstreamData(SerializationNumber<UInt8>::create())
                             .withType(type_variant ? make_intrusive<DataTypeUInt8>() : nullptr)
                             .withColumn(column_variant ? ColumnUInt8::create() : nullptr);

    chassert(variant_serializations.size() <= std::numeric_limits<ColumnVariant::Discriminator>::max());
    for (ColumnVariant::Discriminator i = 0; i < static_cast<ColumnVariant::Discriminator>(variant_serializations.size()); ++i)
    {
        if (!canExtractedSubcolumnsBeInsideNullable(variant_types[i]))
            continue;

        settings.path.back().creator = std::make_shared<SerializationVariantElementNullMap::VariantNullMapSubcolumnCreator>(
            local_discriminators, variant_names[i], i, column_variant ? column_variant->localDiscriminatorByGlobal(i) : i, variant_serializations.size());
        settings.path.push_back(Substream::VariantElementNullMap);
        settings.path.back().variant_element_name = variant_names[i];
        settings.path.back().data = null_map_data;
        callback(settings.path);
        settings.path.pop_back();
    }

    settings.path.pop_back();
}

void SerializationVariant::serializeBinaryBulkStatePrefix(
    const IColumn & column,
    SerializeBinaryBulkSettings & settings,
    SerializeBinaryBulkStatePtr & state) const
{
    settings.path.push_back(settings.use_specialized_prefixes_and_suffixes_substreams ? Substream::VariantDiscriminatorsPrefix : Substream::VariantDiscriminators);
    auto * discriminators_stream = settings.getter(settings.path);
    settings.path.pop_back();

    if (!discriminators_stream)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Got empty stream for VariantDiscriminators in SerializationVariant::serializeBinaryBulkStatePrefix");

    UInt64 mode = settings.use_compact_variant_discriminators_serialization ? DiscriminatorsSerializationMode::COMPACT : DiscriminatorsSerializationMode::BASIC;
    writeBinaryLittleEndian(mode, *discriminators_stream);

    const ColumnVariant & col = assert_cast<const ColumnVariant &>(column);
    auto variant_state = std::make_shared<SerializeBinaryBulkStateVariant>(mode);
    variant_state->variant_states.resize(variant_serializations.size());

    settings.path.push_back(Substream::VariantElements);

    for (size_t i = 0; i < variant_serializations.size(); ++i)
    {
        addVariantElementToPath(settings.path, i);
        variant_serializations[i]->serializeBinaryBulkStatePrefix(col.getVariantByGlobalDiscriminator(i), settings, variant_state->variant_states[i]);
        settings.path.pop_back();
    }

    settings.path.pop_back();
    state = std::move(variant_state);
}


void SerializationVariant::serializeBinaryBulkStateSuffix(
    SerializeBinaryBulkSettings & settings,
    SerializeBinaryBulkStatePtr & state) const
{
    auto * variant_state = checkAndGetState<SerializeBinaryBulkStateVariant>(state);

    settings.path.push_back(Substream::VariantElements);
    for (size_t i = 0; i < variant_serializations.size(); ++i)
    {
        addVariantElementToPath(settings.path, i);
        variant_serializations[i]->serializeBinaryBulkStateSuffix(settings, variant_state->variant_states[i]);
        settings.path.pop_back();
    }
    settings.path.pop_back();
}


void SerializationVariant::deserializeBinaryBulkStatePrefix(
    DeserializeBinaryBulkSettings & settings,
    DeserializeBinaryBulkStatePtr & state,
    SubstreamsDeserializeStatesCache * cache) const
{
    DeserializeBinaryBulkStatePtr discriminators_state = deserializeDiscriminatorsStatePrefix(settings, cache);
    if (!discriminators_state)
        return;

    auto variant_state = std::make_shared<DeserializeBinaryBulkStateVariant>();
    variant_state->discriminators_state = discriminators_state;
    variant_state->variant_states.resize(variant_serializations.size());
    variant_state->variants_absent_in_storage = getVariantsAbsentInStorage(
        settings.check_stream_exists_callback, settings.path, nullptr, settings.use_specialized_prefixes_and_suffixes_substreams);

    settings.path.push_back(Substream::VariantElements);
    for (size_t i = 0; i < variant_serializations.size(); ++i)
    {
        if (variant_state->variants_absent_in_storage[i])
            continue;

        addVariantElementToPath(settings.path, i);
        variant_serializations[i]->deserializeBinaryBulkStatePrefix(settings, variant_state->variant_states[i], cache);
        settings.path.pop_back();
    }

    settings.path.pop_back();
    state = std::move(variant_state);
}

ISerialization::DeserializeBinaryBulkStatePtr SerializationVariant::deserializeDiscriminatorsStatePrefix(
    DeserializeBinaryBulkSettings & settings,
    SubstreamsDeserializeStatesCache * cache)
{
    settings.path.push_back(settings.use_specialized_prefixes_and_suffixes_substreams ? Substream::VariantDiscriminatorsPrefix : Substream::VariantDiscriminators);

    DeserializeBinaryBulkStatePtr discriminators_state = nullptr;
    if (auto cached_state = getFromSubstreamsDeserializeStatesCache(cache, settings.path))
    {
        discriminators_state = cached_state;
    }
    else if (auto * discriminators_stream = settings.getter(settings.path))
    {
        UInt64 mode = 0;
        readBinaryLittleEndian(mode, *discriminators_stream);
        discriminators_state = std::make_shared<DeserializeBinaryBulkStateVariantDiscriminators>(mode);
        addToSubstreamsDeserializeStatesCache(cache, settings.path, discriminators_state);

        if (settings.release_all_prefixes_streams && settings.release_stream_callback)
            settings.release_stream_callback(settings.path);
    }

    settings.path.pop_back();
    return discriminators_state;
}


void SerializationVariant::serializeBinaryBulkWithMultipleStreamsAndUpdateVariantStatistics(
    const IColumn & column,
    size_t offset,
    size_t limit,
    SerializeBinaryBulkSettings & settings,
    SerializeBinaryBulkStatePtr & state,
    UnorderedMapWithMemoryTracking<String, size_t> & variants_statistics,
    size_t & total_size_of_variants) const
{
    const ColumnVariant & col = assert_cast<const ColumnVariant &>(column);
    if (offset == 0)
        col.validateState();

    if (const size_t size = col.size(); limit == 0 || offset + limit > size)
        limit = size - offset;

    settings.path.push_back(Substream::VariantDiscriminators);
    auto * discriminators_stream = settings.getter(settings.path);
    settings.path.pop_back();

    if (!discriminators_stream)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Got empty stream for VariantDiscriminators in SerializationVariant::serializeBinaryBulkWithMultipleStreams");

    auto * variant_state = checkAndGetState<SerializeBinaryBulkStateVariant>(state);

    /// Even if there is no data to write, we still have to call nested serialization,
    /// because we might need to call the stream getter for all existing substreams even
    /// if nothing is written there. It's needed in Compact parts when we write
    /// marks per substreams inside the stream getter.
    if (limit == 0)
    {
        settings.path.push_back(Substream::VariantElements);
        for (size_t i = 0; i != variant_serializations.size(); ++i)
        {
            addVariantElementToPath(settings.path, i);
            variant_serializations[i]->serializeBinaryBulkWithMultipleStreams(col.getVariantByGlobalDiscriminator(i), col.getVariantByGlobalDiscriminator(i).size(), 0, settings, variant_state->variant_states[i]);
            settings.path.pop_back();
        }
        settings.path.pop_back();
        return;
    }

    /// Write number of rows in this granule in compact mode.
    if (variant_state->discriminators_mode.value == DiscriminatorsSerializationMode::COMPACT)
        writeVarUInt(UInt64(limit), *discriminators_stream);

    /// If column has only one none empty discriminators and no NULLs we don't need to
    /// calculate limits for variants and use provided offset/limit.
    if (auto non_empty_local_discr = col.getLocalDiscriminatorOfOneNoneEmptyVariantNoNulls())
    {
        auto non_empty_global_discr = col.globalDiscriminatorByLocal(*non_empty_local_discr);

        /// In compact mode write the format of the granule and single non-empty discriminator.
        if (variant_state->discriminators_mode.value == DiscriminatorsSerializationMode::COMPACT)
        {
            writeBinaryLittleEndian(UInt8(CompactDiscriminatorsGranuleFormat::COMPACT), *discriminators_stream);
            writeBinaryLittleEndian(non_empty_global_discr, *discriminators_stream);
        }
        /// For basic mode just serialize this discriminator limit times.
        else
        {
            for (size_t i = 0; i < limit; ++i)
                writeBinaryLittleEndian(non_empty_global_discr, *discriminators_stream);
        }

        settings.path.push_back(Substream::VariantElements);
        for (size_t i = 0; i != variant_serializations.size(); ++i)
        {
            addVariantElementToPath(settings.path, i);
            /// We can use the same offset/limit as for whole Variant column
            if (i == non_empty_global_discr)
            {
                const auto & variant_column = col.getVariantByGlobalDiscriminator(i);
                if (variant_column.size() < offset + limit)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Variant {} has less rows ({}) than expected rows to serialize ({})", variant_names[i], variant_column.size(), offset + limit);

                variant_serializations[i]->serializeBinaryBulkWithMultipleStreams(variant_column, offset, limit, settings, variant_state->variant_states[i]);
            }
            else
            {
                variant_serializations[i]->serializeBinaryBulkWithMultipleStreams(col.getVariantByGlobalDiscriminator(i), col.getVariantByGlobalDiscriminator(i).size(), 0, settings, variant_state->variant_states[i]);
            }
            settings.path.pop_back();
        }
        variants_statistics[variant_names[non_empty_global_discr]] += limit;
        total_size_of_variants += limit;
        settings.path.pop_back();
        return;
    }
    /// If column has only NULLs, just serialize NULL discriminators.
    if (col.hasOnlyNulls())
    {
        /// In compact mode write single NULL_DISCRIMINATOR.
        if (variant_state->discriminators_mode.value == DiscriminatorsSerializationMode::COMPACT)
        {
            writeBinaryLittleEndian(UInt8(CompactDiscriminatorsGranuleFormat::COMPACT), *discriminators_stream);
            writeBinaryLittleEndian(ColumnVariant::NULL_DISCRIMINATOR, *discriminators_stream);
        }
        /// In basic mode write NULL_DISCRIMINATOR limit times.
        else
        {
            for (size_t i = 0; i < limit; ++i)
                writeBinaryLittleEndian(ColumnVariant::NULL_DISCRIMINATOR, *discriminators_stream);
        }

        settings.path.push_back(Substream::VariantElements);
        for (size_t i = 0; i != variant_serializations.size(); ++i)
        {
            addVariantElementToPath(settings.path, i);
            variant_serializations[i]->serializeBinaryBulkWithMultipleStreams(col.getVariantByGlobalDiscriminator(i), col.getVariantByGlobalDiscriminator(i).size(), 0, settings, variant_state->variant_states[i]);
            settings.path.pop_back();
        }
        settings.path.pop_back();
        return;
    }

    /// If offset = 0 and limit == col.size() we don't need to calculate
    /// offsets and limits for variants and need to just serialize whole columns.
    if ((offset == 0 && limit == col.size()))
    {
        /// First, serialize discriminators.
        /// Here we are sure that column contains different discriminators, use plain granule format in compact mode.
        if (variant_state->discriminators_mode.value == DiscriminatorsSerializationMode::COMPACT)
            writeBinaryLittleEndian(UInt8(CompactDiscriminatorsGranuleFormat::PLAIN), *discriminators_stream);

        /// If local and global discriminators are the same, just serialize the column as is.
        if (col.hasGlobalVariantsOrder())
        {
            SerializationNumber<ColumnVariant::Discriminator>::create()->serializeBinaryBulk(col.getLocalDiscriminatorsColumn(), *discriminators_stream, offset, limit);
        }
        /// If local and global discriminators are different, we should convert local to global before serializing (because we don't serialize the mapping).
        else
        {
            const auto & local_discriminators = col.getLocalDiscriminators();
            for (size_t i = offset; i != offset + limit; ++i)
                writeBinaryLittleEndian(col.globalDiscriminatorByLocal(local_discriminators[i]), *discriminators_stream);
        }

        /// Second, serialize variants in global order.
        settings.path.push_back(Substream::VariantElements);
        for (size_t i = 0; i != variant_serializations.size(); ++i)
        {
            addVariantElementToPath(settings.path, i);
            variant_serializations[i]->serializeBinaryBulkWithMultipleStreams(col.getVariantByGlobalDiscriminator(i), 0, 0, settings, variant_state->variant_states[i]);
            size_t variant_size = col.getVariantByGlobalDiscriminator(i).size();
            variants_statistics[variant_names[i]] += variant_size;
            total_size_of_variants += variant_size;
            settings.path.pop_back();
        }
        settings.path.pop_back();
        return;
    }

    /// In general case we should iterate through local discriminators in range [offset, offset + limit] to serialize global discriminators and calculate offset/limit pair for each variant.
    const auto & local_discriminators = col.getLocalDiscriminators();
    const auto & offsets = col.getOffsets();
    std::vector<std::pair<size_t, size_t>> variant_offsets_and_limits(variant_serializations.size(), {0, 0});
    size_t end = offset + limit;
    std::bitset<ColumnVariant::MAX_NESTED_COLUMNS> non_empty_variants_in_range;
    ColumnVariant::Discriminator last_non_empty_variant_discr = 0;
    for (size_t i = offset; i < end; ++i)
    {
        auto global_discr = col.globalDiscriminatorByLocal(local_discriminators[i]);
        if (global_discr != ColumnVariant::NULL_DISCRIMINATOR)
        {
            /// If we see this discriminator for the first time, update offset
            if (!variant_offsets_and_limits[global_discr].second)
                variant_offsets_and_limits[global_discr].first = offsets[i];
            /// Update limit for this discriminator.
            ++variant_offsets_and_limits[global_discr].second;
            non_empty_variants_in_range.set(global_discr);
            last_non_empty_variant_discr = global_discr;
        }
    }

    /// In basic mode just serialize discriminators as is row by row.
    if (variant_state->discriminators_mode.value == DiscriminatorsSerializationMode::BASIC)
    {
        for (size_t i = offset; i < end; ++i)
            writeBinaryLittleEndian(col.globalDiscriminatorByLocal(local_discriminators[i]), *discriminators_stream);
    }
    /// In compact mode check if we have the same discriminator for all rows in this granule.
    /// First, check if all values in granule are NULLs.
    else if (non_empty_variants_in_range.none())
    {
        writeBinaryLittleEndian(UInt8(CompactDiscriminatorsGranuleFormat::COMPACT), *discriminators_stream);
        writeBinaryLittleEndian(ColumnVariant::NULL_DISCRIMINATOR, *discriminators_stream);
    }
    /// Then, check if there is only 1 variant and no NULLs in this granule.
    else if (non_empty_variants_in_range.count() == 1 && variant_offsets_and_limits[last_non_empty_variant_discr].second == limit)
    {
        writeBinaryLittleEndian(UInt8(CompactDiscriminatorsGranuleFormat::COMPACT), *discriminators_stream);
        writeBinaryLittleEndian(last_non_empty_variant_discr, *discriminators_stream);
    }
    /// Otherwise there are different discriminators in this granule.
    else
    {
        writeBinaryLittleEndian(UInt8(CompactDiscriminatorsGranuleFormat::PLAIN), *discriminators_stream);
        for (size_t i = offset; i < end; ++i)
            writeBinaryLittleEndian(col.globalDiscriminatorByLocal(local_discriminators[i]), *discriminators_stream);
    }

    /// Serialize variants in global order.
    settings.path.push_back(Substream::VariantElements);
    for (size_t i = 0; i != variant_serializations.size(); ++i)
    {
        const auto & variant_column = col.getVariantByGlobalDiscriminator(i);
        if (variant_column.size() < variant_offsets_and_limits[i].first + variant_offsets_and_limits[i].second)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Variant {} has less rows ({}) than expected rows to serialize ({})", variant_names[i], variant_column.size(), variant_offsets_and_limits[i].first + variant_offsets_and_limits[i].second);

        addVariantElementToPath(settings.path, i);
        variant_serializations[i]->serializeBinaryBulkWithMultipleStreams(
            col.getVariantByGlobalDiscriminator(i),
            variant_offsets_and_limits[i].second ? variant_offsets_and_limits[i].first : col.getVariantByGlobalDiscriminator(i).size(),
            variant_offsets_and_limits[i].second,
            settings,
            variant_state->variant_states[i]);
        variants_statistics[variant_names[i]] += variant_offsets_and_limits[i].second;
        total_size_of_variants += variant_offsets_and_limits[i].second;
        settings.path.pop_back();
    }
    settings.path.pop_back();
}

void SerializationVariant::serializeBinaryBulkWithMultipleStreams(
    const DB::IColumn & column,
    size_t offset,
    size_t limit,
    DB::ISerialization::SerializeBinaryBulkSettings & settings,
    DB::ISerialization::SerializeBinaryBulkStatePtr & state) const
{
    UnorderedMapWithMemoryTracking<String, size_t> tmp_statistics;
    size_t tmp_size = 0;
    serializeBinaryBulkWithMultipleStreamsAndUpdateVariantStatistics(column, offset, limit, settings, state, tmp_statistics, tmp_size);
}

void SerializationVariant::deserializeBinaryBulkWithMultipleStreams(
    IColumn & column,
    size_t limit,
    DeserializeBinaryBulkSettings & settings,
    DeserializeBinaryBulkStatePtr & state,
    SubstreamsCache * cache) const
{
    ColumnVariant & col = assert_cast<ColumnVariant &>(column);
    /// We always serialize Variant column with global variants order,
    /// so while deserialization column should be always with global variants order.
    if (!col.hasGlobalVariantsOrder())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to deserialize data into Variant column with not global variants order");

    if (col.getNumVariants() != variant_serializations.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Number of variants in column doesn't match number of variant serializations: {} != {}", col.getNumVariants(), variant_serializations.size());

    /// First, deserialize discriminators.
    settings.path.push_back(Substream::VariantDiscriminators);

    DeserializeBinaryBulkStateVariant * variant_state = nullptr;
    std::vector<size_t> variant_limits;

    size_t prev_size = col.getLocalDiscriminatorsColumn().size();
    if (insertDataFromSubstreamsCacheIfAny(cache, settings, col.getLocalDiscriminatorsColumn()))
    {
        variant_state = checkAndGetState<DeserializeBinaryBulkStateVariant>(state);
    }
    else if (auto * discriminators_stream = settings.getter(settings.path))
    {
        variant_state = checkAndGetState<DeserializeBinaryBulkStateVariant>(state);
        auto * discriminators_state = checkAndGetState<DeserializeBinaryBulkStateVariantDiscriminators>(variant_state->discriminators_state);

        /// Deserialize discriminators according to serialization mode.
        if (discriminators_state->mode.value == DiscriminatorsSerializationMode::BASIC)
        {
            SerializationNumber<ColumnVariant::Discriminator>::create()->deserializeBinaryBulk(
                col.getLocalDiscriminatorsColumn(), *discriminators_stream, limit, 0);
        }
        else
        {
            variant_limits = deserializeCompactDiscriminators(
                col.getLocalDiscriminatorsColumn(), limit, discriminators_stream, settings.continuous_reading,
                *discriminators_state, settings);
        }

        if (cache)
        {
            size_t num_read_discriminators = col.getLocalDiscriminatorsColumn().size() - prev_size;
            addColumnWithNumReadRowsToSubstreamsCache(cache, settings.path, col.getLocalDiscriminatorsColumn().getPtr(), num_read_discriminators);
        }
    }
    /// It may happen that there is no such stream, in this case just do nothing.
    else
    {
        settings.path.pop_back();
        return;
    }

    settings.path.pop_back();

    size_t discriminators_offset = prev_size;

    /// Second, calculate limits for each variant by iterating through new discriminators
    /// if we didn't do it during discriminators deserialization.
    if (variant_limits.empty())
    {
        variant_limits.resize(variant_serializations.size(), 0);
        /// Read-only access — use the const overload to avoid `chassert(use_count() == 1)`
        /// when the substream cache holds a reference to `local_discriminators`.
        const auto & discriminators_data = std::as_const(col).getLocalDiscriminators();

        for (size_t i = discriminators_offset ; i != discriminators_data.size(); ++i)
        {
            ColumnVariant::Discriminator discr = discriminators_data[i];
            if (discr != ColumnVariant::NULL_DISCRIMINATOR)
            {
                checkDiscriminatorValue(discr, variant_limits.size(), settings.native_format);
                ++variant_limits[discr];
            }
        }
    }

    /// Current variant sizes are the start offsets for the values read in the current range.
    std::vector<size_t> variant_offsets(variant_serializations.size());
    size_t num_non_empty_variants = 0;
    ColumnVariant::Discriminator last_non_empty_discr = 0;
    for (ColumnVariant::Discriminator i = 0; i != variant_serializations.size(); ++i)
    {
        /// Size-only read: a variant may already be referenced from the substreams cache.
        variant_offsets[i] = std::as_const(col).getVariantByLocalDiscriminator(i).size();
        if (variant_limits[i])
        {
            ++num_non_empty_variants;
            last_non_empty_discr = i;
        }
    }

    /// Now we can deserialize variants according to their limits.
    settings.path.push_back(Substream::VariantElements);
    for (size_t i = 0; i != variant_serializations.size(); ++i)
    {
        addVariantElementToPath(settings.path, i);
        if (!variant_state->variants_absent_in_storage[i])
            variant_serializations[i]->deserializeBinaryBulkWithMultipleStreams(
                col.getVariantByLocalDiscriminator(i), variant_limits[i],
                settings, variant_state->variant_states[i], cache);
        settings.path.pop_back();

        /// Verify that we deserialized the expected number of rows for this variant (size-only read,
        /// the nested serializer may have just cached this variant column).
        if (std::as_const(col).getVariantByLocalDiscriminator(i).size() < variant_offsets[i] + variant_limits[i])
            throw Exception(
                settings.native_format ? ErrorCodes::INCORRECT_DATA : ErrorCodes::LOGICAL_ERROR,
                "Size of variant {} is expected to be not less than {} according to discriminators, but it is {}",
                variant_names[i],
                variant_offsets[i] + variant_limits[i],
                std::as_const(col).getVariantByLocalDiscriminator(i).size());
    }
    settings.path.pop_back();

    /// Fill offsets column. Offsets index this reader's own variant sub-columns, so they are always
    /// recomputed here and never taken from the substreams cache. The discriminators, however, were
    /// stored into the cache above, so they are only read here and only through the const accessor.
    const auto & discriminators_data = std::as_const(col).getLocalDiscriminators();
    auto & offsets = col.getOffsets();
    size_t num_new_offsets = discriminators_data.size() - offsets.size();
    offsets.reserve(offsets.size() + num_new_offsets);
    /// If only NULLs were read, fill offsets with 0.
    if (num_non_empty_variants == 0)
    {
        offsets.resize_fill(discriminators_data.size(), 0);
    }
    /// If there is only 1 variant and no NULLs were read, fill offsets with sequential offsets of this variant.
    else if (num_non_empty_variants == 1 && variant_limits[last_non_empty_discr] == num_new_offsets)
    {
        size_t first_offset = variant_offsets[last_non_empty_discr];
        for (size_t i = 0; i != num_new_offsets; ++i)
            offsets.push_back(first_offset + i);
    }
    /// Otherwise iterate through discriminators and fill offsets accordingly.
    else
    {
        for (size_t i = offsets.size(); i != discriminators_data.size(); ++i)
        {
            ColumnVariant::Discriminator discr = discriminators_data[i];
            if (discr == ColumnVariant::NULL_DISCRIMINATOR)
                offsets.emplace_back();
            else
                offsets.push_back(variant_offsets[discr]++);
        }
    }

    col.validateState(/*allow_logical_error=*/ !settings.native_format);
}

std::vector<size_t> SerializationVariant::deserializeCompactDiscriminators(
    IColumn & discriminators_column,
    size_t limit,
    ReadBuffer * stream,
    bool continuous_reading,
    DeserializeBinaryBulkStateVariantDiscriminators & state,
    const DeserializeBinaryBulkSettings & settings) const
{
    auto & discriminators_data = assert_cast<ColumnVariant::ColumnDiscriminators &>(discriminators_column).getData();

    /// Reset state if we are reading from the start of the granule and not from the previous position in the file.
    if (!continuous_reading)
        state.remaining_rows_in_granule = 0;

    /// Calculate limits for variants during discriminators deserialization.
    std::vector<size_t> variant_limits(variant_serializations.size(), 0);

    while (limit)
    {
        /// If we read all rows from current granule, start reading the next one.
        if (state.remaining_rows_in_granule == 0)
        {
            if (stream->eof())
                return variant_limits;

            readDiscriminatorsGranuleStart(state, stream, variant_serializations.size(), settings);
        }

        size_t limit_in_granule = std::min(limit, state.remaining_rows_in_granule);
        if (state.granule_format == CompactDiscriminatorsGranuleFormat::COMPACT)
        {
            discriminators_data.resize_fill(discriminators_data.size() + limit_in_granule, state.compact_discr);

            if (state.compact_discr != ColumnVariant::NULL_DISCRIMINATOR)
                variant_limits[state.compact_discr] += limit_in_granule;
        }
        else
        {
            size_t start = discriminators_data.size();
            SerializationNumber<ColumnVariant::Discriminator>::deserializeBinaryBulk(discriminators_data, *stream, limit_in_granule);
            size_t num_read = discriminators_data.size() - start;
            if (num_read != limit_in_granule)
                throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA,
                    "Cannot read all discriminators in Variant granule. Expected: {}, got: {}", limit_in_granule, num_read);

            for (size_t i = start; i != discriminators_data.size(); ++i)
            {
                ColumnVariant::Discriminator discr = discriminators_data[i];
                if (discr != ColumnVariant::NULL_DISCRIMINATOR)
                {
                    checkDiscriminatorValue(discr, variant_limits.size(), settings.native_format);
                    ++variant_limits[discr];
                }
            }
        }

        state.remaining_rows_in_granule -= limit_in_granule;
        limit -= limit_in_granule;
    }

    return variant_limits;
}

void SerializationVariant::readDiscriminatorsGranuleStart(
    DeserializeBinaryBulkStateVariantDiscriminators & state,
    ReadBuffer * stream,
    size_t num_variants,
    const DeserializeBinaryBulkSettings & settings)
{
    UInt64 granule_size = 0;
    readVarUInt(granule_size, *stream);
    state.remaining_rows_in_granule = granule_size;
    UInt8 granule_format = 0;
    readBinaryLittleEndian(granule_format, *stream);
    if (granule_format != CompactDiscriminatorsGranuleFormat::COMPACT && granule_format != CompactDiscriminatorsGranuleFormat::PLAIN)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected format of compact discriminators granule: {}", UInt32(granule_format));

    state.granule_format = static_cast<CompactDiscriminatorsGranuleFormat>(granule_format);
    if (granule_format == CompactDiscriminatorsGranuleFormat::COMPACT)
    {
        readBinaryLittleEndian(state.compact_discr, *stream);
        checkDiscriminatorValue(state.compact_discr, num_variants, settings.native_format);
    }
}

void SerializationVariant::addVariantElementToPath(DB::ISerialization::SubstreamPath & path, size_t i) const
{
    path.push_back(Substream::VariantElement);
    path.back().variant_element_name = variant_names[i];
}

/// `settings.path` is `path` followed by the variant element, `has_discriminators` is shared by the variants of one Variant.
static bool isVariantAbsentInStorageImpl(
    const std::function<bool(const ISerialization::SubstreamPath &)> & check_stream_exists,
    const ISerialization::SubstreamPath & path,
    const ISerialization::SubstreamData & variant_data,
    ISerialization::EnumerateStreamsSettings & settings,
    std::optional<bool> & has_discriminators)
{
    bool has_streams = false;
    bool has_stream_in_storage = false;
    auto callback = [&](const ISerialization::SubstreamPath & substream_path)
    {
        if (has_stream_in_storage || ISerialization::isEphemeralSubcolumn(substream_path, substream_path.size()))
            return;

        has_streams = true;
        has_stream_in_storage = check_stream_exists(substream_path);
    };
    settings.path.back().data = variant_data;
    variant_data.serialization->enumerateStreams(settings, callback, variant_data);
    if (!has_streams || has_stream_in_storage)
        return false;

    /// Compact parts without substream marks report every stream as missing, the discriminators included.
    if (!has_discriminators)
    {
        ISerialization::SubstreamPath discriminators_path = path;
        discriminators_path.push_back(ISerialization::Substream::VariantDiscriminators);
        has_discriminators = check_stream_exists(discriminators_path);
    }
    return *has_discriminators;
}

static ISerialization::EnumerateStreamsSettings getVariantElementEnumerateSettings(
    const ISerialization::SubstreamPath & path, bool use_specialized_prefixes_and_suffixes_substreams)
{
    ISerialization::EnumerateStreamsSettings settings;
    settings.path = path;
    settings.path.push_back(ISerialization::Substream::VariantElements);
    settings.path.push_back(ISerialization::Substream::VariantElement);
    settings.use_specialized_prefixes_and_suffixes_substreams = use_specialized_prefixes_and_suffixes_substreams;
    return settings;
}

std::vector<bool> SerializationVariant::getVariantsAbsentInStorage(
    const std::function<bool(const SubstreamPath &)> & check_stream_exists,
    const SubstreamPath & path,
    const SerializationInfoPtr & serialization_info,
    bool use_specialized_prefixes_and_suffixes_substreams) const
{
    std::vector<bool> variants_absent_in_storage(variant_serializations.size());
    if (!check_stream_exists)
        return variants_absent_in_storage;

    auto settings = getVariantElementEnumerateSettings(path, use_specialized_prefixes_and_suffixes_substreams);
    std::optional<bool> has_discriminators;
    for (size_t i = 0; i != variant_serializations.size(); ++i)
    {
        settings.path.back().variant_element_name = variant_names[i];
        auto variant_data = SubstreamData(variant_serializations[i]).withType(variant_types[i]).withSerializationInfo(serialization_info);
        variants_absent_in_storage[i] = isVariantAbsentInStorageImpl(check_stream_exists, path, variant_data, settings, has_discriminators);
    }
    return variants_absent_in_storage;
}

bool SerializationVariant::isVariantAbsentInStorage(
    const std::function<bool(const SubstreamPath &)> & check_stream_exists,
    const SubstreamPath & path,
    const String & variant_element_name,
    const SubstreamData & variant_data,
    bool use_specialized_prefixes_and_suffixes_substreams)
{
    if (!check_stream_exists)
        return false;

    auto settings = getVariantElementEnumerateSettings(path, use_specialized_prefixes_and_suffixes_substreams);
    settings.path.back().variant_element_name = variant_element_name;
    std::optional<bool> has_discriminators;
    return isVariantAbsentInStorageImpl(check_stream_exists, path, variant_data, settings, has_discriminators);
}

void SerializationVariant::serializeBinary(const Field & /*field*/, WriteBuffer & /*ostr*/, const FormatSettings & /*settings*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method serializeBinary from a field is not implemented for SerializationVariant");
}

void SerializationVariant::deserializeBinary(Field & /*field*/, ReadBuffer & /*istr*/, const FormatSettings & /*settings*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method deserializeBinary to a field is not implemented for SerializationVariant");
}

void SerializationVariant::serializeBinary(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    const ColumnVariant & col = assert_cast<const ColumnVariant &>(column);
    auto global_discr = col.globalDiscriminatorAt(row_num);
    writeBinaryLittleEndian(global_discr, ostr);
    if (global_discr != ColumnVariant::NULL_DISCRIMINATOR)
        variant_serializations[global_discr]->serializeBinary(col.getVariantByGlobalDiscriminator(global_discr), col.offsetAt(row_num), ostr, settings);
}

void SerializationVariant::deserializeBinary(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    ColumnVariant & col = assert_cast<ColumnVariant &>(column);
    ColumnVariant::Discriminator global_discr = 0;
    readBinaryLittleEndian(global_discr, istr);
    if (global_discr == ColumnVariant::NULL_DISCRIMINATOR)
    {
        col.insertDefault();
    }
    else if (global_discr < variant_serializations.size())
    {
        auto & variant_column = col.getVariantByGlobalDiscriminator(global_discr);
        variant_serializations[global_discr]->deserializeBinary(variant_column, istr, settings);
        col.getLocalDiscriminators().push_back(col.localDiscriminatorByGlobal(global_discr));
        col.getOffsets().push_back(variant_column.size() - 1);
    }
    else
    {
        throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot read value of {}: unexpected discriminator {}", variant_name, UInt64(global_discr));
    }
}

void SerializationVariant::serializeForHashCalculation(const IColumn & column, size_t row_num, WriteBuffer & ostr) const
{
    const ColumnVariant & col = assert_cast<const ColumnVariant &>(column);
    auto global_discr = col.globalDiscriminatorAt(row_num);
    writeBinaryLittleEndian(global_discr, ostr);
    if (global_discr != ColumnVariant::NULL_DISCRIMINATOR)
        variant_serializations[global_discr]->serializeForHashCalculation(col.getVariantByGlobalDiscriminator(global_discr), col.offsetAt(row_num), ostr);
}

size_t SerializationVariant::serializeRangeForHashCalculation(
    const IColumn & column,
    size_t begin,
    size_t end,
    WriteBuffer & ostr,
    size_t max_bytes,
    size_t row_alignment,
    PaddedPODArray<UInt64> & row_ends) const
{
    const ColumnVariant & col = assert_cast<const ColumnVariant &>(column);
    const auto local_discriminators = col.getLocalDiscriminators();
    const auto offsets = col.getOffsets();
    size_t row = begin;
    for (; row < end && ostr.count() < max_bytes; ++row)
    {
        if (row_alignment != 1)
            alignRowForHashCalculation(ostr, row_alignment);
        auto global_discr = col.globalDiscriminatorByLocal(local_discriminators[row]);
        writeBinaryLittleEndian(global_discr, ostr);
        if (global_discr != ColumnVariant::NULL_DISCRIMINATOR)
            variant_serializations[global_discr]->serializeForHashCalculation(col.getVariantByGlobalDiscriminator(global_discr), offsets[row], ostr);
        row_ends.push_back(ostr.count());
    }
    return row;
}

namespace
{

/// Neighbouring types in the list below are this far apart, so a type can be ranked between two of them
/// without changing the other scores, which Tuple and Map priorities sum.
constexpr size_t text_deserialize_priority_step = 4;

const std::unordered_map<TypeIndex, size_t> & getTypesTextDeserializePriorityMap()
{
    static std::unordered_map<TypeIndex, size_t> priority_map = []
    {
        static constexpr std::array priorities = {
            /// Complex types have highest priority.
            TypeIndex::Array,
            TypeIndex::Tuple,
            TypeIndex::Map,
            TypeIndex::AggregateFunction,

            /// Enums can be parsed both from strings and numbers.
            /// So they have high enough priority.
            TypeIndex::Enum8,
            TypeIndex::Enum16,

            /// Types that can be parsed from strings.
            TypeIndex::UUID,
            TypeIndex::IPv4,
            TypeIndex::IPv6,

            /// Types that can be parsed from numbers.
            /// The order:
            ///    1) Integers
            ///    2) Big Integers
            ///    3) Decimals
            ///    4) Floats
            /// In each group small types have higher priority.
            TypeIndex::Int8,
            TypeIndex::UInt8,
            TypeIndex::Int16,
            TypeIndex::UInt16,
            TypeIndex::Int32,
            TypeIndex::UInt32,
            TypeIndex::Int64,
            TypeIndex::UInt64,
            TypeIndex::Int128,
            TypeIndex::UInt128,
            TypeIndex::Int256,
            TypeIndex::UInt256,
            TypeIndex::Decimal32,
            TypeIndex::Decimal64,
            TypeIndex::Decimal128,
            TypeIndex::Decimal256,
            TypeIndex::Float32,
            TypeIndex::Float64,

            /// Dates and DateTimes. More simple Date types have higher priority.
            /// They have lower priority as numbers as some DateTimes sometimes can
            /// be also parsed from numbers, but we don't want it usually.
            TypeIndex::Date,
            TypeIndex::Date32,
            TypeIndex::DateTime,
            TypeIndex::DateTime64,

            /// String types have almost the lowest priority,
            /// as in text formats almost all data can
            /// be deserialized into String type.
            TypeIndex::FixedString,
            TypeIndex::String,
        };

        std::unordered_map<TypeIndex, size_t> pm;

        pm.reserve(priorities.size());
        for (size_t i = 0; i != priorities.size(); ++i)
            pm[priorities[i]] = (priorities.size() - i) * text_deserialize_priority_step;

        pm[TypeIndex::BFloat16] = pm.at(TypeIndex::Float32) + 1;
        /// The 512-bit types go right after their 256-bit counterparts. They are ranked between the neighbours,
        /// not added to the list, so that the scores of the other types, and with them the sums for tuples, stay as they were.
        pm[TypeIndex::Int512] = pm.at(TypeIndex::Decimal32) + 3;
        pm[TypeIndex::UInt512] = pm.at(TypeIndex::Decimal32) + 2;
        pm[TypeIndex::Decimal512] = pm.at(TypeIndex::Float32) + 2;
        /// Times go before Dates: they reject any text with a date part,
        /// while DateTimes parsed with best_effort also accept a time alone.
        pm[TypeIndex::Time] = pm.at(TypeIndex::Date) + 2;
        pm[TypeIndex::Time64] = pm.at(TypeIndex::Date) + 1;
        /// Intervals are read as plain integers: after every number, date and time, before the strings.
        pm[TypeIndex::Interval] = pm.at(TypeIndex::FixedString) + 1;
        return pm;
    }();

    return priority_map;
}

/// The ranks without the ones of `Time`, `Time64`, `BFloat16` and `Interval`,
/// so the other types are ordered as when these four had no rank.
const std::unordered_map<TypeIndex, size_t> & getTypesTextDeserializeFallbackPriorityMap()
{
    static const std::unordered_map<TypeIndex, size_t> priority_map = []
    {
        auto pm = getTypesTextDeserializePriorityMap();
        pm.erase(TypeIndex::Time);
        pm.erase(TypeIndex::Time64);
        pm.erase(TypeIndex::BFloat16);
        pm.erase(TypeIndex::Interval);
        return pm;
    }();

    return priority_map;
}

/// We want to create more or less optimal order of types in which we will try text deserializations.
/// To do it, for each type we calculate a priority and then sort them by this priority.
/// Above we defined priority of each data type, but types can be nested and also we can have LowCardinality and Nullable.
/// To sort any nested types we create a priority that is a tuple of 3 elements:
/// 1) The maximum depth of nested types like Array/Map/Tuple.
/// 2) The combination of simple and complex types priorities.
/// 3) The depth of nested types LowCardinality/Nullable.
/// So, when we will sort types, first we will sort by the maximum depth of nested types, so more nested types are deserialized first,
/// then for types with the same depth we sort by the types priority, and last we sort by the depth of LowCardinality/Nullable types,
/// so if we have types with the same level of nesting and the same priority, we will first try to deserialize LowCardinality/Nullable types
/// (for example if we have types Array(Array(String)) and Array(Array(Nullable(String))).
/// This is just a batch of heuristics.
std::tuple<size_t, size_t, size_t> getTypeTextDeserializePriority(const DataTypePtr & type, size_t nested_depth, size_t simple_nested_depth, const std::unordered_map<TypeIndex, size_t> & priority_map)
{
    if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(type.get()))
        return getTypeTextDeserializePriority(nullable_type->getNestedType(), nested_depth, simple_nested_depth + 1, priority_map);

    if (const auto * lc_type = typeid_cast<const DataTypeLowCardinality *>(type.get()))
        return getTypeTextDeserializePriority(lc_type->getDictionaryType(), nested_depth, simple_nested_depth + 1, priority_map);

    if (const auto * array_type = typeid_cast<const DataTypeArray *>(type.get()))
    {
        auto [elements_nested_depth, elements_priority, elements_simple_nested_depth] = getTypeTextDeserializePriority(array_type->getNestedType(), nested_depth + 1, simple_nested_depth, priority_map);
        return {elements_nested_depth, elements_priority + priority_map.at(TypeIndex::Array), elements_simple_nested_depth};
    }

    if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(type.get()))
    {
        size_t max_nested_depth = 0;
        size_t sum_priority = 0;
        size_t max_simple_nested_depth = 0;
        for (const auto & elem : tuple_type->getElements())
        {
            auto [elem_nested_depth, elem_priority, elem_simple_nested_depth] = getTypeTextDeserializePriority(elem, nested_depth + 1, simple_nested_depth, priority_map);
            sum_priority += elem_priority;
            max_nested_depth = std::max(elem_nested_depth, max_nested_depth);
            max_simple_nested_depth = std::max(elem_simple_nested_depth, max_simple_nested_depth);
        }

        return {max_nested_depth, sum_priority + priority_map.at(TypeIndex::Tuple), max_simple_nested_depth};
    }

    if (const auto * map_type = typeid_cast<const DataTypeMap *>(type.get()))
    {
        auto [key_max_depth, key_priority, key_simple_nested_depth] = getTypeTextDeserializePriority(map_type->getKeyType(), nested_depth + 1, simple_nested_depth, priority_map);
        auto [value_max_depth, value_priority, value_simple_nested_depth] = getTypeTextDeserializePriority(map_type->getValueType(), nested_depth + 1, simple_nested_depth, priority_map);
        return {std::max(key_max_depth, value_max_depth), key_priority + value_priority + priority_map.at(TypeIndex::Map), std::max(key_simple_nested_depth, value_simple_nested_depth)};
    }

    if (const auto * variant_type = typeid_cast<const DataTypeVariant *>(type.get()))
    {
        size_t max_priority = 0;
        size_t max_depth = 0;
        size_t max_simple_nested_depth = 0;
        /// A `GeometryCollection` alternative is tried after the alternatives that it can hold as members
        /// (see `getVariantsOrderByPriority`), so it does not contribute to the priority of the `Variant` either:
        /// otherwise a `Geometry` nested in an `Array`, `Map` or `Tuple` would raise the priority of the enclosing type
        /// against its sibling alternatives, compared to the `Geometry` without the collection.
        const auto & variants = variant_type->getVariants();
        const bool skip_collections = std::any_of(variants.begin(), variants.end(), [](const DataTypePtr & variant) { return !isGeometryCollectionType(*variant); });
        for (const auto & variant : variants)
        {
            if (skip_collections && isGeometryCollectionType(*variant))
                continue;
            auto [variant_max_depth, variant_priority, variant_simple_nested_depth] = getTypeTextDeserializePriority(variant, nested_depth, simple_nested_depth, priority_map);
            max_priority = std::max(variant_priority, max_priority);
            max_depth = std::max(variant_max_depth, max_depth);
            max_simple_nested_depth = std::max(variant_simple_nested_depth, max_simple_nested_depth);
        }

        return {max_depth, max_priority, max_simple_nested_depth};
    }

    /// Bool type should have priority higher then all integers.
    if (isBool(type))
        return {nested_depth, priority_map.at(TypeIndex::Int8) + text_deserialize_priority_step, simple_nested_depth};

    auto it = priority_map.find(type->getTypeId());
    return {nested_depth, it == priority_map.end() ? 0 : it->second, simple_nested_depth};
}

VectorWithMemoryTracking<size_t> getVariantsOrderByPriority(const DataTypes & variant_types, const std::unordered_map<TypeIndex, size_t> & priority_map)
{
    VectorWithMemoryTracking<std::tuple<size_t, size_t, size_t>> priorities;
    priorities.reserve(variant_types.size());
    VectorWithMemoryTracking<size_t> order;
    order.reserve(variant_types.size());
    /// `GeometryCollection` is an array of a `Variant` of the other geo types, so it accepts the text of every
    /// geo type that is an array: `[(0,0),(3,4)]` is a `LineString`, and it is a collection of two points as well.
    /// By the depth of nesting it would be tried before them, and their values would be read as collections.
    /// So it is tried after the alternatives that it can hold as members: a text is read as a collection only if none
    /// of them accepts it (for example, if the members are of different kinds). In `Geometry` it is the last candidate.
    /// It is also excluded from the sorting, so that the other alternatives of `Geometry` keep exactly the order
    /// that they had before the collection was added, also among the alternatives with equal priorities.
    VectorWithMemoryTracking<size_t> collections;
    for (size_t i = 0; i != variant_types.size(); ++i)
    {
        priorities.push_back(getTypeTextDeserializePriority(variant_types[i], 0, 0, priority_map));
        if (isGeometryCollectionType(*variant_types[i]))
            collections.push_back(i);
        else
            order.push_back(i);
    }

    std::sort(order.begin(), order.end(), [&](size_t left, size_t right) { return priorities[left] > priorities[right]; });

    for (size_t collection : collections)
    {
        /// The place by the priority (so the collection is still tried before a `String`, which accepts everything),
        /// but after the last alternative with the structure of a member.
        auto position = order.begin();
        for (auto it = order.begin(); it != order.end(); ++it)
        {
            if (priorities[*it] > priorities[collection] || hasStructureOfGeometryCollectionMember(*variant_types[*it]))
                position = std::next(it);
        }

        order.insert(position, collection);
    }

    return order;
}

}

VectorWithMemoryTracking<size_t> SerializationVariant::getVariantsDeserializeTextOrder(const DB::DataTypes & variant_types)
{
    return getVariantsOrderByPriority(variant_types, getTypesTextDeserializePriorityMap());
}

VectorWithMemoryTracking<size_t> SerializationVariant::getVariantsDeserializeTextFallbackOrder(const DataTypes & variant_types)
{
    return getVariantsOrderByPriority(variant_types, getTypesTextDeserializeFallbackPriorityMap());
}


bool SerializationVariant::tryDeserializeVariantFromField(
    IColumn & column,
    const String & field,
    std::function<bool(IColumn & variant_column, const SerializationPtr & variant_serialization, ReadBuffer &, const FormatSettings &)> try_deserialize_nested,
    const FormatSettings & settings) const
{
    auto & column_variant = assert_cast<ColumnVariant &>(column);
    FormatSettings modified_settings = settings;
    modified_settings.allow_special_bool_values = settings.allow_special_bool_values_inside_variant;
    bool time_overflow_saturated = false;
    size_t prev_size = 0;

    /// Reads the field into the first variant of the order that takes it, without inserting its discriminator.
    auto read_first_variant = [&](const VectorWithMemoryTracking<size_t> & order) -> std::optional<size_t>
    {
        for (size_t global_discr : order)
        {
            time_overflow_saturated = false;
            ReadBufferFromString variant_buf(field);
            auto & variant_column = column_variant.getVariantByGlobalDiscriminator(global_discr);
            prev_size = variant_column.size();
            if (try_deserialize_nested(variant_column, variant_serializations[global_discr], variant_buf, modified_settings) && variant_buf.eof())
                return global_discr;
            if (variant_column.size() > prev_size)
            {
                variant_column.popBack(variant_column.size() - prev_size);
            }
        }
        return std::nullopt;
    };

    auto insert_discriminator = [&](size_t global_discr)
    {
        column_variant.getLocalDiscriminators().push_back(column_variant.localDiscriminatorByGlobal(static_cast<ColumnVariant::Discriminator>(global_discr)));
        column_variant.getOffsets().push_back(prev_size);
        return true;
    };

    if (!settings.variant_text_fallback_order)
    {
        modified_settings.time_overflow_saturated = &time_overflow_saturated;
        auto global_discr = read_first_variant(deserialize_text_order);
        if (!global_discr)
            return false;

        /// A value taken only by saturating an out-of-range `Time` or `Time64` value is read again with the
        /// fallback order in this Variant and in the nested ones, by the enclosing Variant if there is one.
        if (!time_overflow_saturated || settings.time_overflow_saturated)
        {
            if (time_overflow_saturated)
                *settings.time_overflow_saturated = true;
            return insert_discriminator(*global_discr);
        }

        auto & variant_column = column_variant.getVariantByGlobalDiscriminator(*global_discr);
        variant_column.popBack(variant_column.size() - prev_size);
    }

    modified_settings.time_overflow_saturated = nullptr;
    modified_settings.variant_text_fallback_order = true;
    auto global_discr = read_first_variant(deserialize_text_fallback_order);
    return global_discr && insert_discriminator(*global_discr);
}

bool SerializationVariant::tryDeserializeImpl(
    IColumn & column,
    const String & field,
    std::function<bool(ReadBuffer &)> check_for_null,
    std::function<bool(IColumn & variant_column, const SerializationPtr & variant_serialization, ReadBuffer &, const FormatSettings &)> try_deserialize_nested,
    const FormatSettings & settings) const
{
    auto & column_variant = assert_cast<ColumnVariant &>(column);
    ReadBufferFromString null_buf(field);
    if (check_for_null(null_buf) && null_buf.eof())
    {
        column_variant.insertDefault();
        return true;
    }

    return tryDeserializeVariantFromField(column, field, try_deserialize_nested, settings);
}

void SerializationVariant::serializeTextEscaped(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    const ColumnVariant & col = assert_cast<const ColumnVariant &>(column);
    auto global_discr = col.globalDiscriminatorAt(row_num);
    if (global_discr == ColumnVariant::NULL_DISCRIMINATOR)
        SerializationNullable::serializeNullEscaped(ostr, settings);
    else
        variant_serializations[global_discr]->serializeTextEscaped(col.getVariantByGlobalDiscriminator(global_discr), col.offsetAt(row_num), ostr, settings);
}

template <typename ReadField, typename TryDeserializeVariant>
bool SerializationVariant::tryDeserializeTextEscapedOrRawImpl(
    IColumn & column, ReadBuffer & istr, const FormatSettings & settings,
    ReadField && read_field, TryDeserializeVariant && try_deserialize_variant) const
{
    const String & null_representation = settings.tsv.null_representation;

    auto read_field_and_try_deserialize = [&](ReadBuffer & buf)
    {
        String field;
        read_field(field, buf);
        return tryDeserializeVariantFromField(column, field, try_deserialize_variant, settings);
    };

    /// Some data types can deserialize absence of data (e.g. empty string), so eof is ok.
    if (istr.eof() || (!null_representation.empty() && *istr.position() != null_representation[0]))
        return read_field_and_try_deserialize(istr);

    /// Check if we have enough data in buffer to check if it's a null.
    if (istr.available() > null_representation.size())
    {
        auto * pos = istr.position();
        if (checkString(null_representation, istr)
            && (istr.eof() || *istr.position() == '\t' || *istr.position() == '\n'
                || (settings.tsv.crlf_end_of_line_input && *istr.position() == '\r')))
        {
            assert_cast<ColumnVariant &>(column).insertDefault();
            return true;
        }
        istr.position() = pos;
        return read_field_and_try_deserialize(istr);
    }

    /// We don't have enough data in buffer to check if it's a null.
    /// Use PeekableReadBuffer to make a checkpoint before checking null
    /// representation and rollback if check was failed.
    PeekableReadBuffer peekable_buf(istr);
    peekable_buf.setCheckpoint();
    if (checkString(null_representation, peekable_buf)
        && (peekable_buf.eof() || *peekable_buf.position() == '\t' || *peekable_buf.position() == '\n'
            || (settings.tsv.crlf_end_of_line_input && *peekable_buf.position() == '\r')))
    {
        peekable_buf.dropCheckpoint();
        assert_cast<ColumnVariant &>(column).insertDefault();
        return true;
    }

    /// Not null. Rollback and continue reading from peekable_buf,
    /// because istr position is already advanced by the failed null check.
    peekable_buf.rollbackToCheckpoint();
    peekable_buf.dropCheckpoint();
    bool result = read_field_and_try_deserialize(peekable_buf);

    /// Check that we don't have any unread data in PeekableReadBuffer own memory.
    /// It can happen only if there is a string instead of a number
    /// or if someone uses tab or LF in TSV null_representation.
    /// In the first case we cannot continue reading anyway. The second case seems to be unlikely.
    if (likely(!peekable_buf.hasUnreadData()))
        return result;

    /// We have some unread data in PeekableReadBuffer own memory.
    /// We should delete incorrectly deserialized value from the column.
    if (result)
        column.popBack(1);
    return false;
}

bool SerializationVariant::tryDeserializeTextEscaped(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    auto read_field = [&](String & field, ReadBuffer & buf)
    {
        /// Keep the escape sequences: the variant's escaped reader decodes them once.
        settings.tsv.crlf_end_of_line_input ? readTSVFieldCRLF(field, buf) : readTSVField(field, buf);
    };

    auto try_deserialize_variant = [](IColumn & variant_column, const SerializationPtr & variant_serialization, ReadBuffer & buf, const FormatSettings & settings_)
    {
        return variant_serialization->tryDeserializeTextEscaped(variant_column, buf, settings_);
    };

    return tryDeserializeTextEscapedOrRawImpl(column, istr, settings, read_field, try_deserialize_variant);
}

void SerializationVariant::deserializeTextEscaped(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    String field;
    auto read_field = [&](String & f, ReadBuffer & buf)
    {
        /// Keep the escape sequences: the variant's escaped reader decodes them once.
        settings.tsv.crlf_end_of_line_input ? readTSVFieldCRLF(f, buf) : readTSVField(f, buf);
        /// Save field for better exception message in case of error during parsing.
        field = f;
    };

    auto try_deserialize_variant = [](IColumn & variant_column, const SerializationPtr & variant_serialization, ReadBuffer & buf, const FormatSettings & settings_)
    {
        return variant_serialization->tryDeserializeTextEscaped(variant_column, buf, settings_);
    };

    if (!tryDeserializeTextEscapedOrRawImpl(column, istr, settings, read_field, try_deserialize_variant))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot parse escaped value of type {} here: {}", variant_name, field);
}

void SerializationVariant::serializeTextRaw(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    const ColumnVariant & col = assert_cast<const ColumnVariant &>(column);
    auto global_discr = col.globalDiscriminatorAt(row_num);
    if (global_discr == ColumnVariant::NULL_DISCRIMINATOR)
        SerializationNullable::serializeNullRaw(ostr, settings);
    else
        variant_serializations[global_discr]->serializeTextRaw(col.getVariantByGlobalDiscriminator(global_discr), col.offsetAt(row_num), ostr, settings);
}

bool SerializationVariant::tryDeserializeTextRaw(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    auto read_field = [](String & field, ReadBuffer & buf)
    {
        readString(field, buf);
    };

    auto try_deserialize_variant = [](IColumn & variant_column, const SerializationPtr & variant_serialization, ReadBuffer & buf, const FormatSettings & settings_)
    {
        return variant_serialization->tryDeserializeTextRaw(variant_column, buf, settings_);
    };

    return tryDeserializeTextEscapedOrRawImpl(column, istr, settings, read_field, try_deserialize_variant);
}

void SerializationVariant::deserializeTextRaw(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    String field;
    auto read_field = [&](String & f, ReadBuffer & buf)
    {
        readString(f, buf);
        /// Save field for better exception message in case of error during parsing.
        field = f;
    };

    auto try_deserialize_variant = [](IColumn & variant_column, const SerializationPtr & variant_serialization, ReadBuffer & buf, const FormatSettings & settings_)
    {
        return variant_serialization->tryDeserializeTextRaw(variant_column, buf, settings_);
    };

    if (!tryDeserializeTextEscapedOrRawImpl(column, istr, settings, read_field, try_deserialize_variant))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot parse raw value of type {} here: {}", variant_name, field);
}

void SerializationVariant::serializeTextQuoted(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    const ColumnVariant & col = assert_cast<const ColumnVariant &>(column);
    auto global_discr = col.globalDiscriminatorAt(row_num);
    if (global_discr == ColumnVariant::NULL_DISCRIMINATOR)
        SerializationNullable::serializeNullQuoted(ostr);
    else
        variant_serializations[global_discr]->serializeTextQuoted(col.getVariantByGlobalDiscriminator(global_discr), col.offsetAt(row_num), ostr, settings);
}

bool SerializationVariant::tryDeserializeTextQuoted(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    String field;
    if (!tryReadQuotedField(field, istr))
        return false;
    return tryDeserializeTextQuotedImpl(column, field, settings);
}

void SerializationVariant::deserializeTextQuoted(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    String field;
    readQuotedField(field, istr);
    if (!tryDeserializeTextQuotedImpl(column, field, settings))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot parse quoted value of type {} here: {}", variant_name, field);
}

bool SerializationVariant::tryDeserializeTextQuotedImpl(DB::IColumn & column, const String & field, const DB::FormatSettings & settings) const
{
    auto check_for_null = [&](ReadBuffer & buf)
    {
        return SerializationNullable::tryDeserializeNullQuoted(buf);
    };
    auto try_deserialize_variant = [](IColumn & variant_column, const SerializationPtr & variant_serialization, ReadBuffer & buf, const FormatSettings & settings_)
    {
        return variant_serialization->tryDeserializeTextQuoted(variant_column, buf, settings_);
    };

    return tryDeserializeImpl(column, field, check_for_null, try_deserialize_variant, settings);
}

void SerializationVariant::serializeTextCSV(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    const ColumnVariant & col = assert_cast<const ColumnVariant &>(column);
    auto global_discr = col.globalDiscriminatorAt(row_num);
    if (global_discr == ColumnVariant::NULL_DISCRIMINATOR)
        SerializationNullable::serializeNullCSV(ostr, settings);
    else
        variant_serializations[global_discr]->serializeTextCSV(col.getVariantByGlobalDiscriminator(global_discr), col.offsetAt(row_num), ostr, settings);
}

bool SerializationVariant::tryDeserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    String field;
    readCSVStringInto<String, true, false>(field, istr, settings.csv);
    return tryDeserializeTextCSVImpl(column, field, settings);
}

void SerializationVariant::deserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    String field;
    readCSVField(field, istr, settings.csv);
    if (!tryDeserializeTextCSVImpl(column, field, settings))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot parse CSV value of type {} here: {}", variant_name, field);
}

bool SerializationVariant::tryDeserializeTextCSVImpl(DB::IColumn & column, const String & field, const DB::FormatSettings & settings) const
{
    auto check_for_null = [&](ReadBuffer & buf)
    {
        return SerializationNullable::tryDeserializeNullCSV(buf, settings);
    };
    auto try_deserialize_variant = [](IColumn & variant_column, const SerializationPtr & variant_serialization, ReadBuffer & buf, const FormatSettings & settings_)
    {
        return variant_serialization->tryDeserializeTextCSV(variant_column, buf, settings_);
    };

    return tryDeserializeImpl(column, field, check_for_null, try_deserialize_variant, settings);
}

void SerializationVariant::serializeText(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    const ColumnVariant & col = assert_cast<const ColumnVariant &>(column);
    auto global_discr = col.globalDiscriminatorAt(row_num);
    if (global_discr == ColumnVariant::NULL_DISCRIMINATOR)
        SerializationNullable::serializeNullText(ostr, settings);
    else
        variant_serializations[global_discr]->serializeText(col.getVariantByGlobalDiscriminator(global_discr), col.offsetAt(row_num), ostr, settings);
}

bool SerializationVariant::tryDeserializeWholeText(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    String field;
    readStringUntilEOF(field, istr);
    return tryDeserializeWholeTextImpl(column, field, settings);
}

void SerializationVariant::deserializeWholeText(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    String field;
    readStringUntilEOF(field, istr);
    if (!tryDeserializeWholeTextImpl(column, field, settings))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot parse text value of type {} here: {}", variant_name, field);
}

bool SerializationVariant::tryDeserializeWholeTextImpl(DB::IColumn & column, const String & field, const DB::FormatSettings & settings) const
{
    auto check_for_null = [&](ReadBuffer & buf)
    {
        return SerializationNullable::tryDeserializeNullText(buf);
    };
    auto try_deserialize_variant = [](IColumn & variant_column, const SerializationPtr & variant_serialization, ReadBuffer & buf, const FormatSettings & settings_)
    {
        return variant_serialization->tryDeserializeWholeText(variant_column, buf, settings_);
    };

    return tryDeserializeImpl(column, field, check_for_null, try_deserialize_variant, settings);
}

void SerializationVariant::serializeTextJSON(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    const ColumnVariant & col = assert_cast<const ColumnVariant &>(column);
    auto global_discr = col.globalDiscriminatorAt(row_num);
    if (global_discr == ColumnVariant::NULL_DISCRIMINATOR)
        SerializationNullable::serializeNullJSON(ostr);
    else
        variant_serializations[global_discr]->serializeTextJSON(col.getVariantByGlobalDiscriminator(global_discr), col.offsetAt(row_num), ostr, settings);
}

void SerializationVariant::serializeTextJSONPretty(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings, size_t indent) const
{
    const ColumnVariant & col = assert_cast<const ColumnVariant &>(column);
    auto global_discr = col.globalDiscriminatorAt(row_num);
    if (global_discr == ColumnVariant::NULL_DISCRIMINATOR)
        SerializationNullable::serializeNullJSON(ostr);
    else
        variant_serializations[global_discr]->serializeTextJSONPretty(col.getVariantByGlobalDiscriminator(global_discr), col.offsetAt(row_num), ostr, settings, indent);
}

/// The MongoDB shell `ISODate("...")` wrapper is not valid JSON, only `DateTime64` understands it,
/// and a named `Tuple` skips it in ignored keys. So it is tokenized only when some variant may accept it.
static FormatSettings::JSON getJSONSettingsForReadingField(const FormatSettings::JSON & settings, bool allow_isodate_wrapper)
{
    FormatSettings::JSON result = settings;
    result.allow_mongodb_isodate_wrapper = allow_isodate_wrapper;
    return result;
}

/// A value that is valid only with the `ISODate` wrapper must reach a `DateTime64` or be rejected:
/// a `String` variant must not take an object or an array containing the wrapper as a raw string.
bool SerializationVariant::tryDeserializeTextJSONField(IColumn & column, const String & field, const FormatSettings & settings) const
{
    if (!allowsISODateWrapperInJSON(settings) || !field.contains("ISODate("))
        return tryDeserializeTextJSONImpl(column, field, settings);

    /// The wrapper text may also be inside a JSON string, check whether the value is valid JSON without it.
    FormatSettings::JSON strict_json_settings = settings.json;
    strict_json_settings.allow_mongodb_isodate_wrapper = false;
    ReadBufferFromString buf(field);
    if (trySkipJSONField(buf, "", strict_json_settings) && buf.eof())
        return tryDeserializeTextJSONImpl(column, field, settings);

    FormatSettings adjusted_settings = settings;
    adjusted_settings.json.reject_mongodb_isodate_wrapper_in_strings = true;
    return tryDeserializeTextJSONImpl(column, field, adjusted_settings);
}

bool SerializationVariant::tryDeserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    String field;
    if (!tryReadJSONField(field, istr, getJSONSettingsForReadingField(settings.json, allowsISODateWrapperInJSON(settings))))
        return false;
    return tryDeserializeTextJSONField(column, field, settings);
}

void SerializationVariant::deserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    String field;
    readJSONField(field, istr, getJSONSettingsForReadingField(settings.json, allowsISODateWrapperInJSON(settings)));
    if (!tryDeserializeTextJSONField(column, field, settings))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot parse JSON value of type {} here: {}", variant_name, field);
}

bool SerializationVariant::tryDeserializeTextJSONImpl(DB::IColumn & column, const String & field, const DB::FormatSettings & settings) const
{
    auto check_for_null = [&](ReadBuffer & buf)
    {
        return SerializationNullable::tryDeserializeNullJSON(buf);
    };
    auto try_deserialize_variant = [](IColumn & variant_column, const SerializationPtr & variant_serialization, ReadBuffer & buf, const FormatSettings & settings_)
    {
        return variant_serialization->tryDeserializeTextJSON(variant_column, buf, settings_);
    };

    return tryDeserializeImpl(column, field, check_for_null, try_deserialize_variant, settings);
}

void SerializationVariant::serializeTextXML(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    const ColumnVariant & col = assert_cast<const ColumnVariant &>(column);
    auto global_discr = col.globalDiscriminatorAt(row_num);
    if (global_discr == ColumnVariant::NULL_DISCRIMINATOR)
        SerializationNullable::serializeNullXML(ostr);
    else
        variant_serializations[global_discr]->serializeTextXML(col.getVariantByGlobalDiscriminator(global_discr), col.offsetAt(row_num), ostr, settings);
}

void SerializationVariant::serializeTextMarkdown(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    const ColumnVariant & col = assert_cast<const ColumnVariant &>(column);
    auto global_discr = col.globalDiscriminatorAt(row_num);
    if (global_discr == ColumnVariant::NULL_DISCRIMINATOR)
        SerializationNullable::serializeNullEscaped(ostr, settings);
    else
        variant_serializations[global_discr]->serializeTextMarkdown(col.getVariantByGlobalDiscriminator(global_discr), col.offsetAt(row_num), ostr, settings);
}

size_t SerializationVariant::allocatedBytes() const
{
    size_t bytes = sizeof(*this);
    bytes += variant_serializations.capacity() * sizeof(SerializationPtr);
    bytes += variant_names.capacity() * sizeof(String);
    for (const auto & name : variant_names)
        bytes += name.capacity();
    bytes += variant_types.capacity() * sizeof(DataTypePtr);
    bytes += deserialize_text_order.capacity() * sizeof(size_t);
    bytes += deserialize_text_fallback_order.capacity() * sizeof(size_t);
    bytes += variant_name.capacity();
    return bytes;
}

bool SerializationVariant::supportsPooling() const
{
    for (const auto & variant : variant_serializations)
        if (!variant->supportsPooling())
            return false;
    return true;
}

}
