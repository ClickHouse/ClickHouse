#include <Common/SetWithMemoryTracking.h>
#include <Common/SipHash.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/checkStackSize.h>
#include <DataTypes/Serializations/SerializationDynamic.h>
#include <DataTypes/Serializations/SerializationNullable.h>
#include <DataTypes/Serializations/SerializationVariant.h>
#include <DataTypes/Serializations/SerializationDynamicHelpers.h>
#include <DataTypes/FieldToDataType.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <DataTypes/DataTypesCache.h>
#include <DataTypes/DataTypesNumber.h>

#include <Columns/ColumnDynamic.h>
#include <Core/Defines.h>
#include <IO/WriteHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadBufferFromString.h>
#include <Formats/EscapingRuleUtils.h>

#include <algorithm>
#include <unordered_set>

namespace DB
{

namespace
{

/// If the next value in `istr` has a simple type, which is encoded by one byte, skips this byte and returns
/// the cached type and serialization. Otherwise returns `nullptr` and leaves `istr` as is.
const SimpleDataTypesCache::Element * tryReadSimpleType(ReadBuffer & istr)
{
    char type_index = 0;
    if (!istr.peek(type_index))
        return nullptr;

    const auto & cache = getSimpleDataTypesCache();
    const auto binary_type_index = static_cast<BinaryTypeIndex>(static_cast<UInt8>(type_index));
    if (!cache.hasElement(binary_type_index))
        return nullptr;

    istr.ignore();
    return &cache.getElement(binary_type_index);
}

}

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int TOO_DEEP_AST;
}

namespace
{

/// The count is untrusted, so use it only as a capped hint; the caller appends types as it reads them.
template <typename Container>
void reserveOrThrowTooManyTypes(Container & container, size_t num_types)
{
    if (num_types > container.max_size())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Dynamic column has too many types: {}", num_types);
    container.reserve(std::min(num_types, DEFAULT_NATIVE_BINARY_MAX_NUM_COLUMNS));
}

/// Returns a copy of the column in which the values of types containing JSON are in regular variants instead of
/// the shared variant, or nullptr if the shared variant has no such values.
ColumnPtr moveTypesWithDynamicStructureFromSharedVariant(const ColumnDynamic & column)
{
    const auto & variant_info = column.getVariantInfo();
    const auto & shared_variant = column.getSharedVariant();
    DataTypes types;
    std::unordered_set<String> type_names;
    /// Each encoded type is decoded once. No encoding is a prefix of another one, so if the type of a value was seen,
    /// its encoding is the greatest one in the set that is not greater than the value.
    SetWithMemoryTracking<std::string_view> encoded_types;
    for (size_t i = 0; i != shared_variant.size(); ++i)
    {
        std::string_view value = shared_variant.getDataAt(i);
        auto it = encoded_types.upper_bound(value);
        if (it != encoded_types.begin() && value.starts_with(*std::prev(it)))
            continue;

        ReadBufferFromMemory buf(value);
        auto type = decodeDataType(buf);
        encoded_types.insert(value.substr(0, buf.count()));
        if (type->hasDynamicStructure() && !variant_info.variant_name_to_discriminator.contains(type->getName())
            && type_names.insert(type->getName()).second)
            types.push_back(std::move(type));
    }

    if (types.empty())
        return nullptr;

    /// Types containing JSON take the slots first; when there are too many types, the others go to the shared variant.
    DataTypes other_types;
    for (const auto & variant : assert_cast<const DataTypeVariant &>(*variant_info.variant_type).getVariants())
    {
        if (variant->getName() != ColumnDynamic::getSharedVariantTypeName())
            (variant->hasDynamicStructure() ? types : other_types).push_back(variant);
    }
    types.insert(types.end(), other_types.begin(), other_types.end());
    types.resize(std::min(types.size(), ColumnDynamic::MAX_DYNAMIC_TYPES_LIMIT));
    types.push_back(ColumnDynamic::getSharedVariantDataType());

    /// The limit is the number of types, so no other type leaves the shared variant.
    auto result = ColumnDynamic::create(types.size() - 1);
    result->setVariantType(make_intrusive<DataTypeVariant>(types));
    result->insertRangeFrom(column, 0, column.size());
    return result;
}

}

UInt128 SerializationDynamic::getHash(size_t max_dynamic_types_, const SerializationInfoSettings & serialization_info_settings_)
{
    SipHash hash;
    hash.update("Dynamic");
    hash.update(max_dynamic_types_);
    serialization_info_settings_.updateHash(hash);
    return hash.get128();
}

struct SerializeBinaryBulkStateDynamic : public ISerialization::SerializeBinaryBulkState
{
    SerializationDynamic::SerializationVersion structure_version;
    size_t num_dynamic_types{};
    DataTypePtr variant_type;
    Names variant_names;
    SerializationPtr variant_serialization;
    ISerialization::SerializeBinaryBulkStatePtr variant_state;
    /// Set when the column is written with the types containing JSON moved out of the shared variant.
    ColumnPtr column_to_serialize;

    /// Variants statistics.
    ColumnDynamic::Statistics statistics;
    /// If true, statistics will be recalculated during serialization.
    bool recalculate_statistics = false;

    /// For flattened serialization only.
    std::optional<FlattenedDynamicColumn> flattened_column;
    VectorWithMemoryTracking<ISerialization::SerializeBinaryBulkStatePtr> flattened_states;
    ISerialization::SerializeBinaryBulkStatePtr flattened_indexes_state;

    explicit SerializeBinaryBulkStateDynamic(SerializationDynamic::SerializationVersion structure_version_)
        : structure_version(structure_version_)
    {
    }
};

struct DeserializeBinaryBulkStateDynamic : public ISerialization::DeserializeBinaryBulkState
{
    SerializationPtr variant_serialization;
    ISerialization::DeserializeBinaryBulkStatePtr variant_state;
    ISerialization::DeserializeBinaryBulkStatePtr structure_state;

    /// For flattened serialization only.
    VectorWithMemoryTracking<ISerialization::DeserializeBinaryBulkStatePtr> flattened_states;
    ISerialization::DeserializeBinaryBulkStatePtr flattened_indexes_state;

    ISerialization::DeserializeBinaryBulkStatePtr cloneImpl(ISerialization::DeserializeBinaryBulkStateCloneContext & context) const override
    {
        auto new_state = std::make_shared<DeserializeBinaryBulkStateDynamic>(*this);
        new_state->variant_state = variant_state ? variant_state->clone(context) : nullptr;
        new_state->structure_state = structure_state ? structure_state->clone(context) : nullptr;
        /// The flattened states are mutated while reading, so they must be deep-cloned as well;
        /// otherwise a prefix-cache clone would share them with the cached original.
        new_state->flattened_indexes_state = flattened_indexes_state ? flattened_indexes_state->clone(context) : nullptr;
        for (size_t i = 0; i != flattened_states.size(); ++i)
            new_state->flattened_states[i] = flattened_states[i] ? flattened_states[i]->clone(context) : nullptr;
        return new_state;
    }
};

void SerializationDynamic::enumerateStreams(
    EnumerateStreamsSettings & settings,
    const StreamCallback & callback,
    const SubstreamData & data) const
{
    settings.path.push_back(Substream::DynamicStructure);
    callback(settings.path);
    settings.path.pop_back();

    const auto * column_dynamic = data.column ? &assert_cast<const ColumnDynamic &>(*data.column) : nullptr;
    const auto * deserialize_state = data.deserialize_state ? checkAndGetState<DeserializeBinaryBulkStateDynamic>(data.deserialize_state) : nullptr;

    /// If column is nullptr and we don't have deserialize state yet, nothing to enumerate as we don't have any variants.
    if (!settings.enumerate_dynamic_streams || (!column_dynamic && !deserialize_state))
        return;

    const auto & variant_type = column_dynamic ? column_dynamic->getVariantInfo().variant_type : checkAndGetState<DeserializeBinaryBulkStateDynamicStructure>(deserialize_state->structure_state)->variant_type;
    auto variant_serialization = variant_type->getSerialization(serialization_info_settings);

    settings.path.push_back(Substream::DynamicData);
    auto variant_data = SubstreamData(variant_serialization)
                         .withType(variant_type)
                         .withColumn(column_dynamic ? column_dynamic->getVariantColumnPtr() : nullptr)
                         .withSerializationInfo(data.serialization_info)
                         .withDeserializeState(deserialize_state ? deserialize_state->variant_state : nullptr);
    settings.path.back().data = variant_data;
    variant_serialization->enumerateStreams(settings, callback, variant_data);
    settings.path.pop_back();
}

SerializationDynamic::SerializationVersion::SerializationVersion(UInt64 version) : value(static_cast<Value>(version))
{
    checkVersion(version);
}

void SerializationDynamic::SerializationVersion::checkVersion(UInt64 version)
{
    if (version != V1 && version != V2 && version != FLATTENED && version != V3)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid version for Dynamic structure serialization: {}", version);
}

void SerializationDynamic::SerializationVersion::checkVersion(UInt64 version, bool native_format)
{
    checkVersion(version);

    if (native_format && version == V3)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Version {} of Dynamic structure serialization is written only into MergeTree data parts and is not allowed in Native format",
            version);

    if (!native_format && version == FLATTENED)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Version {} of Dynamic structure serialization is written only in Native format and is not allowed in MergeTree data part",
            version);
}

SerializationDynamic::SerializationVersion::SerializationVersion(MergeTreeDynamicSerializationVersion version)
{
    switch (version)
    {
        case MergeTreeDynamicSerializationVersion::V1:
            value = V1;
            break;
        case MergeTreeDynamicSerializationVersion::V2:
            value = V2;
            break;
        case MergeTreeDynamicSerializationVersion::V3:
            value = V3;
            break;
    }
}

void SerializationDynamic::serializeBinaryBulkStatePrefix(
    const DB::IColumn & column,
    SerializeBinaryBulkSettings & settings,
    SerializeBinaryBulkStatePtr & state) const
{
    const auto & column_dynamic = assert_cast<const ColumnDynamic &>(column);

    settings.path.push_back(Substream::DynamicStructure);
    auto * stream = settings.getter(settings.path);
    settings.path.pop_back();

    if (!stream)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Missing stream for Dynamic column structure during serialization of binary bulk state prefix");

    /// Choose serialization type.
    /// By default we use serialization V2.
    SerializationVersion structure_version(settings.dynamic_serialization_version);
    /// Check if we are writing data in Native format and have FLATTENED serialization enabled.
    if (settings.native_format && settings.format_settings && settings.format_settings->native.use_flattened_dynamic_and_json_serialization)
        structure_version = SerializationVersion(SerializationVersion::FLATTENED);

    /// Write selected structure serialization version.
    writeBinaryLittleEndian(static_cast<UInt64>(structure_version.value), *stream);

    auto dynamic_state = std::make_shared<SerializeBinaryBulkStateDynamic>(structure_version);
    if (structure_version.value == SerializationVersion::FLATTENED)
    {
        auto flattened_column = flattenDynamicColumn(column_dynamic);
        /// Write the list of all flattened types.
        writeVarUInt(flattened_column.types.size(), *stream);
        for (const auto & type : flattened_column.types)
        {
            if (settings.native_format && settings.format_settings && settings.format_settings->native.encode_types_in_binary_format)
                encodeDataType(type, *stream);
            else
                writeStringBinary(type->getName(), *stream);
        }

        /// Write prefixes for indexes and all flattened types.
        settings.path.push_back(Substream::DynamicData);
        auto indexes_serialization = flattened_column.indexes_type->getDefaultSerialization();
        indexes_serialization->serializeBinaryBulkStatePrefix(*flattened_column.indexes_column, settings, dynamic_state->flattened_indexes_state);
        for (size_t i = 0; i != flattened_column.types.size(); ++i)
        {
            auto serialization = flattened_column.types[i]->getSerialization(serialization_info_settings);
            dynamic_state->flattened_states.emplace_back();
            serialization->serializeBinaryBulkStatePrefix(*flattened_column.columns[i], settings, dynamic_state->flattened_states.back());
        }
        settings.path.pop_back();

        dynamic_state->flattened_column = std::move(flattened_column);
        state = std::move(dynamic_state);
        return;
    }

    if (settings.native_format && settings.format_settings && settings.format_settings->native.write_json_as_string)
        dynamic_state->column_to_serialize = moveTypesWithDynamicStructureFromSharedVariant(column_dynamic);
    const auto & column_to_write = dynamic_state->column_to_serialize ? assert_cast<const ColumnDynamic &>(*dynamic_state->column_to_serialize) : column_dynamic;
    const auto & variant_info = column_to_write.getVariantInfo();

    dynamic_state->variant_type = variant_info.variant_type;
    dynamic_state->variant_names = variant_info.variant_names;
    const auto & variant_column = column_to_write.getVariantColumn();

    /// Write information about dynamic types.
    dynamic_state->num_dynamic_types = dynamic_state->variant_names.size() - 1; ///  -1 for SharedVariant

    /// In V1 version we had max_dynamic_types parameter written, but now we need only actual number of variants.
    /// For compatibility we need to write V1 version sometimes, but we should write number of variants instead of
    /// max_dynamic_types (because now max_dynamic_types can be different in different serialized columns).
    if (structure_version.value == SerializationVersion::V1)
        writeVarUInt(dynamic_state->num_dynamic_types, *stream);

    writeVarUInt(dynamic_state->num_dynamic_types, *stream);
    if ((settings.native_format && settings.format_settings && settings.format_settings->native.encode_types_in_binary_format) || structure_version.value == SerializationVersion::V3)
    {
        const auto & variants = assert_cast<const DataTypeVariant &>(*dynamic_state->variant_type).getVariants();
        for (const auto & variant: variants)
        {
            if (variant->getName() != ColumnDynamic::getSharedVariantTypeName())
                encodeDataType(variant, *stream);
        }
    }
    else
    {
        for (const auto & name : dynamic_state->variant_names)
        {
            if (name != ColumnDynamic::getSharedVariantTypeName())
                writeStringBinary(name, *stream);
        }
    }

    /// Write statistics in prefix if needed.
    if (settings.write_statistics == SerializeBinaryBulkSettings::StatisticsMode::PREFIX)
    {
        const auto & statistics = column_to_write.getOrCalculateStatistics();

        /// In V3 serialization write flag that statistics is not empty.
        /// It is needed to be able to write empty statistics if needed.
        if (structure_version.value == SerializationVersion::V3)
            writeBinary(true, *stream);

        /// First, write statistics for usual variants.
        /// Statistics should always have entries for all variants, but just in case
        /// use `find` instead of `at` to avoid exceptions in release builds.
        for (const auto & variant_name : variant_info.variant_names)
        {
            auto it = statistics->variants_statistics.find(variant_name);
            chassert(it != statistics->variants_statistics.end());
            writeVarUInt(it != statistics->variants_statistics.end() ? it->second : 0, *stream);
        }

        /// Second, write statistics for variants in shared variant.
        writeVarUInt(statistics->shared_variants_statistics.size(), *stream);
        for (const auto & [variant_name, size] : statistics->shared_variants_statistics)
        {
            writeStringBinary(variant_name, *stream);
            writeVarUInt(size, *stream);
        }
    }
    else if (settings.write_statistics == SerializeBinaryBulkSettings::StatisticsMode::PREFIX_EMPTY)
    {
        /// V3 serialization supports empty statistics flag just write 0.
        if (structure_version.value == SerializationVersion::V3)
        {
            writeBinary(false, *stream);
        }
        /// Otherwise serialize the minimum version of statistics.
        else
        {
            /// Write 0 for each variant.
            for (size_t i = 0; i != variant_info.variant_names.size(); ++i)
                writeVarUInt(0, *stream);

            /// Write 0 elements for shared variant statistics.
            writeVarUInt(0, *stream);
        }
    }
    /// Otherwise statistics will be written in the suffix, in this case we will recalculate
    /// statistics during serialization to make it more precise.
    else if (settings.write_statistics == SerializeBinaryBulkSettings::StatisticsMode::SUFFIX)
    {
        dynamic_state->recalculate_statistics = true;
    }

    dynamic_state->variant_serialization = dynamic_state->variant_type->getSerialization(serialization_info_settings);
    settings.path.push_back(Substream::DynamicData);
    dynamic_state->variant_serialization->serializeBinaryBulkStatePrefix(variant_column, settings, dynamic_state->variant_state);
    settings.path.pop_back();

    state = std::move(dynamic_state);
}

void SerializationDynamic::deserializeBinaryBulkStatePrefix(
    DeserializeBinaryBulkSettings & settings,
    DeserializeBinaryBulkStatePtr & state,
    SubstreamsDeserializeStatesCache * cache) const
{
    DeserializeBinaryBulkStatePtr structure_state = deserializeDynamicStructureStatePrefix(settings, cache);
    if (!structure_state)
        return;

    auto dynamic_state = std::make_shared<DeserializeBinaryBulkStateDynamic>();
    dynamic_state->structure_state = std::move(structure_state);
    auto * structure_state_typed = checkAndGetState<DeserializeBinaryBulkStateDynamicStructure>(dynamic_state->structure_state);
    if (structure_state_typed->structure_version.value == SerializationVersion::FLATTENED)
    {
        dynamic_state->flattened_states.reserve(structure_state_typed->flattened_data_types.size());
        /// Read prefix of indexes and all flattened types.
        settings.path.push_back(Substream::DynamicData);
        structure_state_typed->flattened_indexes_type->getDefaultSerialization()->deserializeBinaryBulkStatePrefix(settings, dynamic_state->flattened_indexes_state, cache);
        for (const auto & type : structure_state_typed->flattened_data_types)
        {
            dynamic_state->flattened_states.emplace_back();
            type->getSerialization(serialization_info_settings)->deserializeBinaryBulkStatePrefix(settings, dynamic_state->flattened_states.back(), cache);
        }
        settings.path.pop_back();
        state = std::move(dynamic_state);
        return;
    }

    dynamic_state->variant_serialization = structure_state_typed->variant_type->getSerialization(serialization_info_settings);

    settings.path.push_back(Substream::DynamicData);
    dynamic_state->variant_serialization->deserializeBinaryBulkStatePrefix(settings, dynamic_state->variant_state, cache);
    settings.path.pop_back();

    state = std::move(dynamic_state);
}

ISerialization::DeserializeBinaryBulkStatePtr SerializationDynamic::deserializeDynamicStructureStatePrefix(
    DeserializeBinaryBulkSettings & settings, SubstreamsDeserializeStatesCache * cache)
{
    settings.path.push_back(Substream::DynamicStructure);

    DeserializeBinaryBulkStatePtr state = nullptr;
    if (auto cached_state = getFromSubstreamsDeserializeStatesCache(cache, settings.path))
    {
        state = std::move(cached_state);
    }
    else if (auto * structure_stream = settings.getter(settings.path))
    {
        /// Read structure serialization version.
        UInt64 structure_version = 0;
        readBinaryLittleEndian(structure_version, *structure_stream);
        SerializationVersion::checkVersion(structure_version, settings.native_format);
        auto structure_state = std::make_shared<DeserializeBinaryBulkStateDynamicStructure>(structure_version);
        if (structure_state->structure_version.value == SerializationVersion::FLATTENED)
        {
            /// Read the flattened list of types.
            size_t num_types = 0;
            readVarUInt(num_types, *structure_stream);
            reserveOrThrowTooManyTypes(structure_state->flattened_data_types, num_types);
            String data_type_name;
            std::unordered_set<String> type_names;
            for (size_t i = 0; i != num_types; ++i)
            {
                DataTypePtr data_type;
                if (settings.native_format && settings.format_settings && settings.format_settings->native.decode_types_in_binary_format)
                {
                    data_type = decodeDataType(*structure_stream, settings.format_settings->binary.max_binary_type_complexity);
                }
                else
                {
                    readStringBinaryGrowing(data_type_name, *structure_stream);
                    data_type = getDataTypesCache().getType(data_type_name);
                }

                /// Nothing is not stored as a variant, so such a type would have no discriminator to unflatten into.
                if (isNothing(data_type))
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Type Nothing is not allowed in the list of types of a flattened Dynamic column");

                /// Duplicates would map two different indexes onto the same variant discriminator,
                /// which makes the offsets of that variant inconsistent with its size.
                if (!type_names.insert(data_type->getName()).second)
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Duplicate type {} in the list of types of a flattened Dynamic column", data_type->getName());

                structure_state->flattened_data_types.push_back(std::move(data_type));
            }

            structure_state->flattened_indexes_type = getSmallestIndexesType(num_types + 1); /// +1 for NULL index.
        }
        else
        {
            if (structure_state->structure_version.value == SerializationVersion::V1)
            {
                /// Skip max_dynamic_types parameter in V1 serialization version.
                size_t max_dynamic_types = 0;
                readVarUInt(max_dynamic_types, *structure_stream);
            }
            /// Read information about variants.
            DataTypes variants;
            readVarUInt(structure_state->num_dynamic_types, *structure_stream);
            /// Check before the `+ 1` below, which would wrap a corrupted `SIZE_MAX` count to `0`.
            if (structure_state->num_dynamic_types > ColumnDynamic::MAX_DYNAMIC_TYPES_LIMIT)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Dynamic column has too many types: {}", structure_state->num_dynamic_types);
            /// +1 for shared variant.
            variants.reserve(structure_state->num_dynamic_types + 1);
            if ((settings.native_format && settings.format_settings && settings.format_settings->native.decode_types_in_binary_format) || structure_state->structure_version.value == SerializationVersion::V3)
            {
                /// Native input carries the effective limit via format_settings; a V3 part read has none and decodes unlimited.
                const size_t max_complexity = settings.format_settings ? settings.format_settings->binary.max_binary_type_complexity : 0;
                for (size_t i = 0; i != structure_state->num_dynamic_types; ++i)
                    variants.push_back(decodeDataType(*structure_stream, max_complexity));
            }
            else
            {
                String data_type_name;
                for (size_t i = 0; i != structure_state->num_dynamic_types; ++i)
                {
                    readStringBinaryGrowing(data_type_name, *structure_stream);
                    variants.push_back(getDataTypesCache().getType(data_type_name));
                }
            }
            /// Add shared variant, Dynamic column should always have it.
            variants.push_back(ColumnDynamic::getSharedVariantDataType());
            auto variant_type = make_intrusive<DataTypeVariant>(variants);

            /// In Wide parts the statistics are the last data in the structure stream, so skipped ones can be left unread.
            /// In other layouts they are followed by other data and must be consumed.
            using StatisticsMode = DeserializeBinaryBulkSettings::StatisticsMode;
            if (settings.read_statistics == StatisticsMode::READ
                || (settings.read_statistics == StatisticsMode::SKIP && settings.data_part_type != MergeTreeDataPartType::Wide))
            {
                bool has_statistics = true;
                /// In V3 version we have additional flag that indicates if we have statistics or not.
                if (structure_state->structure_version.value == SerializationVersion::V3)
                    readBinary(has_statistics, *structure_stream);
                if (has_statistics)
                {
                    ColumnDynamic::Statistics statistics;

                    /// First, read statistics for usual variants.
                    for (const auto & variant : variant_type->getVariants())
                        readVarUInt(statistics.variants_statistics[variant->getName()], *structure_stream);

                    /// Second, read statistics for shared variants.
                    size_t statistics_size = 0;
                    readVarUInt(statistics_size, *structure_stream);
                    String variant_name;
                    for (size_t i = 0; i != statistics_size; ++i)
                    {
                        readStringBinary(variant_name, *structure_stream);
                        readVarUInt(statistics.shared_variants_statistics[variant_name], *structure_stream);
                    }

                    if (settings.read_statistics == StatisticsMode::READ)
                        structure_state->statistics = std::make_shared<const ColumnDynamic::Statistics>(std::move(statistics));
                }
            }

            structure_state->variant_type = std::move(variant_type);
        }

        state = structure_state;
        addToSubstreamsDeserializeStatesCache(cache, settings.path, state);

        /// We won't read from this stream anymore so we can release it.
        if (settings.release_stream_callback)
            settings.release_stream_callback(settings.path);
    }

    settings.path.pop_back();
    return state;
}

void SerializationDynamic::serializeBinaryBulkStateSuffix(
    SerializeBinaryBulkSettings & settings, SerializeBinaryBulkStatePtr & state) const
{
    auto * dynamic_state = checkAndGetState<SerializeBinaryBulkStateDynamic>(state);

    if (dynamic_state->structure_version.value == SerializationVersion::FLATTENED)
    {
        /// Write suffix for indexes and all flattened types.
        settings.path.push_back(Substream::DynamicData);
        auto indexes_serialization = dynamic_state->flattened_column->indexes_type->getDefaultSerialization();
        indexes_serialization->serializeBinaryBulkStateSuffix(settings, dynamic_state->flattened_indexes_state);
        for (size_t i = 0; i != dynamic_state->flattened_column->types.size(); ++i)
        {
            auto serialization = dynamic_state->flattened_column->types[i]->getSerialization(serialization_info_settings);
            serialization->serializeBinaryBulkStateSuffix(settings, dynamic_state->flattened_states[i]);
        }
        settings.path.pop_back();
        return;
    }

    /// Write statistics in suffix if needed.
    if (settings.write_statistics == SerializeBinaryBulkSettings::StatisticsMode::SUFFIX)
    {
        settings.path.push_back(Substream::DynamicStructure);
        auto * stream = settings.getter(settings.path);
        settings.path.pop_back();

        if (!stream)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Missing stream for Dynamic column structure during serialization of binary bulk state suffix");

        /// In V3 version we have additional flag that indicates if we have statistics or not.
        /// It is needed to be able to write empty statistics if needed.
        if (dynamic_state->structure_version.value == SerializationVersion::V3)
            writeBinary(true, *stream);

        /// First, write statistics for usual variants.
        for (const auto & variant_name : dynamic_state->variant_names)
            writeVarUInt(dynamic_state->statistics.variants_statistics[variant_name], *stream);
        /// Second, write statistics for shared variants.
        writeVarUInt(dynamic_state->statistics.shared_variants_statistics.size(), *stream);
        for (const auto & [variant_name, size] : dynamic_state->statistics.shared_variants_statistics)
        {
            writeStringBinary(variant_name, *stream);
            writeVarUInt(size, *stream);
        }
    }

    settings.path.push_back(Substream::DynamicData);
    dynamic_state->variant_serialization->serializeBinaryBulkStateSuffix(settings, dynamic_state->variant_state);
    settings.path.pop_back();
}

void SerializationDynamic::serializeBinaryBulkWithMultipleStreams(
    const DB::IColumn & column,
    size_t offset,
    size_t limit,
    SerializeBinaryBulkSettings & settings,
    SerializeBinaryBulkStatePtr & state) const
{
    size_t tmp_size = 0;
    serializeBinaryBulkWithMultipleStreamsAndCountTotalSizeOfVariants(column, offset, limit, settings, state, tmp_size);
}

void SerializationDynamic::serializeBinaryBulkWithMultipleStreamsAndCountTotalSizeOfVariants(
    const IColumn & column,
    size_t offset,
    size_t limit,
    SerializeBinaryBulkSettings & settings,
    SerializeBinaryBulkStatePtr & state,
    size_t & total_size_of_variants) const
{
    auto * dynamic_state = checkAndGetState<SerializeBinaryBulkStateDynamic>(state);
    if (dynamic_state->structure_version.value == SerializationVersion::FLATTENED)
    {
        if (offset != 0 || (limit != 0 && limit != column.size()))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Flattened serialization for Dynamic column is supported only when the whole column is serialized. Provided offset and limit: {}/{}", offset, limit);

        settings.path.push_back(Substream::DynamicData);
        /// First, write indexes.
        dynamic_state->flattened_column->indexes_type->getDefaultSerialization()->serializeBinaryBulkWithMultipleStreams(*dynamic_state->flattened_column->indexes_column, 0, 0, settings, dynamic_state->flattened_indexes_state);
        /// Second, write all data of flattened types in corresponding order.
        for (size_t i = 0; i != dynamic_state->flattened_column->types.size(); ++i)
        {
            auto serialization = dynamic_state->flattened_column->types[i]->getSerialization(serialization_info_settings);
            serialization->serializeBinaryBulkWithMultipleStreams(*dynamic_state->flattened_column->columns[i], 0, 0, settings, dynamic_state->flattened_states[i]);
        }
        settings.path.pop_back();
        return;
    }

    const auto & column_dynamic = assert_cast<const ColumnDynamic &>(dynamic_state->column_to_serialize ? *dynamic_state->column_to_serialize : column);
    const auto & variant_info = column_dynamic.getVariantInfo();
    const auto * variant_column = &column_dynamic.getVariantColumn();

    if (!variant_info.variant_type->equals(*dynamic_state->variant_type))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Mismatch of internal columns of Dynamic. Expected: {}, Got: {}", dynamic_state->variant_type->getName(), variant_info.variant_type->getName());

    settings.path.push_back(Substream::DynamicData);
    assert_cast<const SerializationVariant &>(*dynamic_state->variant_serialization)
        .serializeBinaryBulkWithMultipleStreamsAndUpdateVariantStatistics(
            *variant_column,
            offset,
            limit,
            settings,
            dynamic_state->variant_state,
            dynamic_state->statistics.variants_statistics,
            total_size_of_variants);

    if (dynamic_state->recalculate_statistics)
    {
        /// Calculate statistics for shared variants.
        const auto & shared_variant = column_dynamic.getSharedVariant();
        if (!shared_variant.empty())
        {
            const auto & local_discriminators = variant_column->getLocalDiscriminators();
            const auto & offsets = variant_column->getOffsets();
            const auto shared_variant_discr = variant_column->localDiscriminatorByGlobal(column_dynamic.getSharedVariantDiscriminator());
            size_t end = limit == 0 || offset + limit > local_discriminators.size() ? local_discriminators.size() : offset + limit;
            for (size_t i = offset; i != end; ++i)
            {
                if (local_discriminators[i] == shared_variant_discr)
                {
                    auto value = shared_variant.getDataAt(offsets[i]);
                    ReadBufferFromMemory buf(value);
                    auto type = decodeDataType(buf);
                    auto type_name = type->getName();
                    if (auto it = dynamic_state->statistics.shared_variants_statistics.find(type_name); it != dynamic_state->statistics.shared_variants_statistics.end())
                        ++it->second;
                    else if (dynamic_state->statistics.shared_variants_statistics.size() < ColumnDynamic::Statistics::MAX_SHARED_VARIANT_STATISTICS_SIZE)
                        dynamic_state->statistics.shared_variants_statistics.emplace(type_name, 1);
                }
            }
        }
    }
    settings.path.pop_back();
}

void SerializationDynamic::deserializeBinaryBulkWithMultipleStreams(
    IColumn & column,
    size_t limit,
    DeserializeBinaryBulkSettings & settings,
    DeserializeBinaryBulkStatePtr & state,
    SubstreamsCache * cache) const
{
    if (!state)
        return;

    auto & column_dynamic = assert_cast<ColumnDynamic &>(column);
    auto * dynamic_state = checkAndGetState<DeserializeBinaryBulkStateDynamic>(state);
    auto * structure_state = checkAndGetState<DeserializeBinaryBulkStateDynamicStructure>(dynamic_state->structure_state);

    if (structure_state->structure_version.value == SerializationVersion::FLATTENED)
    {
        settings.path.push_back(Substream::DynamicData);

        FlattenedDynamicColumn flattened_column;
        flattened_column.types = structure_state->flattened_data_types;
        flattened_column.indexes_type = structure_state->flattened_indexes_type;
        auto mutable_indexes_column = flattened_column.indexes_type->createColumn();
        /// First, read indexes.
        auto indexes_serialization = flattened_column.indexes_type->getDefaultSerialization();
        indexes_serialization->deserializeBinaryBulkWithMultipleStreams(*mutable_indexes_column, limit, settings, dynamic_state->flattened_indexes_state, cache);
        if (mutable_indexes_column->size() != limit)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Mismatch in flattened Dynamic column: {} rows are expected, but the indexes stream contains only {} rows",
                limit,
                mutable_indexes_column->size());

        flattened_column.indexes_column = std::move(mutable_indexes_column);
        /// Second, read data of all flattened types in corresponding order.
        auto flattened_limits = getLimitsForFlattenedDynamicColumn(*flattened_column.indexes_column, flattened_column.types.size());
        flattened_column.columns.reserve(flattened_column.types.size());
        for (size_t i = 0; i != flattened_column.types.size(); ++i)
        {
            auto type_column = flattened_column.types[i]->createColumn();
            flattened_column.types[i]->getSerialization(serialization_info_settings)->deserializeBinaryBulkWithMultipleStreams(*type_column, flattened_limits[i], settings, dynamic_state->flattened_states[i], cache);
            if (type_column->size() != flattened_limits[i])
                throw Exception(
                    ErrorCodes::INCORRECT_DATA,
                    "Mismatch in flattened Dynamic column: indexes declare {} rows for type {}, but only {} rows were deserialized",
                    flattened_limits[i],
                    flattened_column.types[i]->getName(),
                    type_column->size());
            flattened_column.columns.emplace_back(std::move(type_column));
        }

        settings.path.pop_back();

        unflattenDynamicColumn(std::move(flattened_column), column_dynamic);
        return;
    }

    if (column.empty())
    {
        column_dynamic.setMaxDynamicPaths(structure_state->num_dynamic_types);
        column_dynamic.setVariantType(structure_state->variant_type);
        column_dynamic.setStatistics(structure_state->statistics);
    }

    const auto & variant_info = column_dynamic.getVariantInfo();
    if (!variant_info.variant_type->equals(*structure_state->variant_type))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Mismatch of internal columns of Dynamic. Expected: {}, Got: {}", structure_state->variant_type->getName(), variant_info.variant_type->getName());

    settings.path.push_back(Substream::DynamicData);
    dynamic_state->variant_serialization->deserializeBinaryBulkWithMultipleStreams(column_dynamic.getVariantColumn(), limit, settings, dynamic_state->variant_state, cache);
    settings.path.pop_back();
}

void SerializationDynamic::serializeBinary(const Field & field, WriteBuffer & ostr, const FormatSettings & settings) const
{
    /// See the comment in `deserializeBinary`: the nesting depth comes from the data.
    checkStackSize();

    /// Serialize NULL as Nothing type with no value.
    if (field.isNull())
    {
        encodeDataType(make_intrusive<DataTypeNothing>(), ostr);
        return;
    }

    /// Use LeastSupertypeOnError::Dynamic so that arrays with incompatible element types (e.g. ["text", {"k":1}])
    /// are typed as Array(Dynamic) rather than throwing NO_COMMON_TYPE. Dynamic can hold any element value.
    auto field_type = applyVisitor(FieldToDataType<LeastSupertypeOnError::Dynamic>(), field);
    encodeDataType(field_type, ostr);
    getDataTypesCache().getSerialization(field_type->getName(), field_type)->serializeBinary(field, ostr, settings);
}

void SerializationDynamic::deserializeBinary(Field & field, ReadBuffer & istr, const FormatSettings & settings) const
{
    /// The type of every nested value comes from the data, decoded here, so nothing but the size of
    /// the input bounds the depth of the recursion.
    checkStackSize();

    /// The type of a value of a simple type is encoded by one byte. Take its serialization from the cache instead of
    /// decoding the type and looking up the serialization by the name of the type, which is slow for many small values.
    if (const auto * element = tryReadSimpleType(istr))
    {
        if (isNothing(element->type))
            field = Null();
        else
            element->serialization->deserializeBinary(field, istr, settings);
        return;
    }

    auto field_type = decodeDataType(istr, settings.binary.max_binary_type_complexity);
    if (isNothing(field_type))
    {
        field = Null();
        return;
    }

    getDataTypesCache().getSerialization(field_type->getName(), field_type)->deserializeBinary(field, istr, settings);
}

void SerializationDynamic::serializeBinary(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    serializeBinary(assert_cast<const ColumnDynamic &>(column), row_num, ostr, settings);
}

void SerializationDynamic::serializeBinary(const ColumnDynamic & dynamic_column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    /// See the comment in `deserializeBinary`: the nesting depth comes from the data.
    checkStackSize();

    const auto & variant_info = dynamic_column.getVariantInfo();
    const auto & variant_column = dynamic_column.getVariantColumn();
    auto global_discr = variant_column.globalDiscriminatorAt(row_num);

    /// Serialize NULL as Nothing type with no value.
    if (global_discr == ColumnVariant::NULL_DISCRIMINATOR)
    {
        encodeDataType(make_intrusive<DataTypeNothing>(), ostr);
        return;
    }
    if (global_discr == dynamic_column.getSharedVariantDiscriminator())
    {
        /// Values in the shared variant are encoded with the default format settings. They differ from
        /// the requested binary format only when a `JSON` inside has to be written as a string.
        auto value = dynamic_column.getSharedVariant().getDataAt(variant_column.offsetAt(row_num));
        if (settings.binary.write_json_as_string)
        {
            ReadBufferFromMemory buf(value);
            auto type = decodeDataType(buf);
            if (type->hasDynamicStructure())
            {
                auto serialization = getDataTypesCache().getSerialization(type->getName(), type);
                auto tmp_column = type->createColumn();
                serialization->deserializeBinary(*tmp_column, buf, getDefaultFormatSettings());
                encodeDataType(type, ostr);
                serialization->serializeBinary(*tmp_column, 0, ostr, settings);
                return;
            }
        }

        ostr.write(value.data(), value.size());
        return;
    }

    const auto & variant_type = assert_cast<const DataTypeVariant &>(*variant_info.variant_type).getVariant(global_discr);
    const auto & variant_type_name = variant_info.variant_names[global_discr];
    encodeDataType(variant_type, ostr);
    getDataTypesCache().getSerialization(variant_type_name, variant_type)->serializeBinary(variant_column.getVariantByGlobalDiscriminator(global_discr), variant_column.offsetAt(row_num), ostr, settings);
}

void SerializationDynamic::serializeForHashCalculation(const IColumn & column, size_t row_num, WriteBuffer & ostr) const
{
    /// See the comment in `deserializeBinary`: the nesting depth comes from the data.
    checkStackSize();

    const auto & dynamic_column = assert_cast<const ColumnDynamic &>(column);
    const auto & variant_info = dynamic_column.getVariantInfo();
    const auto & variant_column = dynamic_column.getVariantColumn();
    auto global_discr = variant_column.globalDiscriminatorAt(row_num);

    /// Serialize NULL as Nothing type with no value.
    if (global_discr == ColumnVariant::NULL_DISCRIMINATOR)
    {
        writeStringBinary("Nothing", ostr);
        return;
    }

    /// Check if this value is in shared variant.
    if (global_discr == dynamic_column.getSharedVariantDiscriminator())
    {
        auto value = dynamic_column.getSharedVariant().getDataAt(variant_column.offsetAt(row_num));
        ReadBufferFromMemory value_buf(value);
        auto type = decodeDataType(value_buf);
        auto type_name = type->getName();
        auto serialization = getDataTypesCache().getSerialization(type_name, type);
        auto tmp_column = type->createColumn();
        serialization->deserializeBinary(*tmp_column, value_buf, getDefaultFormatSettings());
        serializeVariantForHashCalculation(*tmp_column, serialization, type, 0, ostr);
        return;
    }

    const auto & variant_type_name = variant_info.variant_names[global_discr];
    const auto & variant_type = assert_cast<const DataTypeVariant &>(*variant_info.variant_type).getVariant(global_discr);
    serializeVariantForHashCalculation(
        variant_column.getVariantByGlobalDiscriminator(global_discr),
        getDataTypesCache().getSerialization(variant_type_name, variant_type),
        variant_type,
        variant_column.offsetAt(row_num),
        ostr);
}

void SerializationDynamic::serializeVariantForHashCalculation(const IColumn & column, const SerializationPtr & serialization, const DataTypePtr & type, size_t row_num, WriteBuffer & ostr)
{
    /// For hash calculation we serialize value type name and then the value.
    encodeDataTypeForHashCalculation(type, ostr);
    serialization->serializeForHashCalculation(column, row_num, ostr);
}

template <typename ReturnType = void, typename DeserializeFunc>
static ReturnType deserializeVariant(
    ColumnVariant & variant_column,
    const SerializationPtr & variant_serialization,
    ColumnVariant::Discriminator global_discr,
    ReadBuffer & istr,
    DeserializeFunc deserialize)
{
    auto & variant = variant_column.getVariantByGlobalDiscriminator(global_discr);
    if constexpr (std::is_same_v<ReturnType, bool>)
    {
        /// The caller tries each variant in turn, so a failed attempt must leave the variant
        /// untouched: a row kept here would have no discriminator and no offset pointing at it.
        size_t prev_size = variant.size();
        if (!deserialize(*variant_serialization, variant, istr))
        {
            if (variant.size() > prev_size)
                variant.popBack(variant.size() - prev_size);
            return ReturnType(false);
        }
    }
    else
    {
        deserialize(*variant_serialization, variant, istr);
    }
    variant_column.getLocalDiscriminators().push_back(variant_column.localDiscriminatorByGlobal(global_discr));
    variant_column.getOffsets().push_back(variant.size() - 1);
    return ReturnType(true);
}

void SerializationDynamic::deserializeBinary(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    deserializeBinary(assert_cast<ColumnDynamic &>(column), istr, settings);
}

void SerializationDynamic::deserializeBinary(ColumnDynamic & dynamic_column, ReadBuffer & istr, const FormatSettings & settings) const
{
    /// See the comment in the Field overload: this is the same recursion on the column-building path.
    checkStackSize();

    DataTypePtr variant_type;
    String variant_type_name;
    /// See the comment in the Field overload.
    if (const auto * element = tryReadSimpleType(istr))
    {
        variant_type = element->type;
        variant_type_name = element->name;
    }
    else
    {
        variant_type = decodeDataType(istr, settings.binary.max_binary_type_complexity);
        if (!isNothing(variant_type))
            variant_type_name = variant_type->getName();
    }

    if (isNothing(variant_type))
    {
        dynamic_column.insertDefault();
        return;
    }

    const auto & variant_serialization = dynamic_column.getVariantSerialization(variant_type, variant_type_name);
    const auto & variant_info = dynamic_column.getVariantInfo();
    auto it = variant_info.variant_name_to_discriminator.find(variant_type_name);
    if (it != variant_info.variant_name_to_discriminator.end())
    {
        deserializeVariant(dynamic_column.getVariantColumn(), variant_serialization, it->second, istr, [&settings](const ISerialization & serialization, IColumn & variant, ReadBuffer & buf){ serialization.deserializeBinary(variant, buf, settings); });
        return;
    }

    /// We don't have this variant yet. Let's try to add it.
    if (dynamic_column.addNewVariant(variant_type))
    {
        auto discr = variant_info.variant_name_to_discriminator.at(variant_type_name);
        deserializeVariant(dynamic_column.getVariantColumn(), variant_serialization, discr, istr, [&settings](const ISerialization & serialization, IColumn & variant, ReadBuffer & buf){ serialization.deserializeBinary(variant, buf, settings); });
        return;
    }

    /// We reached maximum number of variants and couldn't add new variant.
    /// In this case we insert this value into shared variant in binary form.
    auto tmp_variant_column = variant_type->createColumn();
    variant_serialization->deserializeBinary(*tmp_variant_column, istr, settings);
    dynamic_column.insertValueIntoSharedVariant(*tmp_variant_column, variant_type, variant_type_name, 0);
}

template <typename ReadFieldFunc, typename CheckForNullFunc, typename TryDeserializeVariantFunc, typename DeserializeVariant>
static void deserializeTextImpl(
    IColumn & column,
    ReadBuffer & istr,
    const FormatSettings & settings,
    ReadFieldFunc read_field,
    FormatSettings::EscapingRule escaping_rule,
    CheckForNullFunc check_for_null,
    TryDeserializeVariantFunc try_deserialize_variant,
    DeserializeVariant deserialize_variant)
{
    auto & dynamic_column = assert_cast<ColumnDynamic &>(column);
    auto & variant_column = dynamic_column.getVariantColumn();
    const auto & variant_info = dynamic_column.getVariantInfo();
    const auto & variant_types = assert_cast<const DataTypeVariant &>(*variant_info.variant_type).getVariants();
    String field = read_field(istr);

    /// A field that is exactly the null marker of the format is NULL, as in `Variant`,
    /// regardless of whether the caller applies `input_format_null_as_default`.
    ReadBufferFromString null_buf(field);
    if (check_for_null(null_buf) && null_buf.eof())
    {
        dynamic_column.insertDefault();
        return;
    }

    JSONInferenceInfo json_info;
    auto variant_type = tryInferDataTypeByEscapingRule(field, settings, escaping_rule, &json_info);
    if (escaping_rule == FormatSettings::EscapingRule::JSON)
        transformFinalInferredJSONTypeIfNeeded(variant_type, settings, &json_info);

    /// If inferred type is not complete, we cannot add it as a new variant.
    /// Let's try to deserialize this field into existing variants.
    /// If failed, insert this value as String.
    if (!checkIfTypeIsComplete(variant_type))
    {
        /// A variant must consume the whole field, otherwise a value parsed from a part of it would be stored.
        auto try_deserialize_whole_field = [&try_deserialize_variant](const ISerialization & serialization, IColumn & col, ReadBuffer & buf)
        {
            return try_deserialize_variant(serialization, col, buf) && buf.eof();
        };

        size_t shared_variant_discr = dynamic_column.getSharedVariantDiscriminator();
        for (ColumnVariant::Discriminator i = 0; i != variant_types.size(); ++i)
        {
            auto field_buf = std::make_unique<ReadBufferFromString>(field);
            if (i != shared_variant_discr
                && deserializeVariant<bool>(
                    variant_column,
                    dynamic_column.getVariantSerialization(variant_types[i], variant_info.variant_names[i]),
                    i,
                    *field_buf,
                    try_deserialize_whole_field))
                return;
        }

        /// We cannot insert value with incomplete type, insert it as String.
        variant_type = make_intrusive<DataTypeString>();
        /// To be able to deserialize field as String with Quoted escaping rule, it should be quoted.
        /// Use `writeQuotedString` so inner single quotes and backslashes are escaped properly;
        /// naive concatenation `"'" + field + "'"` would terminate prematurely at the first inner
        /// single quote, truncating the stored value (issue #105441).
        if (escaping_rule == FormatSettings::EscapingRule::Quoted && (field.size() < 2 || field.front() != '\'' || field.back() != '\''))
        {
            WriteBufferFromOwnString quoted;
            writeQuotedString(field, quoted);
            field = std::move(quoted.str());
        }
    }

    auto variant_type_name = variant_type->getName();
    if (!variant_info.variant_name_to_discriminator.contains(variant_type_name) && DataTypeFactory::isTypeNameTooDeep(variant_type_name))
        throw Exception(
            ErrorCodes::TOO_DEEP_AST,
            "The type of a value inserted into a Dynamic column is nested too deep: the data type parser would not read its name back (maximum depth {})",
            DataTypeFactory::data_type_max_parse_depth);

    if (dynamic_column.addNewVariant(variant_type, variant_type_name))
    {
        auto field_buf = std::make_unique<ReadBufferFromString>(field);
        auto discr = variant_info.variant_name_to_discriminator.at(variant_type_name);
        deserializeVariant(dynamic_column.getVariantColumn(), dynamic_column.getVariantSerialization(variant_type), discr, *field_buf, deserialize_variant);
        return;
    }

    /// We couldn't add new variant. Insert it into shared variant.
    auto tmp_variant_column = variant_type->createColumn();
    auto field_buf = std::make_unique<ReadBufferFromString>(field);
    deserialize_variant(*dynamic_column.getVariantSerialization(variant_type, variant_type_name), *tmp_variant_column, *field_buf);
    dynamic_column.insertValueIntoSharedVariant(*tmp_variant_column, variant_type, variant_type_name, 0);
}

template <typename NestedSerialize, typename SerializeNull>
static void serializeBinaryEncodedValue(std::string_view value, WriteBuffer & ostr, NestedSerialize nested_serialize, SerializeNull serialize_null)
{
    ReadBufferFromMemory buf(value);
    auto variant_type = decodeDataType(buf);
    if (isNothing(variant_type))
    {
        serialize_null(ostr);
        return;
    }
    auto tmp_variant_column = variant_type->createColumn();
    /// Pass the decoded type so a cache miss doesn't parse the name through DataTypeFactory again.
    auto variant_serialization = getDataTypesCache().getSerialization(variant_type->getName(), variant_type);
    variant_serialization->deserializeBinary(*tmp_variant_column, buf, getDefaultFormatSettings());
    nested_serialize(*variant_serialization, *tmp_variant_column, 0, ostr);
}

template <typename NestedSerialize, typename SerializeNull>
static void serializeTextImpl(
    const IColumn & column,
    size_t row_num,
    WriteBuffer & ostr,
    NestedSerialize nested_serialize,
    SerializeNull serialize_null)
{
    /// See the comment in `deserializeBinary`: the same data-driven nesting is walked here, one level per nested value.
    checkStackSize();

    const auto & dynamic_column = assert_cast<const ColumnDynamic &>(column);
    const auto & variant_column = dynamic_column.getVariantColumn();
    auto global_discr = variant_column.globalDiscriminatorAt(row_num);

    if (global_discr == ColumnVariant::NULL_DISCRIMINATOR)
    {
        serialize_null(ostr);
        return;
    }

    /// Check if this row has value in shared variant. In this case we should first deserialize it from binary format.
    if (global_discr == dynamic_column.getSharedVariantDiscriminator())
    {
        serializeBinaryEncodedValue(dynamic_column.getSharedVariant().getDataAt(variant_column.offsetAt(row_num)), ostr, nested_serialize, serialize_null);
        return;
    }

    /// Otherwise use the serialization of the exact variant this row holds. Getting the serialization of the whole
    /// Variant type instead would build serializations and names of all the variants and go through the globally
    /// locked serialization pool for every value.
    const auto & variant_info = dynamic_column.getVariantInfo();
    const auto & variant_types = assert_cast<const DataTypeVariant &>(*variant_info.variant_type).getVariants();
    nested_serialize(
        *getDataTypesCache().getSerialization(variant_info.variant_names[global_discr], variant_types[global_discr]),
        variant_column.getVariantByGlobalDiscriminator(global_discr),
        variant_column.offsetAt(row_num),
        ostr);
}

SerializationPtr SerializationDynamic::create(size_t max_dynamic_types_, const SerializationInfoSettings & serialization_info_settings_)
{
    return ISerialization::pooled(getHash(max_dynamic_types_, serialization_info_settings_), [=] { return new SerializationDynamic(max_dynamic_types_, serialization_info_settings_); });
}

void SerializationDynamic::serializeTextCSV(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    auto nested_serialize = [&settings](const ISerialization & serialization, const IColumn & col, size_t row, WriteBuffer & buf)
    {
        serialization.serializeTextCSV(col, row, buf, settings);
    };

    auto serialize_null = [&settings](WriteBuffer & buf)
    {
        SerializationNullable::serializeNullCSV(buf, settings);
    };

    serializeTextImpl(column, row_num, ostr, nested_serialize, serialize_null);
}

void SerializationDynamic::deserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    auto read_field = [&settings](ReadBuffer & buf)
    {
        String field;
        readCSVField(field, buf, settings.csv);
        return field;
    };

    auto check_for_null = [&settings](ReadBuffer & buf)
    {
        return SerializationNullable::tryDeserializeNullCSV(buf, settings);
    };

    auto try_deserialize_variant = [&settings](const ISerialization & serialization, IColumn & col, ReadBuffer & buf)
    {
        return serialization.tryDeserializeTextCSV(col, buf, settings);
    };

    auto deserialize_variant = [&settings](const ISerialization & serialization, IColumn & col, ReadBuffer & buf)
    {
        serialization.deserializeTextCSV(col, buf, settings);
    };

    deserializeTextImpl(column, istr, settings, read_field, FormatSettings::EscapingRule::CSV, check_for_null, try_deserialize_variant, deserialize_variant);
}

bool SerializationDynamic::tryDeserializeTextCSV(DB::IColumn & column, DB::ReadBuffer & istr, const DB::FormatSettings & settings) const
{
    deserializeTextCSV(column, istr, settings);
    return true;
}

void SerializationDynamic::serializeTextEscaped(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    auto nested_serialize = [&settings](const ISerialization & serialization, const IColumn & col, size_t row, WriteBuffer & buf)
    {
        serialization.serializeTextEscaped(col, row, buf, settings);
    };

    auto serialize_null = [&settings](WriteBuffer & buf)
    {
        SerializationNullable::serializeNullEscaped(buf, settings);
    };

    serializeTextImpl(column, row_num, ostr, nested_serialize, serialize_null);
}

void SerializationDynamic::deserializeTextEscaped(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    auto read_field = [&settings](ReadBuffer & buf)
    {
        String field;
        /// Preserve escapes for the NULL check and deserialize them only once in the nested serialization.
        settings.tsv.crlf_end_of_line_input ? readTSVFieldCRLF(field, buf) : readTSVField(field, buf);
        return field;
    };

    auto check_for_null = [&settings](ReadBuffer & buf)
    {
        return SerializationNullable::tryDeserializeNullEscaped(buf, settings);
    };

    auto try_deserialize_variant = [&settings](const ISerialization & serialization, IColumn & col, ReadBuffer & buf)
    {
        return serialization.tryDeserializeTextEscaped(col, buf, settings);
    };

    auto deserialize_variant = [&settings](const ISerialization & serialization, IColumn & col, ReadBuffer & buf)
    {
        serialization.deserializeTextEscaped(col, buf, settings);
    };

    deserializeTextImpl(column, istr, settings, read_field, FormatSettings::EscapingRule::Escaped, check_for_null, try_deserialize_variant, deserialize_variant);
}

bool SerializationDynamic::tryDeserializeTextEscaped(DB::IColumn & column, DB::ReadBuffer & istr, const DB::FormatSettings & settings) const
{
    deserializeTextEscaped(column, istr, settings);
    return true;
}

void SerializationDynamic::serializeTextQuoted(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    auto nested_serialize = [&settings](const ISerialization & serialization, const IColumn & col, size_t row, WriteBuffer & buf)
    {
        serialization.serializeTextQuoted(col, row, buf, settings);
    };

    auto serialize_null = [](WriteBuffer & buf)
    {
        SerializationNullable::serializeNullQuoted(buf);
    };

    serializeTextImpl(column, row_num, ostr, nested_serialize, serialize_null);
}

void SerializationDynamic::deserializeTextQuoted(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    auto read_field = [](ReadBuffer & buf)
    {
        String field;
        readQuotedField(field, buf);
        return field;
    };

    auto check_for_null = [](ReadBuffer & buf)
    {
        return SerializationNullable::tryDeserializeNullQuoted(buf);
    };

    auto try_deserialize_variant = [&settings](const ISerialization & serialization, IColumn & col, ReadBuffer & buf)
    {
        return serialization.tryDeserializeTextQuoted(col, buf, settings);
    };

    auto deserialize_variant = [&settings](const ISerialization & serialization, IColumn & col, ReadBuffer & buf)
    {
        serialization.deserializeTextQuoted(col, buf, settings);
    };

    deserializeTextImpl(column, istr, settings, read_field, FormatSettings::EscapingRule::Quoted, check_for_null, try_deserialize_variant, deserialize_variant);
}

bool SerializationDynamic::tryDeserializeTextQuoted(DB::IColumn & column, DB::ReadBuffer & istr, const DB::FormatSettings & settings) const
{
    deserializeTextQuoted(column, istr, settings);
    return true;
}

void SerializationDynamic::serializeTextJSON(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    auto nested_serialize = [&settings](const ISerialization & serialization, const IColumn & col, size_t row, WriteBuffer & buf)
    {
        serialization.serializeTextJSON(col, row, buf, settings);
    };

    auto serialize_null = [](WriteBuffer & buf)
    {
        SerializationNullable::serializeNullJSON(buf);
    };

    serializeTextImpl(column, row_num, ostr, nested_serialize, serialize_null);
}

void SerializationDynamic::serializeTextJSONPretty(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings, size_t indent) const
{
    auto nested_serialize = [&settings, indent](const ISerialization & serialization, const IColumn & col, size_t row, WriteBuffer & buf)
    {
        serialization.serializeTextJSONPretty(col, row, buf, settings, indent);
    };

    auto serialize_null = [](WriteBuffer & buf)
    {
        SerializationNullable::serializeNullJSON(buf);
    };

    serializeTextImpl(column, row_num, ostr, nested_serialize, serialize_null);
}

void SerializationDynamic::serializeBinaryEncodedValueTextJSON(std::string_view value, WriteBuffer & ostr, const FormatSettings & settings, bool pretty, size_t indent)
{
    checkStackSize();
    auto serialize_null = [](WriteBuffer & buf) { SerializationNullable::serializeNullJSON(buf); };
    if (pretty)
        serializeBinaryEncodedValue(value, ostr, [&](const ISerialization & serialization, const IColumn & col, size_t row, WriteBuffer & buf)
            { serialization.serializeTextJSONPretty(col, row, buf, settings, indent); }, serialize_null);
    else
        serializeBinaryEncodedValue(value, ostr, [&](const ISerialization & serialization, const IColumn & col, size_t row, WriteBuffer & buf)
            { serialization.serializeTextJSON(col, row, buf, settings); }, serialize_null);
}

void SerializationDynamic::deserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    auto read_field = [&settings](ReadBuffer & buf)
    {
        String field;
        readJSONField(field, buf, settings.json);
        return field;
    };

    auto check_for_null = [](ReadBuffer & buf)
    {
        return SerializationNullable::tryDeserializeNullJSON(buf);
    };

    auto try_deserialize_variant = [&settings](const ISerialization & serialization, IColumn & col, ReadBuffer & buf)
    {
        return serialization.tryDeserializeTextJSON(col, buf, settings);
    };

    auto deserialize_variant = [&settings](const ISerialization & serialization, IColumn & col, ReadBuffer & buf)
    {
        serialization.deserializeTextJSON(col, buf, settings);
    };

    deserializeTextImpl(column, istr, settings, read_field, FormatSettings::EscapingRule::JSON, check_for_null, try_deserialize_variant, deserialize_variant);
}

bool SerializationDynamic::tryDeserializeTextJSON(DB::IColumn & column, DB::ReadBuffer & istr, const DB::FormatSettings & settings) const
{
    deserializeTextJSON(column, istr, settings);
    return true;
}

void SerializationDynamic::serializeTextRaw(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    auto nested_serialize = [&settings](const ISerialization & serialization, const IColumn & col, size_t row, WriteBuffer & buf)
    {
        serialization.serializeTextRaw(col, row, buf, settings);
    };

    auto serialize_null = [&settings](WriteBuffer & buf)
    {
        SerializationNullable::serializeNullRaw(buf, settings);
    };

    serializeTextImpl(column, row_num, ostr, nested_serialize, serialize_null);
}

void SerializationDynamic::deserializeTextRaw(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    auto read_field = [](ReadBuffer & buf)
    {
        String field;
        readString(field, buf);
        return field;
    };

    auto check_for_null = [&settings](ReadBuffer & buf)
    {
        return SerializationNullable::tryDeserializeNullRaw(buf, settings);
    };

    auto try_deserialize_variant = [&settings](const ISerialization & serialization, IColumn & col, ReadBuffer & buf)
    {
        return serialization.tryDeserializeTextRaw(col, buf, settings);
    };

    auto deserialize_variant = [&settings](const ISerialization & serialization, IColumn & col, ReadBuffer & buf)
    {
        serialization.deserializeTextRaw(col, buf, settings);
    };

    deserializeTextImpl(column, istr, settings, read_field, FormatSettings::EscapingRule::Raw, check_for_null, try_deserialize_variant, deserialize_variant);
}

bool SerializationDynamic::tryDeserializeTextRaw(DB::IColumn & column, DB::ReadBuffer & istr, const DB::FormatSettings & settings) const
{
    deserializeTextRaw(column, istr, settings);
    return true;
}

void SerializationDynamic::serializeText(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    auto nested_serialize = [&settings](const ISerialization & serialization, const IColumn & col, size_t row, WriteBuffer & buf)
    {
        serialization.serializeText(col, row, buf, settings);
    };

    auto serialize_null = [&settings](WriteBuffer & buf)
    {
        SerializationNullable::serializeNullText(buf, settings);
    };

    serializeTextImpl(column, row_num, ostr, nested_serialize, serialize_null);
}

void SerializationDynamic::deserializeWholeText(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const
{
    auto read_field = [](ReadBuffer & buf)
    {
        String field;
        readStringUntilEOF(field, buf);
        return field;
    };

    /// Whole text has no null marker: `CAST('NULL' AS Dynamic)` is the string 'NULL'.
    auto check_for_null = [](ReadBuffer &) { return false; };

    auto try_deserialize_variant = [&settings](const ISerialization & serialization, IColumn & col, ReadBuffer & buf)
    {
        return serialization.tryDeserializeWholeText(col, buf, settings);
    };

    auto deserialize_variant = [&settings](const ISerialization & serialization, IColumn & col, ReadBuffer & buf)
    {
        serialization.deserializeWholeText(col, buf, settings);
    };

    deserializeTextImpl(column, istr, settings, read_field, FormatSettings::EscapingRule::Raw, check_for_null, try_deserialize_variant, deserialize_variant);
}

bool SerializationDynamic::tryDeserializeWholeText(DB::IColumn & column, DB::ReadBuffer & istr, const DB::FormatSettings & settings) const
{
    deserializeWholeText(column, istr, settings);
    return true;
}

void SerializationDynamic::serializeTextXML(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    auto nested_serialize = [&settings](const ISerialization & serialization, const IColumn & col, size_t row, WriteBuffer & buf)
    {
        serialization.serializeTextXML(col, row, buf, settings);
    };

    auto serialize_null = [](WriteBuffer & buf)
    {
        SerializationNullable::serializeNullXML(buf);
    };

    serializeTextImpl(column, row_num, ostr, nested_serialize, serialize_null);
}

void SerializationDynamic::serializeTextMarkdown(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
{
    auto nested_serialize = [&settings](const ISerialization & serialization, const IColumn & col, size_t row, WriteBuffer & buf)
    {
        serialization.serializeTextMarkdown(col, row, buf, settings);
    };

    auto serialize_null = [&settings](WriteBuffer & buf)
    {
        SerializationNullable::serializeNullEscaped(buf, settings);
    };

    serializeTextImpl(column, row_num, ostr, nested_serialize, serialize_null);
}

SerializationPtr SerializationDynamic::createSerializationForType(const DataTypePtr & type) const
{
    return type->getSerialization(serialization_info_settings);
}

}
