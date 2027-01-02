#include <DataTypes/Serializations/SerializationDynamicHelpers.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeTuple.h>
#include <Formats/FormatSettings.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <DataTypes/DataTypesNumber.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnVariant.h>
#include <Columns/ColumnsNumber.h>
#include <IO/ReadBufferFromMemory.h>

#include <algorithm>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int INCORRECT_DATA;
}

namespace
{

bool areDynamicSubcolumnTypesCompatibleImpl(const IDataType & lhs, const IDataType & rhs, bool for_read);
bool dynamicStorageTypesHaveCompatibleIdentity(const IDataType & existing_type, const IDataType & inserted_type);

bool areJSONSubcolumnTypesCompatible(const DataTypeObject & lhs, const DataTypeObject & rhs, bool for_read)
{
    if (lhs.getSchemaFormat() != rhs.getSchemaFormat())
        return false;

    /// On the read path the stored value (`lhs`) is cast to the requested type (`rhs`) before the
    /// requested value or its subcolumn is extracted, so that cast must always succeed without
    /// changing the data. It does when every path the requested type declares is declared by the
    /// stored type with a compatible type: a stored typed path the requested type does not declare
    /// just becomes a dynamic path. E.g. a request `d.JSON.a` also sees rows stored as
    /// `JSON(a UInt64)` or `JSON(a UInt64, b String)`. The opposite direction is not compatible: a
    /// plain `JSON` row is not read as `JSON(a UInt64)`, because parsing its `a` as `UInt64` could
    /// fail (`{"a":"x"}`) or coerce the value (`{"a":"1"}`), while the `Dynamic` element contract is
    /// that rows of another type read as absent. The same holds for skipped paths: the cast to the
    /// requested type drops every path the requested type skips, so a plain `JSON` row read as
    /// `JSON(SKIP b)` would silently lose `b`. Hence every skip rule of the requested type must also
    /// be a skip rule of the stored type; the stored type may skip more, those paths are just absent.
    if (for_read)
    {
        for (const auto & [path, requested_path_type] : rhs.getTypedPaths())
        {
            auto it = lhs.getTypedPaths().find(path);
            if (it == lhs.getTypedPaths().end() || !areDynamicSubcolumnTypesCompatibleImpl(*it->second, *requested_path_type, for_read))
                return false;
        }

        const auto & lhs_paths_to_skip = *lhs.getPathsToSkip();
        const auto & rhs_paths_to_skip = *rhs.getPathsToSkip();
        for (const auto & path : rhs_paths_to_skip.getPaths())
        {
            if (!lhs_paths_to_skip.getPaths().contains(path))
                return false;
        }

        const auto & lhs_regexps = lhs_paths_to_skip.getRegexps();
        for (const auto & regexp : rhs_paths_to_skip.getRegexps())
        {
            if (std::find(lhs_regexps.begin(), lhs_regexps.end(), regexp) == lhs_regexps.end())
                return false;
        }

        return true;
    }

    if (lhs.getTypedPaths().size() != rhs.getTypedPaths().size())
        return false;

    for (const auto & [path, lhs_type] : lhs.getTypedPaths())
    {
        auto it = rhs.getTypedPaths().find(path);
        if (it == rhs.getTypedPaths().end() || !areDynamicSubcolumnTypesCompatibleImpl(*lhs_type, *it->second, for_read))
            return false;
    }

    return *lhs.getPathsToSkip() == *rhs.getPathsToSkip();
}

bool areDynamicSubcolumnTypesCompatibleImpl(const IDataType & lhs, const IDataType & rhs, bool for_read)
{
    /// `IDataType::equals` ignores custom names (`Bool` and `UInt8` share `DataTypeNumber<UInt8>`) and
    /// timezones (`DateTime('UTC')` and `DateTime('Europe/Paris')`), while a `Dynamic` value keeps them
    /// as part of its logical type. Accept equal types only when their names also match; otherwise
    /// fall through to the recursive checks below, whose leaves then reject the pair.
    if (lhs.equals(rhs) && lhs.getName() == rhs.getName())
        return true;

    /// A custom name is a separate logical type: `Ring` is not compatible with `Array(Tuple(Float64, Float64))`
    /// even though both are arrays, so do not recurse into the structure behind a custom name.
    if (lhs.hasCustomName() || rhs.hasCustomName())
        return false;

    if (const auto * lhs_json = typeid_cast<const DataTypeObject *>(&lhs))
    {
        if (const auto * rhs_json = typeid_cast<const DataTypeObject *>(&rhs))
            return areJSONSubcolumnTypesCompatible(*lhs_json, *rhs_json, for_read);
    }

    if (const auto * lhs_array = typeid_cast<const DataTypeArray *>(&lhs))
    {
        if (const auto * rhs_array = typeid_cast<const DataTypeArray *>(&rhs))
            return areDynamicSubcolumnTypesCompatibleImpl(*lhs_array->getNestedType(), *rhs_array->getNestedType(), for_read);
    }

    /// `Map` is stored as `Array(Tuple(key, value))`, so recursing into the nested type also covers
    /// a `JSON` value type, e.g. `Map(String, JSON)` vs `Map(String, JSON(a UInt64))`.
    if (const auto * lhs_map = typeid_cast<const DataTypeMap *>(&lhs))
    {
        if (const auto * rhs_map = typeid_cast<const DataTypeMap *>(&rhs))
            return areDynamicSubcolumnTypesCompatibleImpl(*lhs_map->getNestedType(), *rhs_map->getNestedType(), for_read);
    }

    if (const auto * lhs_nullable = typeid_cast<const DataTypeNullable *>(&lhs))
    {
        if (const auto * rhs_nullable = typeid_cast<const DataTypeNullable *>(&rhs))
            return areDynamicSubcolumnTypesCompatibleImpl(*lhs_nullable->getNestedType(), *rhs_nullable->getNestedType(), for_read);
    }

    if (const auto * lhs_low_cardinality = typeid_cast<const DataTypeLowCardinality *>(&lhs))
    {
        if (const auto * rhs_low_cardinality = typeid_cast<const DataTypeLowCardinality *>(&rhs))
            return areDynamicSubcolumnTypesCompatibleImpl(*lhs_low_cardinality->getDictionaryType(), *rhs_low_cardinality->getDictionaryType(), for_read);
    }

    /// `Dynamic` carries dynamic subcolumns itself, so a request like `Array(Dynamic)` must also see
    /// rows stored as `Array(Dynamic(max_types=2))`: the two differ only in `max_dynamic_types` and
    /// are convertible to each other. This is sound only on the read path, where the stored value is
    /// cast to the requested type before the requested subcolumn is extracted from it. On the
    /// insert/merge path such types must stay partitioned by their exact storage type (see
    /// `typeRequiresExactStorageMatch`), because inserting into an existing variant column requires
    /// an identical layout.
    ///
    /// A nested `Variant` carrier is deliberately NOT handled here. `CAST` between two `Variant`
    /// types is only allowed when the target is an extension of the source, so there is no
    /// conversion between e.g. `Variant(JSON(a UInt64), Int64)` and `Variant(JSON, Int64)` in either
    /// direction; declaring them compatible would only replace the current "row reads as absent"
    /// behaviour with a `CANNOT_CONVERT_TYPE` exception. Supporting it needs a member-wise `Variant`
    /// to `Variant` conversion in `FunctionCast` first.
    if (for_read && typeid_cast<const DataTypeDynamic *>(&lhs) && typeid_cast<const DataTypeDynamic *>(&rhs))
        return true;

    if (const auto * lhs_tuple = typeid_cast<const DataTypeTuple *>(&lhs))
    {
        const auto * rhs_tuple = typeid_cast<const DataTypeTuple *>(&rhs);
        if (!rhs_tuple)
            return false;

        /// An unnamed `Tuple(UInt8)` gets the automatic element name `1`, so it has the same element names as
        /// ``Tuple(`1` UInt8)``, but it is another type (e.g. it is serialized to `JSON` as an array, not an object).
        if (lhs_tuple->hasExplicitNames() != rhs_tuple->hasExplicitNames() || lhs_tuple->getElementNames() != rhs_tuple->getElementNames())
            return false;

        const auto & lhs_elements = lhs_tuple->getElements();
        const auto & rhs_elements = rhs_tuple->getElements();
        if (lhs_elements.size() != rhs_elements.size())
            return false;

        for (size_t i = 0; i != lhs_elements.size(); ++i)
        {
            if (!areDynamicSubcolumnTypesCompatibleImpl(*lhs_elements[i], *rhs_elements[i], for_read))
                return false;
        }

        return true;
    }

    return false;
}

bool dynamicStorageTypesHaveCompatibleIdentity(const IDataType & existing_type, const IDataType & inserted_type)
{
    if ((existing_type.hasCustomName() || inserted_type.hasCustomName()) && existing_type.getName() != inserted_type.getName())
        return false;

    if (const auto * existing_object = typeid_cast<const DataTypeObject *>(&existing_type))
    {
        const auto * inserted_object = typeid_cast<const DataTypeObject *>(&inserted_type);
        return inserted_object && existing_object->equals(*inserted_object);
    }

    if (const auto * existing_array = typeid_cast<const DataTypeArray *>(&existing_type))
    {
        const auto * inserted_array = typeid_cast<const DataTypeArray *>(&inserted_type);
        return inserted_array
            && dynamicStorageTypesHaveCompatibleIdentity(*existing_array->getNestedType(), *inserted_array->getNestedType());
    }

    if (const auto * existing_map = typeid_cast<const DataTypeMap *>(&existing_type))
    {
        const auto * inserted_map = typeid_cast<const DataTypeMap *>(&inserted_type);
        return inserted_map
            && dynamicStorageTypesHaveCompatibleIdentity(*existing_map->getNestedType(), *inserted_map->getNestedType());
    }

    if (const auto * existing_nullable = typeid_cast<const DataTypeNullable *>(&existing_type))
    {
        const auto * inserted_nullable = typeid_cast<const DataTypeNullable *>(&inserted_type);
        return inserted_nullable
            && dynamicStorageTypesHaveCompatibleIdentity(*existing_nullable->getNestedType(), *inserted_nullable->getNestedType());
    }

    if (const auto * existing_low_cardinality = typeid_cast<const DataTypeLowCardinality *>(&existing_type))
    {
        const auto * inserted_low_cardinality = typeid_cast<const DataTypeLowCardinality *>(&inserted_type);
        return inserted_low_cardinality
            && dynamicStorageTypesHaveCompatibleIdentity(
                *existing_low_cardinality->getDictionaryType(),
                *inserted_low_cardinality->getDictionaryType());
    }

    if (const auto * existing_tuple = typeid_cast<const DataTypeTuple *>(&existing_type))
    {
        const auto * inserted_tuple = typeid_cast<const DataTypeTuple *>(&inserted_type);
        /// See the comment in `areDynamicSubcolumnTypesCompatibleImpl`: an unnamed and a named `Tuple` differ even
        /// with the same element names.
        if (!inserted_tuple || existing_tuple->hasExplicitNames() != inserted_tuple->hasExplicitNames()
            || existing_tuple->getElementNames() != inserted_tuple->getElementNames())
            return false;

        const auto & existing_elements = existing_tuple->getElements();
        const auto & inserted_elements = inserted_tuple->getElements();
        if (existing_elements.size() != inserted_elements.size())
            return false;

        for (size_t i = 0; i != existing_elements.size(); ++i)
        {
            if (!dynamicStorageTypesHaveCompatibleIdentity(*existing_elements[i], *inserted_elements[i]))
                return false;
        }

        return true;
    }

    /// A leaf type must keep its exact identity, including the parts `IDataType::equals` ignores,
    /// such as the timezone of `DateTime` and `DateTime64` or a custom name like `Bool`.
    return existing_type.getName() == inserted_type.getName();
}

/// Iterate over rows in Dynamic column and create an indexes column with indexes of each type in the flattened list.
template <typename IndexesColumn>
ColumnPtr createIndexes(
    const ColumnDynamic & dynamic_column,
    /// Map (discriminator -> index) for types that are stored separately as variants.
    const std::unordered_map<ColumnVariant::Discriminator, size_t> & discriminator_to_index,
    /// Map (type name -> index) for types that are stored together in shared variant.
    const std::unordered_map<String, size_t> & shared_variant_type_to_index,
    /// Index that should be used for Null values.
    size_t null_index)
{
    auto column = IndexesColumn::create();
    auto & data = column->getData();
    data.reserve(dynamic_column.size());
    const auto & variant_column = dynamic_column.getVariantColumn();
    const auto & local_discriminators = variant_column.getLocalDiscriminators();
    const auto & offsets = variant_column.getOffsets();
    auto shared_variant_discr = dynamic_column.getSharedVariantDiscriminator();
    const auto & shared_variant_column = dynamic_column.getSharedVariant();
    for (size_t i = 0; i != local_discriminators.size(); ++i)
    {
        auto global_discr = variant_column.globalDiscriminatorByLocal(local_discriminators[i]);
        if (global_discr == ColumnVariant::NULL_DISCRIMINATOR)
        {
            data.push_back(static_cast<IndexesColumn::ValueType>(null_index));
        }
        else if (global_discr == shared_variant_discr)
        {
            auto value = shared_variant_column.getDataAt(offsets[i]);
            ReadBufferFromMemory buf(value);
            auto type = decodeDataType(buf);
            data.push_back(static_cast<IndexesColumn::ValueType>(shared_variant_type_to_index.at(type->getName())));
        }
        else
        {
            data.push_back(static_cast<IndexesColumn::ValueType>(discriminator_to_index.at(global_discr)));
        }
    }

    return column;
}

}

FlattenedDynamicColumn flattenDynamicColumn(const ColumnDynamic & dynamic_column)
{
    const auto & variant_info = dynamic_column.getVariantInfo();
    const auto & variant_types = assert_cast<const DataTypeVariant &>(*variant_info.variant_type).getVariants();
    const auto & variant_column = dynamic_column.getVariantColumn();
    auto shared_variant_discr = dynamic_column.getSharedVariantDiscriminator();
    FlattenedDynamicColumn flattened_dynamic_column;
    /// Mapping from the discriminator of a variant to an index of this type in flattened list.
    std::unordered_map<ColumnVariant::Discriminator, size_t> discriminator_to_index;
    for (ColumnVariant::Discriminator i = 0; i != variant_types.size(); ++i)
    {
        /// SharedVariant will be processed later.
        if (i == shared_variant_discr)
            continue;

        discriminator_to_index[i] = flattened_dynamic_column.types.size();
        flattened_dynamic_column.types.push_back(variant_types[i]);
        flattened_dynamic_column.columns.push_back(variant_column.getVariantPtrByGlobalDiscriminator(i));
    }

    /// Collect all types from SharedVariant.
    std::unordered_map<String, std::pair<MutableColumnPtr, DataTypePtr>> shared_variant_columns;
    const auto & shared_variant_column = dynamic_column.getSharedVariant();
    FormatSettings format_settings;
    for (size_t i = 0; i != shared_variant_column.size(); ++i)
    {
        auto value = shared_variant_column.getDataAt(i);
        ReadBufferFromMemory buf(value);
        auto type = decodeDataType(buf);
        auto type_name = type->getName();
        auto it = shared_variant_columns.find(type_name);
        /// If we see this type for the first time, add it to the map and create a column for it.
        if (it == shared_variant_columns.end())
            it = shared_variant_columns.emplace(type_name, std::make_pair(type->createColumn(), type)).first;

        /// Deserialize value into the corresponding column.
        type->getDefaultSerialization()->deserializeBinary(*shared_variant_columns[type_name].first, buf, format_settings);
    }

    /// Append the deserialized shared-variant columns to the flattened list.
    flattened_dynamic_column.columns.reserve(flattened_dynamic_column.columns.size() + shared_variant_columns.size());
    flattened_dynamic_column.types.reserve(flattened_dynamic_column.types.size() + shared_variant_columns.size());
    /// Mapping from the type name from shared variant to an index of this type in flattened list.
    std::unordered_map<String, size_t> shared_variant_type_to_index;
    for (const auto & [type_name, column_with_type] : shared_variant_columns)
    {
        shared_variant_type_to_index[type_name] = flattened_dynamic_column.columns.size();
        flattened_dynamic_column.columns.push_back(column_with_type.first->getPtr());
        flattened_dynamic_column.types.push_back(column_with_type.second);
    }

    /// Now choose type for indexes column and create it.
    size_t num_indexes = flattened_dynamic_column.types.size() + 1; /// +1 for NULL index.
    flattened_dynamic_column.indexes_type = getSmallestIndexesType(num_indexes);
    switch (flattened_dynamic_column.indexes_type->getTypeId())
    {
        case TypeIndex::UInt8:
            flattened_dynamic_column.indexes_column = createIndexes<ColumnUInt8>(dynamic_column, discriminator_to_index, shared_variant_type_to_index, flattened_dynamic_column.types.size());
            break;
        case TypeIndex::UInt16:
            flattened_dynamic_column.indexes_column = createIndexes<ColumnUInt16>(dynamic_column, discriminator_to_index, shared_variant_type_to_index, flattened_dynamic_column.types.size());
            break;
        case TypeIndex::UInt32:
            flattened_dynamic_column.indexes_column = createIndexes<ColumnUInt32>(dynamic_column, discriminator_to_index, shared_variant_type_to_index, flattened_dynamic_column.types.size());
            break;
        case TypeIndex::UInt64:
            flattened_dynamic_column.indexes_column = createIndexes<ColumnUInt64>(dynamic_column, discriminator_to_index, shared_variant_type_to_index, flattened_dynamic_column.types.size());
            break;
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type as type of indices column type: {}", flattened_dynamic_column.indexes_type->getName());
    }

    return flattened_dynamic_column;
}

namespace
{

/// Fill usual Dynamic column with the data of flattened Dynamic column representation.
template <typename IndexesColumn>
void fillDynamicColumn(
    FlattenedDynamicColumn && flattened_column,
    ColumnDynamic & dynamic_column,
    /// Map (index -> discriminator) for types that will be stored as separate variants.
    const std::unordered_map<size_t, ColumnVariant::Discriminator> & index_to_discriminator,
    /// All types with index starting from this should be inserted into shared variant.
    size_t first_index_for_shared_variant)
{
    const auto & indexes_data = assert_cast<const IndexesColumn &>(*flattened_column.indexes_column).getData();
    dynamic_column.reserve(dynamic_column.size() + indexes_data.size());
    auto & variant_column = dynamic_column.getVariantColumn();
    auto & local_discriminators = variant_column.getLocalDiscriminators();
    auto & offsets = variant_column.getOffsets();
    auto shared_variant_discr = dynamic_column.getSharedVariantDiscriminator();
    auto & shared_variant = dynamic_column.getSharedVariant();
    /// For NULL values we use index equal to the total number of types.
    size_t null_index = flattened_column.types.size();
    std::vector<size_t> flattened_columns_offsets(flattened_column.columns.size(), 0);
    for (size_t i = 0; i != indexes_data.size(); ++i)
    {
        auto index = indexes_data[i];
        if (index > null_index)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Incorrect index {} in indexes column of flattened Dynamic column at row {}: "
                "the index should be in range [0, {}] (there are {} types, index {} is reserved for NULL values)",
                static_cast<UInt64>(index),
                i,
                null_index,
                flattened_column.types.size(),
                null_index);

        if (index == null_index)
        {
            local_discriminators.push_back(ColumnVariant::NULL_DISCRIMINATOR);
            offsets.emplace_back();
        }
        else if (index < first_index_for_shared_variant)
        {
            auto global_discr = index_to_discriminator.at(index);
            local_discriminators.push_back(variant_column.localDiscriminatorByGlobal(global_discr));
            /// If we see this type for the first time, replace the corresponding variant column with the data of this type.
            if (flattened_columns_offsets[index] == 0)
                variant_column.getVariantPtrByGlobalDiscriminator(global_discr) = IColumn::mutate(std::move(flattened_column.columns[index]));
            offsets.push_back(flattened_columns_offsets[index]);
            ++flattened_columns_offsets[index];
        }
        else
        {
            /// Insert value of this type into shared variant.
            local_discriminators.push_back(variant_column.localDiscriminatorByGlobal(shared_variant_discr));
            offsets.push_back(shared_variant.size());
            ColumnDynamic::serializeValueIntoSharedVariant(
                shared_variant,
                *flattened_column.columns[index],
                flattened_column.types[index],
                flattened_column.types[index]->getDefaultSerialization(),
                flattened_columns_offsets[index]);
            ++flattened_columns_offsets[index];
        }
    }
}

}

void unflattenDynamicColumn(FlattenedDynamicColumn && flattened_column, ColumnDynamic & dynamic_column)
{
    /// Iterate over types and try to add them as new variants into Dynamic column until the limit is reached.
    size_t first_index_for_shared_variant = flattened_column.types.size();
    for (size_t i = 0; i != flattened_column.types.size(); ++i)
    {
        auto type_name = flattened_column.types[i]->getName();
        /// If a type cannot be added as a new variant, it means that the limit is reached
        /// and all remaining variants should be inserted into shared variant.
        if (!dynamic_column.addNewVariant(flattened_column.types[i], type_name))
        {
            first_index_for_shared_variant = i;
            break;
        }
    }

    /// Map (index -> discriminator) for types that were successfully added as variants.
    std::unordered_map<size_t, ColumnVariant::Discriminator> index_to_discriminator;
    for (size_t i = 0; i != first_index_for_shared_variant; ++i)
        index_to_discriminator[i] = dynamic_column.getVariantInfo().variant_name_to_discriminator.at(flattened_column.types[i]->getName());


    switch (flattened_column.indexes_type->getTypeId())
    {
        case TypeIndex::UInt8:
            fillDynamicColumn<ColumnUInt8>(std::move(flattened_column), dynamic_column, index_to_discriminator, first_index_for_shared_variant);
            break;
        case TypeIndex::UInt16:
            fillDynamicColumn<ColumnUInt16>(std::move(flattened_column), dynamic_column, index_to_discriminator, first_index_for_shared_variant);
            break;
        case TypeIndex::UInt32:
            fillDynamicColumn<ColumnUInt32>(std::move(flattened_column), dynamic_column, index_to_discriminator, first_index_for_shared_variant);
            break;
        case TypeIndex::UInt64:
            fillDynamicColumn<ColumnUInt64>(std::move(flattened_column), dynamic_column, index_to_discriminator, first_index_for_shared_variant);
            break;
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected type of indexes in flattened Dynamic column: {}", flattened_column.indexes_type->getName());
    }
}

namespace
{

template <typename IndexesColumn>
std::vector<size_t> getLimitsImpl(const IColumn & indexes_column, size_t num_types)
{
    const auto & data = assert_cast<const IndexesColumn &>(indexes_column).getData();
    std::vector<size_t> limits(num_types);
    for (size_t i = 0; i != data.size(); ++i)
    {
        if (data[i] < num_types)
            ++limits[data[i]];
    }

    return limits;
}

}

std::vector<size_t> getLimitsForFlattenedDynamicColumn(const IColumn & indexes_column, size_t num_types)
{
    switch (indexes_column.getDataType())
    {
        case TypeIndex::UInt8:
            return getLimitsImpl<ColumnUInt8>(indexes_column, num_types);
        case TypeIndex::UInt16:
            return getLimitsImpl<ColumnUInt16>(indexes_column, num_types);
        case TypeIndex::UInt32:
            return getLimitsImpl<ColumnUInt32>(indexes_column, num_types);
        case TypeIndex::UInt64:
            return getLimitsImpl<ColumnUInt64>(indexes_column, num_types);
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected column type of indexes in flattened Dynamic column: {}", indexes_column.getName());
    }
}

bool areDynamicSubcolumnTypesCompatible(const DataTypePtr & lhs, const DataTypePtr & rhs)
{
    return areDynamicSubcolumnTypesCompatibleImpl(*lhs, *rhs, /*for_read=*/ false);
}

bool areDynamicSubcolumnTypesCompatibleForRead(const DataTypePtr & stored_type, const DataTypePtr & requested_type)
{
    return areDynamicSubcolumnTypesCompatibleImpl(*stored_type, *requested_type, /*for_read=*/ true);
}

bool areDynamicStorageTypesCompatible(const DataTypePtr & existing_type, const DataTypePtr & inserted_type)
{
    return areDynamicSubcolumnTypesCompatible(existing_type, inserted_type)
        && dynamicStorageTypesHaveCompatibleIdentity(*existing_type, *inserted_type);
}

}
