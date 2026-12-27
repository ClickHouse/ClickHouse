#include <Columns/ColumnDynamic.h>

#include <Columns/ColumnCompressed.h>
#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <DataTypes/FieldToDataType.h>
#include <DataTypes/Serializations/SerializationDynamicHelpers.h>
#include <DataTypes/Serializations/SerializationString.h>
#include <Formats/FormatSettings.h>
#include <IO/Operators.h>
#include <IO/ReadBufferFromMemory.h>
#include <base/unaligned.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteBufferFromVector.h>
#include <Interpreters/convertFieldToType.h>
#include <Processors/Transforms/ColumnGathererTransform.h>
#include <Common/Arena.h>
#include <Common/HashTable/Hash.h>
#include <Common/PODArray.h>
#include <Common/SipHash.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/checkStackSize.h>

#include <algorithm>
#include <array>

namespace DB
{

namespace ErrorCodes
{
    extern const int ATTEMPT_TO_READ_AFTER_EOF;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int PARAMETER_OUT_OF_BOUND;
}

namespace
{

template <typename Container, typename Compare>
void sortAndKeepTop(Container & container, size_t limit, Compare compare)
{
    if (container.size() <= limit)
    {
        std::sort(container.begin(), container.end(), compare);
        return;
    }

    if (limit == 0)
    {
        container.clear();
        return;
    }

    auto nth = container.begin() + limit;
    std::nth_element(container.begin(), nth, container.end(), compare);
    container.resize(limit);
    std::sort(container.begin(), container.end(), compare);
}

bool mappingCollapsesDiscriminators(const VectorWithMemoryTracking<ColumnVariant::Discriminator> & discriminators_mapping)
{
    std::array<bool, ColumnVariant::MAX_NESTED_COLUMNS + 1> seen = {};
    for (auto discriminator : discriminators_mapping)
    {
        if (seen[discriminator])
            return true;

        seen[discriminator] = true;
    }

    return false;
}

/// True if the field has an `Object` at any level. Only such a field can be inferred as a type with `JSON`.
bool fieldContainsObject(const Field & field)
{
    switch (field.getType())
    {
        case Field::Types::Object:
            return true;
        case Field::Types::Array:
            return std::ranges::any_of(field.safeGet<Array>(), fieldContainsObject);
        case Field::Types::Tuple:
            return std::ranges::any_of(field.safeGet<Tuple>(), fieldContainsObject);
        case Field::Types::Map:
            return std::ranges::any_of(field.safeGet<Map>(), fieldContainsObject);
        default:
            return false;
    }
}

bool canMergeTypeIntoExistingDynamicVariant(const DataTypePtr & existing_type, const DataTypePtr & inserted_type)
{
    return areDynamicSubcolumnTypesCompatible(existing_type, inserted_type);
}

bool canStoreTypedValueInExistingDynamicVariant(const DataTypePtr & existing_type, const DataTypePtr & inserted_type)
{
    return areDynamicStorageTypesCompatible(existing_type, inserted_type);
}

}

/// `JSON(...)` variants must stay partitioned by exact storage type: reusing a variant whose
/// storage type differs from the inserted value's type breaks `dynamicType`, serialization
/// and subcolumn reads. `FieldToDataType` can infer `JSON` not only at the top level but
/// also wrapped in containers (e.g. `Array(JSON)` for `[{'b':'x'}]`), so the exact-storage
/// guard in `insert` must recurse through containers, not only check the top-level type.
bool typeRequiresExactStorageMatch(const IDataType & type)
{
    if (typeid_cast<const DataTypeObject *>(&type))
        return true;
    if (const auto * array_type = typeid_cast<const DataTypeArray *>(&type))
        return typeRequiresExactStorageMatch(*array_type->getNestedType());
    if (const auto * map_type = typeid_cast<const DataTypeMap *>(&type))
        return typeRequiresExactStorageMatch(*map_type->getNestedType());
    if (const auto * nullable_type = typeid_cast<const DataTypeNullable *>(&type))
        return typeRequiresExactStorageMatch(*nullable_type->getNestedType());
    if (const auto * low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(&type))
        return typeRequiresExactStorageMatch(*low_cardinality_type->getDictionaryType());
    if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(&type))
    {
        for (const auto & element : tuple_type->getElements())
        {
            if (typeRequiresExactStorageMatch(*element))
                return true;
        }
        return false;
    }
    return false;
}

/// Shared variant will contain String values but we cannot use usual String type
/// because we can have regular variant with type String.
/// To solve it, we use String type with custom name for shared variant.
const DataTypePtr & ColumnDynamic::getSharedVariantDataType()
{
    static thread_local DataTypePtr type = DataTypeFactory::instance().getCustom("String", std::make_unique<DataTypeCustomDesc>(std::make_unique<DataTypeCustomFixedName>(getSharedVariantTypeName())));
    return type;
}

ColumnDynamic::ColumnDynamic(size_t max_dynamic_types_) : max_dynamic_types(max_dynamic_types_), global_max_dynamic_types(max_dynamic_types)
{
    /// Create Variant with shared variant.
    setVariantType(make_intrusive<DataTypeVariant>(DataTypes{getSharedVariantDataType()}));
}

ColumnDynamic::ColumnDynamic(
    MutableColumnPtr variant_column_,
    const DataTypePtr & variant_type_,
    size_t max_dynamic_types_,
    size_t global_max_dynamic_types_,
    const StatisticsPtr & statistics_,
    bool dynamic_structure_is_fixed_)
    : variant_column(std::move(variant_column_))
    /// Use the const overload of `WrappedPtr::get` so this constructor can be reached from
    /// `ColumnDynamic::create(const ColumnPtr &, ...)` with shared inputs (where the non-const
    /// `WrappedPtr::get` would `chassert(use_count() == 1)` via `assumeMutableRef`). The cached
    /// `variant_column_ptr` is used for read access in immutable mode; mutating operations
    /// require going through `IColumn::mutate`, which deep-clones the variant column first.
    , variant_column_ptr(assert_cast<ColumnVariant *>(const_cast<IColumn *>(std::as_const(variant_column).get())))
    , max_dynamic_types(max_dynamic_types_)
    , global_max_dynamic_types(global_max_dynamic_types_)
    , dynamic_structure_is_fixed(dynamic_structure_is_fixed_)
    , statistics(statistics_)
{
    createVariantInfo(variant_type_);
}

ColumnDynamic::ColumnDynamic(
    MutableColumnPtr variant_column_,
    const VariantInfo & variant_info_,
    size_t max_dynamic_types_,
    size_t global_max_dynamic_types_,
    const StatisticsPtr & statistics_,
    bool dynamic_structure_is_fixed_)
    : variant_column(std::move(variant_column_))
    /// Use the const overload of `WrappedPtr::get` so this constructor can be reached from
    /// `ColumnDynamic::create(const ColumnPtr &, ...)` with shared inputs (where the non-const
    /// `WrappedPtr::get` would `chassert(use_count() == 1)` via `assumeMutableRef`). The cached
    /// `variant_column_ptr` is used for read access in immutable mode; mutating operations
    /// require going through `IColumn::mutate`, which deep-clones the variant column first.
    , variant_column_ptr(assert_cast<ColumnVariant *>(const_cast<IColumn *>(std::as_const(variant_column).get())))
    , variant_info(variant_info_)
    , max_dynamic_types(max_dynamic_types_)
    , global_max_dynamic_types(global_max_dynamic_types_)
    , dynamic_structure_is_fixed(dynamic_structure_is_fixed_)
    , statistics(statistics_)
{
}

void ColumnDynamic::setVariantType(const DataTypePtr & variant_type)
{
    if (variant_column && !empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Setting specific variant type is allowed only for empty dynamic column");

    variant_column = variant_type->createColumn();
    variant_column_ptr = assert_cast<ColumnVariant *>(variant_column.get());
    createVariantInfo(variant_type);
}

void ColumnDynamic::setMaxDynamicPaths(size_t max_dynamic_type_)
{
    if (variant_column && !empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Setting specific max_dynamic_type parameter is allowed only for empty dynamic column");

    max_dynamic_types = max_dynamic_type_;
}

void ColumnDynamic::createVariantInfo(const DataTypePtr & variant_type)
{
    variant_info.variant_type = variant_type;
    variant_info.variant_name = variant_type->getName();
    const auto & variants = assert_cast<const DataTypeVariant &>(*variant_type).getVariants();
    variant_info.variant_names.clear();
    variant_info.variant_names.reserve(variants.size());
    variant_info.variant_name_to_discriminator.clear();
    variant_info.variant_name_to_discriminator.reserve(variants.size());
    variant_info.variant_serializations.clear();
    variant_info.variant_serializations.reserve(variants.size());
    for (ColumnVariant::Discriminator discr = 0; discr != variants.size(); ++discr)
    {
        const auto & variant_name = variant_info.variant_names.emplace_back(variants[discr]->getName());
        variant_info.variant_name_to_discriminator[variant_name] = discr;
        variant_info.variant_serializations.push_back(variants[discr]->getDefaultSerialization());
    }

    auto shared_variant_it = variant_info.variant_name_to_discriminator.find(getSharedVariantTypeName());
    if (shared_variant_it == variant_info.variant_name_to_discriminator.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Variant in Dynamic column doesn't contain shared variant");
    variant_info.shared_variant_discriminator = shared_variant_it->second;
}

bool ColumnDynamic::addNewVariant(const DataTypePtr & new_variant, const String & new_variant_name)
{
    /// Check if we already have such variant.
    if (variant_info.variant_name_to_discriminator.contains(new_variant_name))
        return true;

    /// Check if we reached maximum number of variants.
    if (!canAddNewVariant())
    {
        /// Dynamic column should always have shared variant.
        if (!variant_info.variant_name_to_discriminator.contains(getSharedVariantTypeName()))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Maximum number of variants reached, but no shared variant exists");

        return false;
    }

    const DataTypes & current_variants = assert_cast<const DataTypeVariant &>(*variant_info.variant_type).getVariants();
    DataTypes all_variants = current_variants;
    all_variants.push_back(new_variant);
    auto new_variant_type = make_intrusive<DataTypeVariant>(all_variants);
    updateVariantInfoAndExpandVariantColumn(new_variant_type);
    return true;
}

void extendVariantColumn(
    IColumn & variant_column,
    const DataTypePtr & old_variant_type,
    const DataTypePtr & new_variant_type,
    UnorderedMapWithMemoryTracking<String, UInt8> old_variant_name_to_discriminator)
{
    const DataTypes & current_variants =  assert_cast<const DataTypeVariant *>(old_variant_type.get())->getVariants();
    const DataTypes & new_variants = assert_cast<const DataTypeVariant *>(new_variant_type.get())->getVariants();

    VectorWithMemoryTracking<std::pair<MutableColumnPtr, ColumnVariant::Discriminator>> new_variant_columns_and_discriminators_to_add;
    new_variant_columns_and_discriminators_to_add.reserve(new_variants.size() - current_variants.size());
    VectorWithMemoryTracking<ColumnVariant::Discriminator> current_to_new_discriminators;
    current_to_new_discriminators.resize(current_variants.size());

    for (ColumnVariant::Discriminator discr = 0; discr != new_variants.size(); ++discr)
    {
        auto current_it = old_variant_name_to_discriminator.find(new_variants[discr]->getName());
        if (current_it == old_variant_name_to_discriminator.end())
            new_variant_columns_and_discriminators_to_add.emplace_back(new_variants[discr]->createColumn(), discr);
        else
            current_to_new_discriminators[current_it->second] = discr;
    }

    assert_cast<ColumnVariant &>(variant_column).extend(current_to_new_discriminators, std::move(new_variant_columns_and_discriminators_to_add));
}

void ColumnDynamic::updateVariantInfoAndExpandVariantColumn(const DataTypePtr & new_variant_type)
{
    extendVariantColumn(*variant_column, variant_info.variant_type, new_variant_type, variant_info.variant_name_to_discriminator);
    createVariantInfo(new_variant_type);

    /// Clear mappings cache because now with new Variant we will have new mappings.
    variant_mappings_cache.clear();
    /// Invalidate statistics because they refer to the old set of variants.
    statistics.reset();
}

VectorWithMemoryTracking<ColumnVariant::Discriminator> * ColumnDynamic::combineVariants(const ColumnDynamic::VariantInfo & other_variant_info)
{
    /// Check if we already have global discriminators mapping for other Variant in cache.
    /// It's used to not calculate the same mapping each call of insertFrom with the same columns.
    auto cache_it = variant_mappings_cache.find(other_variant_info.variant_name);
    if (cache_it != variant_mappings_cache.end())
        return &cache_it->second;

    /// Check if we already tried to combine these variants but failed due to max_dynamic_types limit.
    if (variants_with_failed_combination.contains(other_variant_info.variant_name))
        return nullptr;

    const DataTypes & other_variants = assert_cast<const DataTypeVariant &>(*other_variant_info.variant_type).getVariants();
    const DataTypes & current_variants = assert_cast<const DataTypeVariant &>(*variant_info.variant_type).getVariants();

    DataTypes result_variants = current_variants;
    Names result_variant_names = variant_info.variant_names;
    VectorWithMemoryTracking<String> other_to_target_variant_names;
    other_to_target_variant_names.reserve(other_variants.size());
    for (size_t i = 0; i != other_variants.size(); ++i)
    {
        const auto & other_variant_name = other_variant_info.variant_names[i];

        if (variant_info.variant_name_to_discriminator.contains(other_variant_name))
        {
            other_to_target_variant_names.push_back(other_variant_name);
            continue;
        }

        std::optional<size_t> compatible_variant_index;
        for (size_t j = 0; j != result_variants.size(); ++j)
        {
            if (result_variant_names[j] == getSharedVariantTypeName())
                continue;

            if (canStoreTypedValueInExistingDynamicVariant(result_variants[j], other_variants[i]))
            {
                compatible_variant_index = j;
                break;
            }
        }

        if (compatible_variant_index)
        {
            other_to_target_variant_names.push_back(result_variant_names[*compatible_variant_index]);
            continue;
        }

        other_to_target_variant_names.push_back(other_variant_name);
        result_variants.push_back(other_variants[i]);
        result_variant_names.push_back(other_variant_name);
    }

    /// If we have new variants we need to update current variant info and extend Variant column
    if (result_variants.size() != current_variants.size())
    {
        /// We cannot combine Variants if total number of variants exceeds max_dynamic_types.
        if (!canAddNewVariants(result_variants.size() - current_variants.size()))
        {
            /// Remember that we cannot combine our variant with this one, so we will not try to do it again.
            variants_with_failed_combination.insert(other_variant_info.variant_name);
            return nullptr;
        }

        auto new_variant_type = make_intrusive<DataTypeVariant>(result_variants);
        updateVariantInfoAndExpandVariantColumn(new_variant_type);
    }

    /// Create a global discriminators mapping for other variant.
    VectorWithMemoryTracking<ColumnVariant::Discriminator> other_to_new_discriminators;
    other_to_new_discriminators.reserve(other_variants.size());
    for (const auto & target_variant_name : other_to_target_variant_names)
        other_to_new_discriminators.push_back(variant_info.variant_name_to_discriminator.at(target_variant_name));

    /// Save mapping to cache to not calculate it again for the same Variants.
    auto [it, _] = variant_mappings_cache.emplace(other_variant_info.variant_name, std::move(other_to_new_discriminators));
    return &it->second;
}

void ColumnDynamic::insert(const Field & x)
{
    if (x.isNull())
    {
        insertDefault();
        return;
    }

    auto & variant_col = getVariantColumn();
    auto shared_variant_discr = getSharedVariantDiscriminator();
    /// Use LeastSupertypeOnError::Dynamic so that arrays with incompatible element types (e.g. ["text", {"k":1}])
    /// are typed as Array(Dynamic) rather than throwing NO_COMMON_TYPE. Dynamic can hold any element value.
    /// The type is needed before the loop below only for a field with an object, which can be inferred as `JSON`.
    DataTypePtr field_data_type;
    if (fieldContainsObject(x))
        field_data_type = applyVisitor(FieldToDataType<LeastSupertypeOnError::Dynamic>(), x);
    const bool inserted_type_requires_exact_storage = field_data_type && typeRequiresExactStorageMatch(*field_data_type);
    const auto & variants = assert_cast<const DataTypeVariant &>(*variant_info.variant_type).getVariants();
    /// Check if we can insert field into existing variants and avoid Variant extension.
    for (ColumnVariant::Discriminator i = 0; i != variant_col.getNumVariants(); ++i)
    {
        if (i != shared_variant_discr
            && (!inserted_type_requires_exact_storage || canStoreTypedValueInExistingDynamicVariant(variants[i], field_data_type))
            && variant_col.getVariantByGlobalDiscriminator(i).tryInsert(x))
        {
            variant_col.getLocalDiscriminators().push_back(variant_col.localDiscriminatorByGlobal(i));
            variant_col.getOffsets().push_back(variant_col.getVariantByGlobalDiscriminator(i).size() - 1);
            return;
        }
    }

    /// If we cannot insert field into current variant column, extend it with new variant for this field from its type.
    if (!field_data_type)
        field_data_type = applyVisitor(FieldToDataType<LeastSupertypeOnError::Dynamic>(), x);
    auto field_data_type_name = field_data_type->getName();
    if (addNewVariant(field_data_type, field_data_type_name))
    {
        /// Insert this field into newly added variant.
        auto discr = variant_info.variant_name_to_discriminator[field_data_type_name];
        variant_col.getVariantByGlobalDiscriminator(discr).insert(x);
        variant_col.getLocalDiscriminators().push_back(variant_col.localDiscriminatorByGlobal(discr));
        variant_col.getOffsets().push_back(variant_col.getVariantByGlobalDiscriminator(discr).size() - 1);
    }
    else
    {
        /// We reached maximum number of variants and couldn't add new variant.
        /// In this case we add the value of this new variant into special shared variant.
        auto tmp_column = field_data_type->createColumn();
        tmp_column->insert(x);
        insertValueIntoSharedVariant(*tmp_column, field_data_type, field_data_type_name, 0);
    }
}

bool ColumnDynamic::tryInsert(const Field & x)
{
    /// We can insert any value into Dynamic column.
    insert(x);
    return true;
}

std::optional<ColumnVariant::Discriminator> ColumnDynamic::findVariantDiscriminatorForType(const DataTypePtr & type, bool require_storage_compatible) const
{
    return findVariantDiscriminatorForType(type, type->getName(), require_storage_compatible);
}

std::optional<ColumnVariant::Discriminator> ColumnDynamic::findVariantDiscriminatorForType(
    const DataTypePtr & type, const String & type_name, bool require_storage_compatible) const
{
    if (auto it = variant_info.variant_name_to_discriminator.find(type_name); it != variant_info.variant_name_to_discriminator.end())
        return it->second;

    /// A variant of another name can be compatible only through a nested `JSON` type
    /// (see `areDynamicSubcolumnTypesCompatible`), skip the scan over the variants otherwise.
    if (!typeRequiresExactStorageMatch(*type))
        return std::nullopt;

    const auto & variant_type = assert_cast<const DataTypeVariant &>(*variant_info.variant_type);
    auto shared_variant_discr = variant_type.tryGetVariantDiscriminator(ColumnDynamic::getSharedVariantTypeName());
    const auto & variants = variant_type.getVariants();
    for (ColumnVariant::Discriminator discr = 0; discr != variants.size(); ++discr)
    {
        if (shared_variant_discr && discr == *shared_variant_discr)
            continue;

        const bool can_use_variant = require_storage_compatible
            ? canStoreTypedValueInExistingDynamicVariant(variants[discr], type)
            : canMergeTypeIntoExistingDynamicVariant(variants[discr], type);
        if (can_use_variant)
            return discr;
    }

    return std::nullopt;
}

void ColumnDynamic::insertValueIntoVariantFrom(ColumnVariant::Discriminator discriminator, const IColumn & src, size_t n)
{
    getVariantColumn().insertIntoVariantFrom(discriminator, src, n);
}

void ColumnDynamic::insertTypedValueFrom(const IColumn & src, const DataTypePtr & type, size_t n)
{
    if (!type)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot insert typed value into `ColumnDynamic` without data type");

    const auto type_name = type->getName();
    if (auto discr = findVariantDiscriminatorForType(type, type_name, /*require_storage_compatible=*/ true))
    {
        insertValueIntoVariantFrom(*discr, src, n);
        return;
    }

    if (!addNewVariant(type, type_name))
    {
        insertValueIntoSharedVariant(src, type, type_name, n);
        return;
    }

    getVariantColumn().insertIntoVariantFrom(variant_info.variant_name_to_discriminator.at(type_name), src, n);
}

Field ColumnDynamic::operator[](size_t n) const
{
    Field res;
    get(n, res);
    return res;
}

void ColumnDynamic::get(size_t n, Field & res) const
{
    /// Object, Dynamic and Variant values nest into each other to a depth that comes from the data, not from the declared type.
    checkStackSize();

    const auto & variant_col = getVariantColumn();
    /// Check if value is not in shared variant.
    if (variant_col.globalDiscriminatorAt(n) != getSharedVariantDiscriminator())
    {
        variant_col.get(n, res);
        if (!res.isNull())
            res = convertFieldToType(res, *getTypeAt(n));
        return;
    }

    /// We should deserialize value from shared variant.
    const auto & shared_variant = getSharedVariant();
    auto value_data = shared_variant.getDataAt(variant_col.offsetAt(n));
    ReadBufferFromMemory buf(value_data);
    auto type = decodeDataType(buf);
    auto tmp_column = type->createColumn();
    type->getDefaultSerialization()->deserializeBinary(*tmp_column, buf, getDefaultFormatSettings());
    tmp_column->get(0, res);
    if (!res.isNull())
        res = convertFieldToType(res, *type);
}

void ColumnDynamic::getValueNameImpl(WriteBufferFromOwnString & name_buf, size_t n, const Options & options) const
{
    checkStackSize();

    const auto & variant_col = getVariantColumn();
    const auto discr = variant_col.globalDiscriminatorAt(n);
    if (discr == ColumnVariant::NULL_DISCRIMINATOR)
    {
        if (options.notFull(name_buf))
            name_buf << "NULL";
        return;
    }

    /// Include the type name in the result so values of different types get different names.
    if (options.notFull(name_buf))
        name_buf << getTypeNameAt(n) << '_';

    /// Check if value is not in shared variant.
    if (discr != getSharedVariantDiscriminator())
    {
        variant_col.getVariantByGlobalDiscriminator(discr).getValueNameImpl(name_buf, variant_col.offsetAt(n), options);
        return;
    }

    /// We should deserialize value from shared variant.
    const auto & shared_variant = getSharedVariant();
    auto value_data = shared_variant.getDataAt(variant_col.offsetAt(n));
    ReadBufferFromMemory buf(value_data);
    auto type = decodeDataType(buf);
    const auto col = type->createColumn();
    type->getDefaultSerialization()->deserializeBinary(*col, buf, getDefaultFormatSettings());
    col->getValueNameImpl(name_buf, 0, options);
}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
void ColumnDynamic::insertFrom(const IColumn & src_, size_t n)
#else
void ColumnDynamic::doInsertFrom(const IColumn & src_, size_t n)
#endif
{
    checkStackSize();

    const auto & dynamic_src = assert_cast<const ColumnDynamic &>(src_);

    /// Same variants: copy the Variant column directly. Skip this fast path when the source has values in
    /// its shared variant and we still have room, so those types get promoted to regular variants below
    /// instead of ending up in both storages.
    if (variant_info.variant_name == dynamic_src.variant_info.variant_name
        && (dynamic_src.getSharedVariant().empty() || !canAddNewVariant()))
    {
        variant_column_ptr->insertFrom(*dynamic_src.variant_column, n);
        return;
    }

    auto & variant_col = getVariantColumn();
    const auto & src_variant_col = dynamic_src.getVariantColumn();
    auto src_global_discr = src_variant_col.globalDiscriminatorAt(n);
    auto src_offset = src_variant_col.offsetAt(n);

    /// Check if we insert from shared variant and process it separately.
    if (src_global_discr == dynamic_src.getSharedVariantDiscriminator())
    {
        const auto & src_shared_variant = dynamic_src.getSharedVariant();
        auto value = src_shared_variant.getDataAt(src_offset);
        /// Decode data type of this value.
        ReadBufferFromMemory buf(value);
        auto type = decodeDataType(buf);
        auto type_name = type->getName();
        /// Check if we have a compatible variant and deserialize value into it from shared variant data.
        /// Types like `JSON(...)` must stay partitioned by exact storage type (see
        /// `typeRequiresExactStorageMatch`), so for them only a storage-compatible variant is reused;
        /// otherwise the value goes through the typed value path below and stays in the shared
        /// variant or gets a new exact variant.
        if (auto discr = findVariantDiscriminatorForType(type, type_name, /*require_storage_compatible=*/ typeRequiresExactStorageMatch(*type)))
        {
            if (variant_info.variant_names[*discr] == type_name)
            {
                variant_col.deserializeBinaryIntoVariant(*discr, getVariantSerialization(type, type_name), buf, getDefaultFormatSettings());
            }
            else
            {
                auto tmp_column = type->createColumn();
                getVariantSerialization(type, type_name)->deserializeBinary(*tmp_column, buf, getDefaultFormatSettings());
                insertValueIntoVariantFrom(*discr, *tmp_column, 0);
            }
        }
        /// Otherwise deserialize the value and insert it through the typed value path.
        else
        {
            auto tmp_column = type->createColumn();
            getVariantSerialization(type, type_name)->deserializeBinary(*tmp_column, buf, getDefaultFormatSettings());
            insertTypedValueFrom(*tmp_column, type, 0);
        }

        return;
    }

    /// If variants are different, we need to extend our variant with new variants.
    /// `combineVariants` maps each source variant to an existing storage-compatible variant when there is one.
    if (auto * global_discriminators_mapping = combineVariants(dynamic_src.variant_info))
    {
        variant_col.insertFrom(*dynamic_src.variant_column, n, *global_discriminators_mapping);
        return;
    }

    /// We cannot combine 2 Variant types as total number of variants exceeds the limit.
    /// We need to insert single value, try to add only corresponding variant.

    /// NULL doesn't require Variant extension.
    if (src_global_discr == ColumnVariant::NULL_DISCRIMINATOR)
    {
        insertDefault();
        return;
    }

    auto variant_type = assert_cast<const DataTypeVariant &>(*dynamic_src.variant_info.variant_type).getVariants()[src_global_discr];
    if (auto discr = findVariantDiscriminatorForType(
            variant_type, dynamic_src.variant_info.variant_names[src_global_discr], /*require_storage_compatible=*/ true))
    {
        insertValueIntoVariantFrom(*discr, src_variant_col.getVariantByGlobalDiscriminator(src_global_discr), src_offset);
        return;
    }

    if (addNewVariant(variant_type))
    {
        auto discr = variant_info.variant_name_to_discriminator[dynamic_src.variant_info.variant_names[src_global_discr]];
        variant_col.insertIntoVariantFrom(discr, src_variant_col.getVariantByGlobalDiscriminator(src_global_discr), src_variant_col.offsetAt(n));
        return;
    }

    /// We reached maximum number of variants and couldn't add new variant.
    /// Insert this value into shared variant.
    insertValueIntoSharedVariant(
        src_variant_col.getVariantByGlobalDiscriminator(src_global_discr),
        variant_type,
        dynamic_src.variant_info.variant_names[src_global_discr],
        src_offset);
}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
void ColumnDynamic::insertRangeFrom(const IColumn & src_, size_t start, size_t length)
#else
void ColumnDynamic::doInsertRangeFrom(const IColumn & src_, size_t start, size_t length)
#endif
{
    checkStackSize();

    if (start + length > src_.size())
        throw Exception(ErrorCodes::PARAMETER_OUT_OF_BOUND, "Parameter out of bound in ColumnDynamic::insertRangeFrom method. "
                                                            "[start({}) + length({}) > src.size()({})]", start, length, src_.size());

    const auto & dynamic_src = assert_cast<const ColumnDynamic &>(src_);
    auto & variant_col = getVariantColumn();

    if (!dynamic_structure_is_fixed && getSharedVariant().empty() && max_dynamic_types < global_max_dynamic_types)
        max_dynamic_types = global_max_dynamic_types;

    auto try_insert_shared_variant_value_into_existing_variant = [&](std::string_view value, ColumnVariant::Discriminator & local_discr, size_t & offset)
    {
        ReadBufferFromMemory buf(value);
        auto type = decodeDataType(buf);
        auto type_name = type->getName();

        /// Exact-storage types (e.g. `JSON(...)`) may only reuse a storage-compatible variant,
        /// otherwise the caller keeps the value in the shared variant or adds a new exact variant.
        auto discr = findVariantDiscriminatorForType(type, type_name, /*require_storage_compatible=*/ typeRequiresExactStorageMatch(*type));
        if (!discr)
            return false;

        local_discr = variant_col.localDiscriminatorByGlobal(*discr);
        auto & variant = variant_col.getVariantByLocalDiscriminator(local_discr);
        if (variant_info.variant_names[*discr] == type_name)
        {
            getVariantSerialization(type, type_name)->deserializeBinary(variant, buf, getDefaultFormatSettings());
        }
        else
        {
            auto tmp_column = type->createColumn();
            getVariantSerialization(type, type_name)->deserializeBinary(*tmp_column, buf, getDefaultFormatSettings());
            variant.insertFrom(*tmp_column, 0);
        }

        offset = variant.size() - 1;
        return true;
    };

    /// Same variants: copy the Variant range directly. Skip this fast path when the source has values in
    /// its shared variant and we still have room, so those types get promoted to regular variants in the
    /// combine path below instead of ending up in both storages.
    if (variant_info.variant_names == dynamic_src.variant_info.variant_names
        && (dynamic_src.getSharedVariant().empty() || !canAddNewVariant()))
    {
        variant_col.insertRangeFrom(*dynamic_src.variant_column, start, length);
        return;
    }

    /// If variants are different, we need to extend our variant with new variants.
    const auto & src_variants = assert_cast<const DataTypeVariant &>(*dynamic_src.variant_info.variant_type).getVariants();
    bool has_compatible_new_variant = false;
    for (size_t i = 0; i != src_variants.size(); ++i)
    {
        if (!variant_info.variant_name_to_discriminator.contains(dynamic_src.variant_info.variant_names[i])
            && findVariantDiscriminatorForType(src_variants[i], dynamic_src.variant_info.variant_names[i], /*require_storage_compatible=*/ true))
        {
            has_compatible_new_variant = true;
            break;
        }
    }

    if (has_compatible_new_variant)
    {
        for (size_t i = start; i != start + length; ++i)
            insertFrom(src_, i);
        return;
    }

    if (auto * global_discriminators_mapping = combineVariants(dynamic_src.variant_info))
    {
        if (mappingCollapsesDiscriminators(*global_discriminators_mapping))
        {
            for (size_t i = start; i != start + length; ++i)
                insertFrom(src_, i);
            return;
        }

        size_t prev_size = variant_col.size();
        auto shared_variant_discr = getSharedVariantDiscriminator();
        variant_col.insertRangeFrom(*dynamic_src.variant_column, start, length, *global_discriminators_mapping, shared_variant_discr);

        /// We should process insertion from src shared variant separately, because it can contain
        /// values that should be extracted into our variants. insertRangeFrom above didn't insert
        /// values into our shared variant (we specified shared_variant_discr as special skip discriminator).

        /// Check if src shared variant is empty, nothing to do in this case.
        if (dynamic_src.getSharedVariant().empty())
            return;

        /// Iterate over src discriminators and process insertion from src shared variant.
        const auto & src_variant_column = dynamic_src.getVariantColumn();
        const auto src_shared_variant_discr = dynamic_src.getSharedVariantDiscriminator();
        const auto src_shared_variant_local_discr = src_variant_column.localDiscriminatorByGlobal(src_shared_variant_discr);
        const auto & src_local_discriminators = src_variant_column.getLocalDiscriminators();
        const auto & src_offsets = src_variant_column.getOffsets();
        const auto & src_shared_variant = assert_cast<const ColumnString &>(src_variant_column.getVariantByLocalDiscriminator(src_shared_variant_local_discr));

        auto & local_discriminators = variant_col.getLocalDiscriminators();
        auto & offsets = variant_col.getOffsets();
        const auto shared_variant_local_discr = variant_col.localDiscriminatorByGlobal(shared_variant_discr);
        auto & shared_variant = assert_cast<ColumnString &>(variant_col.getVariantByLocalDiscriminator(shared_variant_local_discr));
        for (size_t i = 0; i != length; ++i)
        {
            if (src_local_discriminators[start + i] == src_shared_variant_local_discr)
            {
                chassert(local_discriminators[prev_size + i] == shared_variant_local_discr);
                auto value = src_shared_variant.getDataAt(src_offsets[start + i]);
                ColumnVariant::Discriminator local_discr = shared_variant_local_discr;
                size_t offset = 0;
                if (try_insert_shared_variant_value_into_existing_variant(value, local_discr, offset))
                {
                    /// Local discriminators were already filled in ColumnVariant::insertRangeFrom and this row should contain
                    /// shared_variant_local_discr. Change it to local discriminator of the found variant and update offsets.
                    local_discriminators[prev_size + i] = local_discr;
                    offsets[prev_size + i] = offset;
                }
                else
                {
                    ReadBufferFromMemory buf(value);
                    auto type = decodeDataType(buf);
                    auto type_name = type->getName();
                    /// Try to add a new variant if there are available slots. addNewVariant only reassigns global
                    /// discriminators, so shared_variant_local_discr and the cached references stay valid.
                    if (addNewVariant(type, type_name))
                    {
                        local_discr = variant_col.localDiscriminatorByGlobal(variant_info.variant_name_to_discriminator[type_name]);
                        auto & variant = variant_col.getVariantByLocalDiscriminator(local_discr);
                        getVariantSerialization(type, type_name)->deserializeBinary(variant, buf, getDefaultFormatSettings());
                        local_discriminators[prev_size + i] = local_discr;
                        offsets[prev_size + i] = variant.size() - 1;
                    }
                    /// Otherwise, insert this value into shared variant.
                    else
                    {
                        shared_variant.insertData(value.data(), value.size());
                        /// Update variant offset.
                        offsets[prev_size + i] = shared_variant.size() - 1;
                    }
                }
            }
        }

        return;
    }

    /// We cannot combine 2 Variant types as total number of variants exceeds the limit.
    /// In this case we will add most frequent variants and insert them as usual,
    /// all other variants will be inserted into shared variant.
    /// Mapping from global discriminators of src_variant to the new variant we will create.
    VectorWithMemoryTracking<ColumnVariant::Discriminator> other_to_new_discriminators;
    other_to_new_discriminators.reserve(dynamic_src.variant_info.variant_names.size());

    /// Check if we cannot add any more new variants. In this case we will insert all new variants into shared variant.
    if (!canAddNewVariant())
    {
        auto shared_variant_discr = getSharedVariantDiscriminator();
        for (const auto & variant_name : dynamic_src.variant_info.variant_names)
        {
            auto it = variant_info.variant_name_to_discriminator.find(variant_name);
            if (it == variant_info.variant_name_to_discriminator.end())
                other_to_new_discriminators.push_back(shared_variant_discr);
            else
                other_to_new_discriminators.push_back(it->second);
        }
    }
    /// We still can add some new variants, but not all of them. Let's choose the most frequent variants.
    else
    {
        /// Create list of pairs <size, discriminator> and sort it.
        VectorWithMemoryTracking<std::pair<size_t, ColumnVariant::Discriminator>> new_variants_with_sizes;
        new_variants_with_sizes.reserve(dynamic_src.variant_info.variant_names.size());
        const auto & src_variant_column = dynamic_src.getVariantColumn();
        for (const auto & [name, discr] : dynamic_src.variant_info.variant_name_to_discriminator)
        {
            if (!variant_info.variant_name_to_discriminator.contains(name))
                new_variants_with_sizes.emplace_back(src_variant_column.getVariantByGlobalDiscriminator(discr).size(), discr);
        }

        std::sort(new_variants_with_sizes.begin(), new_variants_with_sizes.end(), std::greater());
        DataTypes new_variants = assert_cast<const DataTypeVariant &>(*variant_info.variant_type).getVariants();
        /// Add new variants from sorted list until we reach max_dynamic_types.
        for (const auto & [_, discr] : new_variants_with_sizes)
        {
            if (!canAddNewVariant(new_variants.size()))
                break;
            new_variants.push_back(src_variants[discr]);
        }

        auto new_variant_type = make_intrusive<DataTypeVariant>(new_variants);
        updateVariantInfoAndExpandVariantColumn(new_variant_type);
        auto shared_variant_discr = getSharedVariantDiscriminator();
        for (const auto & variant_name : dynamic_src.variant_info.variant_names)
        {
            auto it = variant_info.variant_name_to_discriminator.find(variant_name);
            if (it == variant_info.variant_name_to_discriminator.end())
                other_to_new_discriminators.push_back(shared_variant_discr);
            else
                other_to_new_discriminators.push_back(it->second);
        }
    }

    /// Iterate over the range and perform insertion.
    const auto & src_variant_column = dynamic_src.getVariantColumn();
    const auto & src_variant_columns = src_variant_column.getVariants();
    const auto src_shared_variant_discr = dynamic_src.getSharedVariantDiscriminator();
    const auto src_shared_variant_local_discr = src_variant_column.localDiscriminatorByGlobal(src_shared_variant_discr);
    const auto & src_shared_variant = assert_cast<const ColumnString &>(*src_variant_columns[src_shared_variant_local_discr]);
    auto & local_discriminators = variant_col.getLocalDiscriminators();
    local_discriminators.reserve(local_discriminators.size() + length);
    auto & offsets = variant_col.getOffsets();
    offsets.reserve(offsets.size() + length);
    /// The spans of the source are taken after the reservation, so they stay valid if the source is this column.
    auto src_local_discriminators = src_variant_column.getLocalDiscriminators();
    auto src_offsets = src_variant_column.getOffsets();
    auto & variant_columns = variant_col.getVariants();
    const auto shared_variant_discr = getSharedVariantDiscriminator();
    const auto shared_variant_local_discr = variant_col.localDiscriminatorByGlobal(shared_variant_discr);
    auto & shared_variant = assert_cast<ColumnString &>(*variant_columns[shared_variant_local_discr]);
    size_t end = start + length;
    for (size_t i = start; i != end; ++i)
    {
        auto src_local_discr = src_local_discriminators[i];
        auto src_offset = src_offsets[i];
        if (src_local_discr == ColumnVariant::NULL_DISCRIMINATOR)
        {
            local_discriminators.push_back(ColumnVariant::NULL_DISCRIMINATOR);
            offsets.emplace_back();
        }
        else
        {
            /// Process insertion from src shared variant separately.
            if (src_local_discr == src_shared_variant_local_discr)
            {
                auto value = src_shared_variant.getDataAt(src_offset);
                ColumnVariant::Discriminator local_discr = shared_variant_local_discr;
                size_t offset = 0;
                if (try_insert_shared_variant_value_into_existing_variant(value, local_discr, offset))
                {
                    local_discriminators.push_back(local_discr);
                    offsets.push_back(offset);
                }
                /// Otherwise, insert this value into shared variant.
                else
                {
                    shared_variant.insertData(value.data(), value.size());
                    local_discriminators.push_back(shared_variant_local_discr);
                    offsets.push_back(shared_variant.size() - 1);
                }
            }
            /// Insertion from usual variant.
            else
            {
                auto src_global_discr = src_variant_column.globalDiscriminatorByLocal(src_local_discr);
                auto global_discr = other_to_new_discriminators[src_global_discr];
                /// Check if we need to insert this value into shared variant.
                if (global_discr == shared_variant_discr)
                {
                    serializeValueIntoSharedVariant(
                        shared_variant,
                        *src_variant_columns[src_local_discr],
                        src_variants[src_global_discr],
                        getVariantSerialization(src_variants[src_global_discr], dynamic_src.variant_info.variant_names[src_global_discr]),
                        src_offset);
                    local_discriminators.push_back(shared_variant_local_discr);
                    offsets.push_back(shared_variant.size() - 1);
                }
                else
                {
                    auto local_discr = variant_col.localDiscriminatorByGlobal(global_discr);
                    variant_columns[local_discr]->insertFrom(*src_variant_columns[src_local_discr], src_offset);
                    local_discriminators.push_back(local_discr);
                    offsets.push_back(variant_columns[local_discr]->size() - 1);
                }
            }
        }
    }
}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
void ColumnDynamic::insertManyFrom(const IColumn & src_, size_t position, size_t length)
#else
void ColumnDynamic::doInsertManyFrom(const IColumn & src_, size_t position, size_t length)
#endif
{
    checkStackSize();

    const auto & dynamic_src = assert_cast<const ColumnDynamic &>(src_);
    auto & variant_col = getVariantColumn();

    /// Same variants: copy the Variant value directly. Skip this fast path when the source has values in
    /// its shared variant and we still have room, so a type living in the source shared variant gets
    /// promoted to a regular variant below instead of ending up in both storages.
    if (variant_info.variant_names == dynamic_src.variant_info.variant_names
        && (dynamic_src.getSharedVariant().empty() || !canAddNewVariant()))
    {
        variant_col.insertManyFrom(*dynamic_src.variant_column, position, length);
        return;
    }

    const auto & src_variant_col = assert_cast<const ColumnVariant &>(*dynamic_src.variant_column);
    auto src_global_discr = src_variant_col.globalDiscriminatorAt(position);
    auto src_offset = src_variant_col.offsetAt(position);

    /// Check if we insert from shared variant and process it separately.
    if (src_global_discr == dynamic_src.getSharedVariantDiscriminator())
    {
        const auto & src_shared_variant = dynamic_src.getSharedVariant();
        auto value = src_shared_variant.getDataAt(src_offset);
        /// Decode data type of this value.
        ReadBufferFromMemory buf(value);
        auto type = decodeDataType(buf);
        auto type_name = type->getName();
        /// Check if we have a compatible variant and deserialize value into it from shared variant data.
        /// Exact-storage types (e.g. `JSON(...)`) may only reuse a storage-compatible variant, see
        /// `typeRequiresExactStorageMatch`.
        if (auto discr = findVariantDiscriminatorForType(type, type_name, /*require_storage_compatible=*/ typeRequiresExactStorageMatch(*type)))
        {
            /// Deserialize value into temporary column and use it in insertManyIntoVariantFrom.
            auto tmp_column = type->createColumn();
            tmp_column->reserve(1);
            getVariantSerialization(type, type_name)->deserializeBinary(*tmp_column, buf, getDefaultFormatSettings());
            variant_col.insertManyIntoVariantFrom(*discr, *tmp_column, 0, length);
        }
        /// Try to add a new variant if there are available slots.
        else if (addNewVariant(type, type_name))
        {
            auto tmp_column = type->createColumn();
            tmp_column->reserve(1);
            getVariantSerialization(type, type_name)->deserializeBinary(*tmp_column, buf, getDefaultFormatSettings());
            variant_col.insertManyIntoVariantFrom(variant_info.variant_name_to_discriminator[type_name], *tmp_column, 0, length);
        }
        /// Otherwise just insert it into our shared variant.
        else
        {
            variant_col.insertManyIntoVariantFrom(getSharedVariantDiscriminator(), src_shared_variant, src_offset, length);
        }

        return;
    }

    /// If variants are different, we need to extend our variant with new variants.
    /// `combineVariants` maps each source variant to an existing storage-compatible variant when there is one.
    if (auto * global_discriminators_mapping = combineVariants(dynamic_src.variant_info))
    {
        variant_col.insertManyFrom(*dynamic_src.variant_column, position, length, *global_discriminators_mapping);
        return;
    }

    /// We cannot combine 2 Variant types as total number of variants exceeds the limit.
    /// We need to insert single value, try to add only corresponding variant.
    if (src_global_discr == ColumnVariant::NULL_DISCRIMINATOR)
    {
        insertManyDefaults(length);
        return;
    }

    auto variant_type = assert_cast<const DataTypeVariant &>(*dynamic_src.variant_info.variant_type).getVariants()[src_global_discr];
    if (auto discr = findVariantDiscriminatorForType(
            variant_type, dynamic_src.variant_info.variant_names[src_global_discr], /*require_storage_compatible=*/ true))
    {
        variant_col.insertManyIntoVariantFrom(*discr, src_variant_col.getVariantByGlobalDiscriminator(src_global_discr), src_offset, length);
        return;
    }

    if (addNewVariant(variant_type))
    {
        auto discr = variant_info.variant_name_to_discriminator[dynamic_src.variant_info.variant_names[src_global_discr]];
        variant_col.insertManyIntoVariantFrom(discr, src_variant_col.getVariantByGlobalDiscriminator(src_global_discr), src_variant_col.offsetAt(position), length);
        return;
    }

    /// We reached maximum number of variants and couldn't add new variant.
    /// Insert this value into shared variant.
    /// Create temporary string column, serialize value into it and use it in insertManyIntoVariantFrom.
    auto tmp_shared_variant = ColumnString::create();
    serializeValueIntoSharedVariant(
        *tmp_shared_variant,
        src_variant_col.getVariantByGlobalDiscriminator(src_global_discr),
        variant_type,
        getVariantSerialization(variant_type, dynamic_src.variant_info.variant_names[src_global_discr]),
        src_offset);

    variant_col.insertManyIntoVariantFrom(getSharedVariantDiscriminator(), *tmp_shared_variant, 0, length);
}

void ColumnDynamic::insertValueIntoSharedVariant(const IColumn & src, const DataTypePtr & type, const String & type_name, size_t n)
{
    auto & variant_col = getVariantColumn();
    auto & shared_variant = getSharedVariant();
    serializeValueIntoSharedVariant(shared_variant, src, type, getVariantSerialization(type, type_name), n);
    variant_col.getLocalDiscriminators().push_back(variant_col.localDiscriminatorByGlobal(getSharedVariantDiscriminator()));
    variant_col.getOffsets().push_back(shared_variant.size() - 1);
}

void ColumnDynamic::serializeValueIntoSharedVariant(
    ColumnString & shared_variant,
    const IColumn & src,
    const DataTypePtr & type,
    const SerializationPtr & serialization,
    size_t n)
{
    auto & chars = shared_variant.getChars();
    {
        WriteBufferFromVector<ColumnString::Chars> value_buf(chars, AppendModeTag());
        encodeDataType(type, value_buf);
        serialization->serializeBinary(src, n, value_buf, getDefaultFormatSettings());
    }
    shared_variant.getOffsets().push_back(chars.size());
}

std::string_view ColumnDynamic::serializeValueIntoArena(size_t n, Arena & arena, const char *& begin, const IColumn::SerializationSettings *) const
{
    /// We cannot use Variant serialization here as it serializes discriminator + value,
    /// but Dynamic doesn't have fixed mapping discriminator <-> variant type
    /// as different Dynamic column can have different Variants.
    /// Instead, we serialize null bit + variant type and value in binary format (size + data).
    const auto & variant_col = assert_cast<const ColumnVariant &>(*variant_column);
    auto discr = variant_col.globalDiscriminatorAt(n);
    UInt8 null_bit = discr == ColumnVariant::NULL_DISCRIMINATOR;
    if (null_bit)
    {
        char * pos = arena.allocContinue(sizeof(UInt8), begin);
        memcpy(pos, &null_bit, sizeof(UInt8));
        return {pos, sizeof(UInt8)};
    }

    PODArrayWithStackMemory<char, 256> serialized_variant_value;
    std::string_view type_and_value;
    /// If we have value from shared variant, it's already stored in the desired format.
    if (discr == getSharedVariantDiscriminator())
    {
        type_and_value = getSharedVariant().getDataAt(variant_col.offsetAt(n));
    }
    /// For regular variants serialize its type and value in binary format.
    else
    {
        WriteBufferFromVector<PODArrayWithStackMemory<char, 256>> buf(serialized_variant_value);
        const auto & variant_type = assert_cast<const DataTypeVariant &>(*variant_info.variant_type).getVariant(discr);
        encodeDataType(variant_type, buf);
        variant_info.variant_serializations[discr]->serializeBinary(variant_col.getVariantByGlobalDiscriminator(discr), variant_col.offsetAt(n), buf, getDefaultFormatSettings());
        buf.finalize();
        type_and_value = {serialized_variant_value.data(), serialized_variant_value.size()};
    }

    char * pos = arena.allocContinue(sizeof(UInt8) + sizeof(size_t) + type_and_value.size(), begin);
    memcpy(pos, &null_bit, sizeof(UInt8));
    unalignedStoreLittleEndian<size_t>(pos + sizeof(UInt8), type_and_value.size());
    memcpy(pos + sizeof(UInt8) + sizeof(size_t), type_and_value.data(), type_and_value.size());
    return {pos, sizeof(UInt8) + sizeof(size_t) + type_and_value.size()};
}

void ColumnDynamic::deserializeAndInsertFromArena(ReadBuffer & in, const IColumn::SerializationSettings *)
{
    auto & variant_col = getVariantColumn();
    UInt8 null_bit = 0;
    readBinaryLittleEndian<UInt8>(null_bit, in);
    if (null_bit)
    {
        insertDefault();
        return;
    }

    /// Read variant type and value in binary format.
    size_t type_and_value_size = 0;
    readBinaryLittleEndian<size_t>(type_and_value_size, in);
    if (in.available() < type_and_value_size)
        throw Exception(ErrorCodes::ATTEMPT_TO_READ_AFTER_EOF, "Attempt to read after eof when deserializing ColumnDynamic");

    std::string_view type_and_value(in.position(), type_and_value_size);
    in.ignore(type_and_value_size);

    ReadBufferFromMemory buf(type_and_value);
    /// Decoding of values stored in the column is not limited by input_format_binary_max_type_complexity:
    /// it can happen during background operations where we don't want to throw.
    auto variant_type = decodeDataType(buf);
    auto variant_name = variant_type->getName();
    /// If we already have such variant, just deserialize it into corresponding variant column.
    auto it = variant_info.variant_name_to_discriminator.find(variant_name);
    if (it != variant_info.variant_name_to_discriminator.end())
    {
        variant_col.deserializeBinaryIntoVariant(it->second, getVariantSerialization(variant_type, variant_name), buf, getDefaultFormatSettings());
    }
    /// If we don't have such variant, try to add it.
    else if (likely(addNewVariant(variant_type)))
    {
        auto discr = variant_info.variant_name_to_discriminator[variant_name];
        variant_col.deserializeBinaryIntoVariant(discr, getVariantSerialization(variant_type, variant_name), buf, getDefaultFormatSettings());
    }
    /// Otherwise insert this value into shared variant.
    else
    {
        /// The payload is stored as is; the value is decoded only to check that it takes the whole declared size.
        auto tmp_column = variant_type->createColumn();
        getVariantSerialization(variant_type, variant_name)->deserializeBinary(*tmp_column, buf, getDefaultFormatSettings());
        auto & shared_variant = getSharedVariant();
        shared_variant.insertData(type_and_value.data(), type_and_value.size());
        variant_col.getLocalDiscriminators().push_back(variant_col.localDiscriminatorByGlobal(getSharedVariantDiscriminator()));
        variant_col.getOffsets().push_back(shared_variant.size() - 1);
    }

    if (!buf.eof())
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Extra bytes ({}) found after deserializing a value of type {} of Dynamic column",
            buf.available(),
            variant_name);
}

void ColumnDynamic::updateHashWithValue(size_t n, SipHash & hash) const
{
    checkStackSize();

    const auto & variant_col = getVariantColumn();
    auto discr = variant_col.globalDiscriminatorAt(n);
    if (discr == ColumnVariant::NULL_DISCRIMINATOR)
    {
        hash.update(discr);
        return;
    }

    /// If it's not null we update hash with the type name and the actual value.

    /// If value in this row is in shared variant, deserialize type and value and
    /// update hash with it.
    if (discr == getSharedVariantDiscriminator())
    {
        auto value = getSharedVariant().getDataAt(variant_col.offsetAt(n));
        ReadBufferFromMemory buf(value);
        auto type = decodeDataType(buf);
        updateHashWithTypeName(hash, type->getName());
        auto tmp_column = type->createColumn();
        type->getDefaultSerialization()->deserializeBinary(*tmp_column, buf, getDefaultFormatSettings());
        tmp_column->updateHashWithValue(0, hash);
        return;
    }

    updateHashWithTypeName(hash, variant_info.variant_names[discr]);
    variant_col.getVariantByGlobalDiscriminator(discr).updateHashWithValue(variant_col.offsetAt(n), hash);
}

void ColumnDynamic::updateHashWithTypeName(SipHash & hash, std::string_view type_name)
{
    hash.update(UInt8(0));
    hash.update(type_name.size());
    hash.update(type_name);
}

void ColumnDynamic::updateHashWithValueRange(size_t begin, size_t end, SipHash & hash) const
{
    checkStackSize();

    /// A discriminator depends on which types the column holds, so the hash must identify a type by its name.
    /// To hash each name once instead of once per row, a row hashes the index of its type in `types_in_range`
    /// (types in order of first appearance in the range), and then each type hashes its name and its values.
    const auto & variant_col = getVariantColumn();
    const auto & local_discriminators = variant_col.getLocalDiscriminators();
    const auto & offsets = variant_col.getOffsets();

    struct TypeInRange
    {
        ColumnVariant::Discriminator local_discr;
        /// The values of a type in a row range are contiguous in its variant column.
        size_t first_offset;
        size_t count = 0;
    };
    VectorWithMemoryTracking<TypeInRange> types_in_range;
    VectorWithMemoryTracking<ColumnVariant::Discriminator> type_index_by_local_discr(
        variant_col.getNumVariants(), ColumnVariant::NULL_DISCRIMINATOR);

    for (size_t i = begin; i < end; ++i)
    {
        const auto local_discr = local_discriminators[i];
        if (local_discr == ColumnVariant::NULL_DISCRIMINATOR)
        {
            hash.update(local_discr);
            continue;
        }

        auto & type_index = type_index_by_local_discr[local_discr];
        if (type_index == ColumnVariant::NULL_DISCRIMINATOR)
        {
            type_index = static_cast<ColumnVariant::Discriminator>(types_in_range.size());
            types_in_range.push_back({.local_discr = local_discr, .first_offset = offsets[i]});
        }

        hash.update(type_index);
        ++types_in_range[type_index].count;
    }

    for (const auto & type : types_in_range)
    {
        updateHashWithTypeName(hash, variant_info.variant_names[variant_col.globalDiscriminatorByLocal(type.local_discr)]);
        variant_col.getVariantByLocalDiscriminator(type.local_discr).updateHashWithValueRange(
            type.first_offset, type.first_offset + type.count, hash);
    }
}

namespace
{

/// A `Dynamic` binary value starts with its binary encoded type, and one batch holds few distinct
/// types, so values are grouped by that prefix. Decoding is deterministic in those bytes and the
/// encoding is prefix-free, so an equal prefix means the same type and the same prefix length.
struct SharedValueTypeGroup
{
    std::string_view prefix;
    DataTypePtr type;
    /// Null for `Nothing`, which is a serialized NULL and carries no value bytes.
    SerializationPtr serialization;
    size_t count = 0;
    /// Start of this group's slice of the value order built when the batch is not single-typed.
    size_t offset = 0;
};

/// Index of the group `value` belongs to, or `groups.size()` if it starts a new one. Runs of one
/// type are the common case, so `hint` (the previous match) is tried before the scan.
size_t findSharedValueTypeGroup(const VectorWithMemoryTracking<SharedValueTypeGroup> & groups, std::string_view value, size_t hint)
{
    if (hint < groups.size() && value.starts_with(groups[hint].prefix))
        return hint;

    for (size_t i = 0; i < groups.size(); ++i)
    {
        if (value.starts_with(groups[i].prefix))
            return i;
    }

    return groups.size();
}

/// `buf` is hoisted out of the caller's loop and re-pointed at each value: constructing one read
/// buffer per value is a measurable share of the cost once the temporary column is out of the way.
void deserializeSharedValueBody(
    IColumn & column, const ISerialization & serialization, ReadBufferFromMemory & buf, std::string_view value, size_t prefix_size)
{
    /// `ReadBuffer::set` is the external-buffer variant and leaves the working buffer empty; this needs
    /// the plain re-point, so the base overload is named explicitly.
    buf.BufferBase::set(const_cast<char *>(value.data()) + prefix_size, value.size() - prefix_size, 0);
    serialization.deserializeBinary(column, buf, getDefaultFormatSettings());
}

template <typename GetValue>
void hashSharedValuesImpl(GetValue && get_value, size_t count, UInt32 * hash_out)
{
    if (count == 0)
        return;

    VectorWithMemoryTracking<SharedValueTypeGroup> groups;
    size_t hint = 0;
    for (size_t i = 0; i < count; ++i)
    {
        const std::string_view value = get_value(i);
        const size_t group_index = findSharedValueTypeGroup(groups, value, hint);
        if (group_index == groups.size())
        {
            ReadBufferFromMemory buf(value);
            auto type = decodeDataType(buf);
            auto serialization = isNothing(type) ? nullptr : type->getDefaultSerialization();
            groups.push_back(SharedValueTypeGroup{value.substr(0, buf.count()), std::move(type), std::move(serialization), 0, 0});
        }

        hint = group_index;
        ++groups[group_index].count;
    }

    if (groups.size() == 1)
    {
        /// The whole batch is one type, so it deserializes in place and hashes straight into
        /// `hash_out`: no per-value group index, no reordering, no scratch hash buffer.
        const auto & group = groups.front();
        if (!group.serialization)
        {
            /// A serialized NULL has no value bytes, so it hashes as the bare seed.
            std::fill(hash_out, hash_out + count, WEAK_HASH32_INITIAL_VALUE);
            return;
        }

        /// Hash the decoded values, not their serialized blobs, so they match the same values stored typed.
        auto column = group.type->createColumn();
        column->reserve(count);
        ReadBufferFromMemory value_buf("", 0);
        for (size_t i = 0; i < count; ++i)
            deserializeSharedValueBody(*column, *group.serialization, value_buf, get_value(i), group.prefix.size());

        column->computeHashInto(0, count, hash_out, /*initial=*/true);
        return;
    }

    /// Counting sort of the value indices by group, so each group's values are visited contiguously.
    size_t offset = 0;
    for (auto & group : groups)
    {
        group.offset = offset;
        offset += group.count;
    }

    PODArray<UInt64> cursor(groups.size());
    for (size_t g = 0; g < groups.size(); ++g)
        cursor[g] = groups[g].offset;

    PODArray<UInt64> order(count);
    hint = 0;
    for (size_t i = 0; i < count; ++i)
    {
        hint = findSharedValueTypeGroup(groups, get_value(i), hint);
        order[cursor[hint]] = i;
        ++cursor[hint];
    }

    PaddedPODArray<UInt32> group_hash;
    for (const auto & group : groups)
    {
        const UInt64 * group_order = order.data() + group.offset;

        if (!group.serialization)
        {
            for (size_t k = 0; k < group.count; ++k)
                hash_out[group_order[k]] = WEAK_HASH32_INITIAL_VALUE;
            continue;
        }

        auto column = group.type->createColumn();
        column->reserve(group.count);
        ReadBufferFromMemory value_buf("", 0);
        for (size_t k = 0; k < group.count; ++k)
            deserializeSharedValueBody(*column, *group.serialization, value_buf, get_value(group_order[k]), group.prefix.size());

        group_hash.resize(group.count);
        column->computeHashInto(0, group.count, group_hash.data(), /*initial=*/true);
        for (size_t k = 0; k < group.count; ++k)
            hash_out[group_order[k]] = group_hash[k];
    }
}

}

void ColumnDynamic::hashSharedValues(const ColumnString & values, size_t first, size_t count, UInt32 * hash_out)
{
    hashSharedValuesImpl([&](size_t i) { return values.getDataAt(first + i); }, count, hash_out);
}

void ColumnDynamic::hashSharedValues(const ColumnString & values, const UInt64 * value_indices, size_t count, UInt32 * hash_out)
{
    hashSharedValuesImpl([&](size_t i) { return values.getDataAt(value_indices[i]); }, count, hash_out);
}

void ColumnDynamic::computeHashInto(size_t row_begin, size_t row_end, UInt32 * hash_out, bool initial) const
{
    checkStackSize();

    /// A value must hash the same whether it sits in a typed variant or the shared variant. Typed rows
    /// are already correct via `ColumnVariant`; only shared rows need decoding to the typed leaf hash.
    const auto & variant_col = getVariantColumn();
    const auto & shared_variant = getSharedVariant();
    if (shared_variant.empty())
    {
        variant_col.computeHashInto(row_begin, row_end, hash_out, initial);
        return;
    }

    const size_t n = row_end - row_begin;
    PaddedPODArray<UInt32> value_hash(n);
    variant_col.computeHashInto(row_begin, row_end, value_hash.data(), /*initial=*/true);

    /// Gather the rows served from the shared variant and rehash them from the typed leaf value.
    const auto shared_discr = getSharedVariantDiscriminator();
    PODArray<UInt64> shared_value_indices;
    PODArray<UInt64> shared_rows;
    for (size_t i = 0; i < n; ++i)
    {
        const size_t row = row_begin + i;
        if (variant_col.globalDiscriminatorAt(row) == shared_discr)
        {
            shared_value_indices.push_back(variant_col.offsetAt(row));
            shared_rows.push_back(i);
        }
    }

    if (!shared_rows.empty())
    {
        PODArray<UInt32> shared_hash(shared_rows.size());
        hashSharedValues(shared_variant, shared_value_indices.data(), shared_rows.size(), shared_hash.data());
        for (size_t k = 0; k < shared_rows.size(); ++k)
            value_hash[shared_rows[k]] = shared_hash[k];
    }

    if (initial)
    {
        memcpy(hash_out, value_hash.data(), n * sizeof(UInt32));
    }
    else
    {
        for (size_t i = 0; i < n; ++i)
            hash_out[i] = combineWeakHash32(value_hash[i], hash_out[i]);
    }
}

int ColumnDynamic::compareSerializedValues(std::string_view lhs, std::string_view rhs, int nan_direction_hint)
{
    /// Both values are serialized as [binary encoded type][value], with NULL encoded as the
    /// Nothing type and no value (see SerializationDynamic::serializeBinary). Compare them
    /// directly without materializing any wrapper column.

    /// First check if both type and value are equal.
    if (lhs == rhs)
        return 0;

    ReadBufferFromMemory buf_left(lhs);
    auto left_data_type = decodeDataType(buf_left);
    ReadBufferFromMemory buf_right(rhs);
    auto right_data_type = decodeDataType(buf_right);

    /// A Nothing type means the value is NULL (no value bytes follow). Order NULLs using
    /// nan_direction_hint, exactly like the NULL_DISCRIMINATOR handling in doCompareAt.
    bool left_is_null = isNothing(left_data_type);
    bool right_is_null = isNothing(right_data_type);
    if (left_is_null && right_is_null)
        return 0;
    if (left_is_null)
        return nan_direction_hint;
    if (right_is_null)
        return -nan_direction_hint;

    /// If rows have different types, we compare type names.
    auto left_data_type_name = left_data_type->getName();
    auto right_data_type_name = right_data_type->getName();
    if (left_data_type_name != right_data_type_name)
        return left_data_type_name < right_data_type_name ? -1 : 1;

    /// If rows have the same type, we compare actual values by deserializing both into a single
    /// temporary column of the concrete type.
    auto tmp_column = left_data_type->createColumn();
    const auto & serialization = left_data_type->getDefaultSerialization();
    serialization->deserializeBinary(*tmp_column, buf_left, getDefaultFormatSettings());
    serialization->deserializeBinary(*tmp_column, buf_right, getDefaultFormatSettings());
    return tmp_column->compareAt(0, 1, *tmp_column, nan_direction_hint);
}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
int ColumnDynamic::compareAt(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint) const
#else
int ColumnDynamic::doCompareAt(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint) const
#endif
{
    checkStackSize();

    const auto & left_variant = getVariantColumn();
    const auto & right_dynamic = assert_cast<const ColumnDynamic &>(rhs);
    const auto & right_variant = right_dynamic.getVariantColumn();

    auto left_discr = left_variant.globalDiscriminatorAt(n);
    auto left_shared_variant_discr = getSharedVariantDiscriminator();
    auto right_discr = right_variant.globalDiscriminatorAt(m);
    auto right_shared_variant_discr = right_dynamic.getSharedVariantDiscriminator();

    /// Check if we have NULLs and return result based on nan_direction_hint.
    if (left_discr == ColumnVariant::NULL_DISCRIMINATOR && right_discr == ColumnVariant::NULL_DISCRIMINATOR)
        return 0;
    if (left_discr == ColumnVariant::NULL_DISCRIMINATOR)
        return nan_direction_hint;
    if (right_discr == ColumnVariant::NULL_DISCRIMINATOR)
        return -nan_direction_hint;

    /// Check if both values are in shared variant.
    if (left_discr == left_shared_variant_discr && right_discr == right_shared_variant_discr)
    {
        /// Both values are serialized in shared-variant binary form; compare them directly.
        auto left_value = getSharedVariant().getDataAt(left_variant.offsetAt(n));
        auto right_value = right_dynamic.getSharedVariant().getDataAt(right_variant.offsetAt(m));
        return compareSerializedValues(left_value, right_value, nan_direction_hint);
    }
    /// Check if only left value is in shared data.
    if (left_discr == left_shared_variant_discr)
    {
        /// Extract left type name from the value.
        auto left_value = getSharedVariant().getDataAt(left_variant.offsetAt(n));
        ReadBufferFromMemory buf_left(left_value);
        auto left_data_type = decodeDataType(buf_left);
        auto left_data_type_name = left_data_type->getName();

        /// If rows have different types, we compare type names.
        if (left_data_type_name != right_dynamic.variant_info.variant_names[right_discr])
            return left_data_type_name < right_dynamic.variant_info.variant_names[right_discr] ? -1 : 1;

        /// If rows have the same type, we compare actual values.
        /// We have left value serialized in binary format, we need to
        /// create temporary column, insert the value into it and compare.
        auto tmp_column = left_data_type->createColumn();
        left_data_type->getDefaultSerialization()->deserializeBinary(*tmp_column, buf_left, getDefaultFormatSettings());
        return tmp_column->compareAt(
            0, right_variant.offsetAt(m), right_variant.getVariantByGlobalDiscriminator(right_discr), nan_direction_hint);
    }
    /// Check if only right value is in shared data.
    if (right_discr == right_shared_variant_discr)
    {
        /// Extract right type name from the value.
        auto right_value = right_dynamic.getSharedVariant().getDataAt(right_variant.offsetAt(m));
        ReadBufferFromMemory buf_right(right_value);
        auto right_data_type = decodeDataType(buf_right);
        auto right_data_type_name = right_data_type->getName();

        /// If rows have different types, we compare type names.
        if (variant_info.variant_names[left_discr] != right_data_type_name)
            return variant_info.variant_names[left_discr] < right_data_type_name ? -1 : 1;

        /// If rows have the same type, we compare actual values.
        /// We have right value serialized in binary format, we need to
        /// create temporary column, insert the value into it and compare.
        auto tmp_column = right_data_type->createColumn();
        right_data_type->getDefaultSerialization()->deserializeBinary(*tmp_column, buf_right, getDefaultFormatSettings());
        return left_variant.getVariantByGlobalDiscriminator(left_discr)
            .compareAt(left_variant.offsetAt(n), 0, *tmp_column, nan_direction_hint);
    }
    /// Otherwise both values are regular variants.

    /// If rows have different types, we compare type names.
    if (variant_info.variant_names[left_discr] != right_dynamic.variant_info.variant_names[right_discr])
        return variant_info.variant_names[left_discr] < right_dynamic.variant_info.variant_names[right_discr] ? -1 : 1;

    /// If rows have the same types, compare actual values from corresponding variants.
    return left_variant.getVariantByGlobalDiscriminator(left_discr)
        .compareAt(
            left_variant.offsetAt(n),
            right_variant.offsetAt(m),
            right_variant.getVariantByGlobalDiscriminator(right_discr),
            nan_direction_hint);
}

struct ColumnDynamic::ComparatorBase
{
    const ColumnDynamic & parent;
    int nan_direction_hint;

    ComparatorBase(const ColumnDynamic & parent_, int nan_direction_hint_)
        : parent(parent_), nan_direction_hint(nan_direction_hint_)
    {
    }

    [[nodiscard]] ALWAYS_INLINE int compare(size_t lhs, size_t rhs) const
    {
        return parent.compareAt(lhs, rhs, parent, nan_direction_hint);
    }
};

void ColumnDynamic::getPermutation(IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability, size_t limit, int nan_direction_hint, IColumn::Permutation & res) const
{
    if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Unstable)
        getPermutationImpl(limit, res, ComparatorAscendingUnstable(*this, nan_direction_hint), DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Stable)
        getPermutationImpl(limit, res, ComparatorAscendingStable(*this, nan_direction_hint), DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Descending && stability == IColumn::PermutationSortStability::Unstable)
        getPermutationImpl(limit, res, ComparatorDescendingUnstable(*this, nan_direction_hint), DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Descending && stability == IColumn::PermutationSortStability::Stable)
        getPermutationImpl(limit, res, ComparatorDescendingStable(*this, nan_direction_hint), DefaultSort(), DefaultPartialSort());
}

void ColumnDynamic::updatePermutation(IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability, size_t limit, int nan_direction_hint, IColumn::Permutation & res, DB::EqualRanges & equal_ranges) const
{
    auto comparator_equal = ComparatorEqual(*this, nan_direction_hint);

    if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Unstable)
        updatePermutationImpl(limit, res, equal_ranges, ComparatorAscendingUnstable(*this, nan_direction_hint), comparator_equal, DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Stable)
        updatePermutationImpl(limit, res, equal_ranges, ComparatorAscendingStable(*this, nan_direction_hint), comparator_equal, DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Descending && stability == IColumn::PermutationSortStability::Unstable)
        updatePermutationImpl(limit, res, equal_ranges, ComparatorDescendingUnstable(*this, nan_direction_hint), comparator_equal, DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Descending && stability == IColumn::PermutationSortStability::Stable)
        updatePermutationImpl(limit, res, equal_ranges, ComparatorDescendingStable(*this, nan_direction_hint), comparator_equal, DefaultSort(), DefaultPartialSort());
}

ColumnPtr ColumnDynamic::compress(bool force_compression) const
{
    checkStackSize();
    ColumnPtr variant_compressed = variant_column_ptr->compress(force_compression);
    size_t byte_size = variant_compressed->byteSize();
    return ColumnCompressed::create(size(), byte_size,
        [
            my_variant_compressed = std::move(variant_compressed),
            my_variant_info = variant_info,
            my_max_dynamic_types = max_dynamic_types,
            my_global_max_dynamic_types = global_max_dynamic_types,
            my_dynamic_structure_is_fixed = dynamic_structure_is_fixed,
            my_statistics = statistics]() mutable
        {
            /// `decompress` returns a fresh `ColumnVariant`, so the top level is reused without a copy.
            /// A variant branch whose compression was a no-op is still shared with the owner captured
            /// in the `ColumnVariant` decompression callback (it runs once per read, so it cannot give
            /// it up), and `IColumn::mutate` in `create` deep copies that branch. This is accepted on
            /// purpose, for the same reason as in `ColumnObject::compress`: `ColumnDynamic` keeps raw
            /// mutable access to its variants, so it cannot borrow a shared child, and aliasing it via
            /// `assumeMutable` is exactly what the ownership checks in `IColumn::mutate` exist to catch.
            return ColumnDynamic::create(
                my_variant_compressed->decompress(),
                my_variant_info,
                my_max_dynamic_types,
                my_global_max_dynamic_types,
                my_statistics,
                my_dynamic_structure_is_fixed);
        });
}

ColumnCheckpointPtr ColumnDynamic::getCheckpoint() const
{
    checkStackSize();
    UnorderedMapWithMemoryTracking<String, ColumnCheckpointPtr> variants_checkpoints;
    for (const auto & [name, discr] : variant_info.variant_name_to_discriminator)
        variants_checkpoints[name] = getVariantColumn().getVariantByGlobalDiscriminator(discr).getCheckpoint();
    return std::make_shared<DynamicColumnCheckpoint>(size(), variants_checkpoints);
}

void ColumnDynamic::updateCheckpoint(ColumnCheckpoint & checkpoint) const
{
    checkStackSize();
    auto & variants_checkpoints = assert_cast<DynamicColumnCheckpoint &>(checkpoint).variants_checkpoints;

    for (const auto & [name, discr] : variant_info.variant_name_to_discriminator)
    {
        auto it = variants_checkpoints.find(name);
        /// If column has new variants since last checkpoint create checkpoints for them.
        if (it == variants_checkpoints.end())
            variants_checkpoints.emplace(name, getVariantColumn().getVariantByGlobalDiscriminator(discr).getCheckpoint());
        else
            getVariantColumn().getVariantByGlobalDiscriminator(discr).updateCheckpoint(*it->second);
    }

    checkpoint.size = size();
}

void ColumnDynamic::rollback(const ColumnCheckpoint & checkpoint)
{
    checkStackSize();
    const auto & variants_checkpoints = assert_cast<const DynamicColumnCheckpoint &>(checkpoint).variants_checkpoints;

    /// Manually rollback internals of Variant column
    variant_column_ptr->getOffsets().resize_assume_reserved(checkpoint.size);
    variant_column_ptr->getLocalDiscriminators().resize_assume_reserved(checkpoint.size);

    for (const auto & [name, discr] : variant_info.variant_name_to_discriminator)
    {
        auto it = variants_checkpoints.find(name);
        /// Keep the structure of variant as is but rollback
        /// to 0 variants that are not in the checkpoint.
        if (it == variants_checkpoints.end())
            variant_column_ptr->getVariantPtrByGlobalDiscriminator(discr) = variant_column_ptr->getVariantPtrByGlobalDiscriminator(discr)->cloneEmpty();
        else
            variant_column_ptr->getVariantByGlobalDiscriminator(discr).rollback(*it->second);
    }
}

String ColumnDynamic::getTypeNameAt(size_t row_num) const
{
    const auto & variant_col = getVariantColumn();
    const size_t discr = variant_col.globalDiscriminatorAt(row_num);
    if (discr == ColumnVariant::NULL_DISCRIMINATOR)
        return "";

    if (discr == getSharedVariantDiscriminator())
    {
        const auto value = getSharedVariant().getDataAt(variant_col.offsetAt(row_num));
        ReadBufferFromMemory buf(value);
        return decodeDataType(buf)->getName();
    }

    return variant_info.variant_names[discr];
}

DataTypePtr ColumnDynamic::getTypeAt(size_t row_num) const
{
    const auto & variant_col = getVariantColumn();
    const size_t discr = variant_col.globalDiscriminatorAt(row_num);
    if (discr == ColumnVariant::NULL_DISCRIMINATOR)
        return nullptr;

    if (discr == getSharedVariantDiscriminator())
    {
        const auto value = getSharedVariant().getDataAt(variant_col.offsetAt(row_num));
        ReadBufferFromMemory buf(value);
        return decodeDataType(buf);
    }

    return assert_cast<const DataTypeVariant &>(*variant_info.variant_type).getVariants()[discr];
}

void ColumnDynamic::getAllTypeNamesInto(UnorderedSetWithMemoryTracking<String> & names) const
{
    auto shared_variant_discr = getSharedVariantDiscriminator();
    for (size_t i = 0; i != variant_info.variant_names.size(); ++i)
    {
        if (i != shared_variant_discr && !getVariantColumn().getVariantByGlobalDiscriminator(i).empty())
            names.insert(variant_info.variant_names[i]);
    }

    const auto & shared_variant = getSharedVariant();
    for (size_t i = 0; i != shared_variant.size(); ++i)
    {
        const auto value = shared_variant.getDataAt(i);
        ReadBufferFromMemory buf(value);
        names.insert(decodeDataType(buf)->getName());
    }
}

namespace
{

const ColumnDynamic & getSourceDynamicColumn(const IColumn & source, const ColumnDynamic & column, std::string_view operation)
{
    const auto * source_dynamic = typeid_cast<const ColumnDynamic *>(&source);
    if (!source_dynamic)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Source column for {} of {} is not Dynamic, but {}", operation, column.getName(), source.getName());
    return *source_dynamic;
}

}

void ColumnDynamic::prepareForSquashing(const VectorWithMemoryTracking<ColumnPtr> & source_columns, size_t factor)
{
    checkStackSize();
    if (source_columns.empty())
        return;

    /// Internal variants of source dynamic columns may differ.
    /// We want to preallocate memory for all variants we will have after squashing.
    /// It may happen that the total number of variants in source columns will
    /// exceed the limit, in this case we will choose the most frequent variants
    /// and insert the rest types into the shared variant.

    /// First, preallocate memory for variant discriminators and offsets.
    size_t new_size = size();
    for (const auto & source_column : source_columns)
        new_size += source_column->size();
    auto & variant_col = getVariantColumn();
    variant_col.getLocalDiscriminators().reserve_exact(new_size * factor);
    variant_col.getOffsets().reserve_exact(new_size * factor);

    /// Second, preallocate memory for variants.
    prepareVariantsForSquashing(source_columns, factor);
}

void ColumnDynamic::prepareVariantsForSquashing(const VectorWithMemoryTracking<ColumnPtr> & source_columns, size_t factor)
{
    checkStackSize();
    /// Internal variants of source dynamic columns may differ.
    /// We want to preallocate memory for all variants we will have after squashing.
    /// It may happen that the total number of variants in source columns will
    /// exceed the limit, in this case we will choose the most frequent variants.

    /// Collect all variants and their total sizes.
    UnorderedMapWithMemoryTracking<String, size_t> total_variant_sizes;
    DataTypes all_variants;

    auto add_variants = [&](const ColumnDynamic & source_dynamic)
    {
        const auto & source_variant_column = source_dynamic.getVariantColumn();
        const auto & source_variant_info = source_dynamic.getVariantInfo();
        const auto & source_variants = assert_cast<const DataTypeVariant &>(*source_variant_info.variant_type).getVariants();

        for (size_t i = 0; i != source_variants.size(); ++i)
        {
            const auto & variant_name = source_variant_info.variant_names[i];
            auto it = total_variant_sizes.find(variant_name);
            /// Add this variant to the list of all variants if we didn't see it yet.
            if (it == total_variant_sizes.end())
            {
                all_variants.push_back(source_variants[i]);
                it = total_variant_sizes.emplace(variant_name, 0).first;
            }

            it->second += source_variant_column.getVariantByGlobalDiscriminator(i).size();
        }
    };

    for (const auto & source_column : source_columns)
        add_variants(getSourceDynamicColumn(*source_column, *this, "squashing"));

    /// Add variants from this dynamic column.
    add_variants(*this);

    /// It might happen that current max_dynamic_types is less then global_max_dynamic_types
    /// but the SharedVariant is empty. For example if this block was deserialized from Native format.
    /// In this case we should set max_dynamic_types = global_max_dynamic_types, so during squashing we
    /// will insert new types to SharedVariant only when the global limit is reached.
    if (getSharedVariant().empty())
        max_dynamic_types = global_max_dynamic_types;

    DataTypePtr result_variant_type;
    /// Check if the number of all variants exceeds the limit.
    if (!canAddNewVariants(0, all_variants.size()))
    {
        /// We want to keep the most frequent variants in the resulting dynamic column.
        DataTypes result_variants;
        result_variants.reserve(max_dynamic_types + 1); /// +1 for shared variant.
        /// Add variants from current variant column as we will not rewrite it.
        for (const auto & variant : assert_cast<const DataTypeVariant &>(*variant_info.variant_type).getVariants())
            result_variants.push_back(variant);

        /// Create list of remaining variants with their sizes and sort it.
        VectorWithMemoryTracking<std::pair<size_t, DataTypePtr>> variants_with_sizes;
        variants_with_sizes.reserve(all_variants.size() - variant_info.variant_names.size());
        for (const auto & variant : all_variants)
        {
            /// Add variant to the list only of we didn't add it yet.
            auto variant_name = variant->getName();
            if (!variant_info.variant_name_to_discriminator.contains(variant_name))
                variants_with_sizes.emplace_back(total_variant_sizes[variant_name], variant);
        }

        size_t variants_to_add = result_variants.size() <= max_dynamic_types ? max_dynamic_types + 1 - result_variants.size() : 0;
        sortAndKeepTop(variants_with_sizes, variants_to_add, std::greater<>());
        /// Add the most frequent variants until we reach max_dynamic_types.
        for (const auto & [_, new_variant] : variants_with_sizes)
            result_variants.push_back(new_variant);

        result_variant_type = make_intrusive<DataTypeVariant>(result_variants);
    }
    else
    {
        result_variant_type = make_intrusive<DataTypeVariant>(all_variants);
    }

    if (!result_variant_type->equals(*variant_info.variant_type))
        updateVariantInfoAndExpandVariantColumn(result_variant_type);

    /// Now current dynamic column has all resulting variants and we can call
    /// prepareForSquashing on them to preallocate the memory.
    auto & variant_col = getVariantColumn();
    for (size_t i = 0; i != variant_info.variant_names.size(); ++i)
    {
        VectorWithMemoryTracking<ColumnPtr> source_variant_columns;
        source_variant_columns.reserve(source_columns.size());
        for (const auto & source_column : source_columns)
        {
            const auto & source_dynamic_column = assert_cast<const ColumnDynamic &>(*source_column);
            const auto & source_variant_info = source_dynamic_column.getVariantInfo();
            /// Try to find this variant in the current source column.
            auto it = source_variant_info.variant_name_to_discriminator.find(variant_info.variant_names[i]);
            if (it != source_variant_info.variant_name_to_discriminator.end())
                source_variant_columns.push_back(source_dynamic_column.getVariantColumn().getVariantPtrByGlobalDiscriminator(it->second));
        }

        variant_col.getVariantByGlobalDiscriminator(i).prepareForSquashing(source_variant_columns, factor);
    }
}

bool ColumnDynamic::dynamicStructureEquals(const IColumn & rhs) const
{
    checkStackSize();

    if (const auto * rhs_concrete = typeid_cast<const ColumnDynamic *>(&rhs))
        return max_dynamic_types == rhs_concrete->max_dynamic_types && global_max_dynamic_types == rhs_concrete->global_max_dynamic_types
            && variant_info.variant_name == rhs_concrete->variant_info.variant_name
            && variant_column->dynamicStructureEquals(*rhs_concrete->variant_column);
    return false;
}

void ColumnDynamic::chooseDynamicStructureForMerge(const VectorWithMemoryTracking<ColumnPtr> & source_columns, std::optional<size_t> max_dynamic_subcolumns)
{
    checkStackSize();

    if (!empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "chooseDynamicStructureForMerge should be called only on empty Dynamic column");

    /// During serialization of Dynamic column in MergeTree all Dynamic columns
    /// in single part must have the same structure (the same variants). During merge
    /// resulting column is constructed by inserting from source columns,
    /// but it may happen that resulting column doesn't have rows from all source parts
    /// but only from subset of them, and as a result some variants could be missing
    /// and structures of resulting column may differ.
    /// To solve this problem, before merge we create empty resulting column and use this method
    /// to take dynamic structure from all source columns even if we won't insert
    /// rows from some of them.

    /// We want to construct resulting variant with most frequent variants from source columns and convert the rarest
    /// variants to single String variant if we exceed the limit of variants.
    /// First, collect all variants from all source columns and calculate total sizes.
    /// We read source statistics to make variant selection decisions, but do not update statistics in the result.
    UnorderedMapWithMemoryTracking<String, size_t> total_sizes;
    DataTypes all_variants;
    /// Add shared variant type in advance;
    all_variants.push_back(getSharedVariantDataType());
    total_sizes[getSharedVariantTypeName()] = 0;

    for (const auto & source_column : source_columns)
    {
        /// The remaining loops over `source_columns` rely on this check.
        const auto & source_dynamic = getSourceDynamicColumn(*source_column, *this, "merge");
        const auto & source_variant_column = source_dynamic.getVariantColumn();
        const auto & source_variant_info = source_dynamic.getVariantInfo();
        const auto & source_variants = assert_cast<const DataTypeVariant &>(*source_variant_info.variant_type).getVariants();
        /// During deserialization from MergeTree we will have variant sizes statistics from the whole data part.
        const auto & source_statistics = source_dynamic.getOrCalculateStatistics();
        for (size_t i = 0; i != source_variants.size(); ++i)
        {
            const auto & variant_name = source_variant_info.variant_names[i];
            auto it = total_sizes.find(variant_name);
            /// Add this variant to the list of all variants if we didn't see it yet.
            if (it == total_sizes.end())
            {
                all_variants.push_back(source_variants[i]);
                it = total_sizes.emplace(variant_name, 0).first;
            }
            size_t size = source_variant_column.getVariantByGlobalDiscriminator(i).size();
            auto statistics_it = source_statistics->variants_statistics.find(variant_name);
            if (statistics_it != source_statistics->variants_statistics.end())
                size = statistics_it->second;

            it->second += size;
        }

        /// Add variants from shared variant statistics. It can help extracting
        /// frequent variants from shared variant to usual variants.
        for (const auto & [variant_name, size] : source_statistics->shared_variants_statistics)
        {
            auto it = total_sizes.find(variant_name);
            /// Add this variant to the list of all variants if we didn't see it yet.
            if (it == total_sizes.end())
            {
                all_variants.push_back(DataTypeFactory::instance().get(variant_name));
                it = total_sizes.emplace(variant_name, 0).first;
            }
            it->second += size;
        }
    }

    DataTypePtr result_variant_type;
    /// Reset max_dynamic_types to global_max_dynamic_types or max_dynamic_subcolumns if set.
    max_dynamic_types = max_dynamic_subcolumns ? std::min(*max_dynamic_subcolumns, global_max_dynamic_types) : global_max_dynamic_types;
    /// Check if the number of all dynamic types exceeds the limit.
    if (!canAddNewVariants(0, all_variants.size()))
    {
        /// Create a list of variants with their sizes and names and then sort it.
        VectorWithMemoryTracking<std::tuple<size_t, String, DataTypePtr>> variants_with_sizes;
        variants_with_sizes.reserve(all_variants.size());
        for (const auto & variant : all_variants)
        {
            auto variant_name = variant->getName();
            if (variant_name != getSharedVariantTypeName())
                variants_with_sizes.emplace_back(total_sizes[variant_name], variant_name, variant);
        }
        sortAndKeepTop(variants_with_sizes, max_dynamic_types, std::greater<>());

        /// Take first max_dynamic_types variants from sorted list.
        DataTypes result_variants;
        result_variants.reserve(max_dynamic_types + 1); /// +1 for shared variant.
        /// Add shared variant.
        result_variants.push_back(getSharedVariantDataType());
        for (const auto & variant_with_size : variants_with_sizes)
            result_variants.push_back(std::get<2>(variant_with_size));

        result_variant_type = make_intrusive<DataTypeVariant>(result_variants);
    }
    else
    {
        result_variant_type = make_intrusive<DataTypeVariant>(all_variants);
    }

    /// Now we have resulting Variant and can set variant info.
    setVariantType(result_variant_type);

    /// Reduce max_dynamic_types to the number of selected variants, so there will be no possibility
    /// to extend selected variants on inserts into this column during merges.
    /// -1 because we don't count shared variant in the limit.
    max_dynamic_types = variant_info.variant_names.size() - 1;
    dynamic_structure_is_fixed = true;

    /// Now we have the resulting Variant that will be used in all merged columns.
    /// Variants can also contain Dynamic columns inside, we should collect
    /// all source variants that will be used in the resulting merged column
    /// and call `chooseDynamicStructureForMerge` on all resulting variants.
    VectorWithMemoryTracking<VectorWithMemoryTracking<ColumnPtr>> variants_source_columns;
    variants_source_columns.resize(variant_info.variant_names.size());
    for (const auto & source_column : source_columns)
    {
        const auto & source_dynamic_column = assert_cast<const ColumnDynamic &>(*source_column);
        const auto & source_variant_info = source_dynamic_column.getVariantInfo();
        for (size_t i = 0; i != variant_info.variant_names.size(); ++i)
        {
            /// Try to find this variant in current source column.
            auto it = source_variant_info.variant_name_to_discriminator.find(variant_info.variant_names[i]);
            if (it != source_variant_info.variant_name_to_discriminator.end())
                variants_source_columns[i].push_back(source_dynamic_column.getVariantColumn().getVariantPtrByGlobalDiscriminator(it->second));
        }
    }

    auto & variant_col = getVariantColumn();
    for (size_t i = 0; i != variant_info.variant_names.size(); ++i)
        variant_col.getVariantByGlobalDiscriminator(i).chooseDynamicStructureForMerge(variants_source_columns[i], max_dynamic_subcolumns);
}

void ColumnDynamic::takeExactDynamicStructureFrom(const IColumn & source)
{
    checkStackSize();

    if (!empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "takeExactDynamicStructureFrom should be called only on empty Dynamic column");

    const auto & source_dynamic = getSourceDynamicColumn(source, *this, "dynamic structure");
    variant_column = source_dynamic.getVariantColumn().cloneEmpty();
    variant_column_ptr = assert_cast<ColumnVariant *>(variant_column.get());
    variant_info = source_dynamic.getVariantInfo();
    /// Reduce max_dynamic_types to the number of selected variants, so there will be no possibility
    /// to extend selected variants on inserts into this column.
    /// -1 because we don't count shared variant in the limit.
    max_dynamic_types = variant_info.variant_names.size() - 1;
    dynamic_structure_is_fixed = true;

    /// Run `takeExactDynamicStructureFrom` recursively for variants.
    const auto & source_variant_column = source_dynamic.getVariantColumn();
    auto & variant_col = getVariantColumn();
    for (size_t i = 0; i != variant_info.variant_names.size(); ++i)
        variant_col.getVariantByGlobalDiscriminator(i).takeExactDynamicStructureFrom(
            source_variant_column.getVariantByGlobalDiscriminator(i));
}

void ColumnDynamic::fixDynamicStructure()
{
    checkStackSize();

    /// Reduce max_dynamic_types to the number of selected variants, so there will be no possibility
    /// to extend selected variants on inserts into this column.
    /// -1 because we don't count shared variant in the limit.
    max_dynamic_types = variant_info.variant_names.size() - 1;
    dynamic_structure_is_fixed = true;
    getVariantColumn().fixDynamicStructure();
}

ColumnDynamic::StatisticsPtr ColumnDynamic::getOrCalculateStatistics() const
{
    if (statistics)
        return statistics;

    auto calculated_statistics = std::make_shared<Statistics>();
    for (const auto & [variant_name, discr] : variant_info.variant_name_to_discriminator)
        calculated_statistics->variants_statistics[variant_name] = getVariantColumn().getVariantByGlobalDiscriminator(discr).size();

    const auto & shared_variant = getSharedVariant();
    for (size_t i = 0; i != shared_variant.size(); ++i)
    {
        auto value = shared_variant.getDataAt(i);
        ReadBufferFromMemory buf(value);
        auto type = decodeDataType(buf);
        auto type_name = type->getName();
        if (auto it = calculated_statistics->shared_variants_statistics.find(type_name); it != calculated_statistics->shared_variants_statistics.end())
            ++it->second;
        else if (calculated_statistics->shared_variants_statistics.size() < Statistics::MAX_SHARED_VARIANT_STATISTICS_SIZE)
            calculated_statistics->shared_variants_statistics.emplace(type_name, 1);
    }

    return calculated_statistics;
}

void ColumnDynamic::takeOrCalculateStatisticsFrom(const VectorWithMemoryTracking<ColumnPtr> & source_columns, const CalculateStatisticsSettings & settings)
{
    checkStackSize();

    /// Assumes dynamic structure has already been set by `takeExactDynamicStructureFrom` or `chooseDynamicStructureForMerge`.
    Statistics new_statistics;
    /// Collect total sizes for variants that are not in our structure (candidates for shared variant statistics).
    UnorderedMapWithMemoryTracking<String, size_t> shared_variant_candidates;
    for (const auto & source_column : source_columns)
    {
        /// The later loop over `source_columns` relies on this check.
        const auto & source_dynamic = getSourceDynamicColumn(*source_column, *this, "statistics");
        const auto & source_statistics = source_dynamic.getOrCalculateStatistics();

        /// For variant statistics: if the variant is in our dynamic structure, add directly;
        /// otherwise accumulate in shared variant candidates.
        for (const auto & [variant_name, size] : source_statistics->variants_statistics)
        {
            if (variant_info.variant_name_to_discriminator.contains(variant_name))
                new_statistics.variants_statistics[variant_name] += size;
            else
                shared_variant_candidates[variant_name] += size;
        }

        /// For shared variant statistics: if the variant got promoted to a regular variant
        /// in the merged structure, add to variants_statistics; otherwise accumulate in candidates.
        for (const auto & [variant_name, size] : source_statistics->shared_variants_statistics)
        {
            if (variant_info.variant_name_to_discriminator.contains(variant_name))
                new_statistics.variants_statistics[variant_name] += size;
            else
                shared_variant_candidates[variant_name] += size;
        }
    }

    /// Select top MAX_SHARED_VARIANT_STATISTICS_SIZE candidates by total size.
    if (shared_variant_candidates.size() <= Statistics::MAX_SHARED_VARIANT_STATISTICS_SIZE)
    {
        new_statistics.shared_variants_statistics = std::move(shared_variant_candidates);
    }
    else
    {
        VectorWithMemoryTracking<std::pair<size_t, std::string_view>> candidates_with_sizes;
        candidates_with_sizes.reserve(shared_variant_candidates.size());
        for (const auto & [variant_name, size] : shared_variant_candidates)
            candidates_with_sizes.emplace_back(size, variant_name);
        sortAndKeepTop(candidates_with_sizes, Statistics::MAX_SHARED_VARIANT_STATISTICS_SIZE, std::greater<>());
        for (const auto & [size, variant_name] : candidates_with_sizes)
            new_statistics.shared_variants_statistics.emplace(variant_name, size);
    }

    statistics = std::make_shared<const Statistics>(std::move(new_statistics));

    /// Recursively update statistics for nested variants.
    VectorWithMemoryTracking<VectorWithMemoryTracking<ColumnPtr>> variants_source_columns;
    variants_source_columns.resize(variant_info.variant_names.size());
    for (const auto & source_column : source_columns)
    {
        const auto & source_dynamic_column = assert_cast<const ColumnDynamic &>(*source_column);
        const auto & source_variant_info = source_dynamic_column.getVariantInfo();
        for (size_t i = 0; i != variant_info.variant_names.size(); ++i)
        {
            auto it = source_variant_info.variant_name_to_discriminator.find(variant_info.variant_names[i]);
            if (it != source_variant_info.variant_name_to_discriminator.end())
                variants_source_columns[i].push_back(source_dynamic_column.getVariantColumn().getVariantPtrByGlobalDiscriminator(it->second));
        }
    }

    auto & variant_col = getVariantColumn();
    for (size_t i = 0; i != variant_info.variant_names.size(); ++i)
    {
        if (!variants_source_columns[i].empty())
            variant_col.getVariantByGlobalDiscriminator(i).takeOrCalculateStatisticsFrom(variants_source_columns[i], settings);
    }
}

void ColumnDynamic::applyNullMap(ColumnVector<UInt8>::ContainerView null_map)
{
    variant_column_ptr->applyNullMap(null_map);
}

void ColumnDynamic::applyNegatedNullMap(ColumnVector<UInt8>::ContainerView null_map, size_t offset)
{
    if (offset + null_map.size() != size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Null map of size {} at offset {} does not match {} of size {}",
            null_map.size(), offset, getName(), size());

    variant_column_ptr->applyNegatedNullMap(null_map, offset);
}

}
