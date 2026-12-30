#include <DataTypes/transformTypesRecursively.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeVariant.h>
#include <Formats/SchemaInferenceUtils.h>

#include <unordered_set>


namespace DB
{

static TypeIndexesSet getTypesIndexes(const DataTypes & types)
{
    TypeIndexesSet type_indexes;
    for (const auto & type : types)
        type_indexes.insert(type->getTypeId());
    return type_indexes;
}

void transformTypesRecursively(
    DataTypes & types,
    std::function<void(DataTypes &, TypeIndexesSet &)> transform_simple_types,
    std::function<void(DataTypes &, TypeIndexesSet &)> transform_complex_types,
    const FormatSettings * format_settings)
{
    TypeIndexesSet type_indexes = getTypesIndexes(types);

    /// Nullable
    if (type_indexes.contains(TypeIndex::Nullable))
    {
        std::vector<UInt8> is_nullable;
        is_nullable.reserve(types.size());
        DataTypes nested_types;
        nested_types.reserve(types.size());
        for (const auto & type : types)
        {
            if (const DataTypeNullable * type_nullable = typeid_cast<const DataTypeNullable *>(type.get()))
            {
                is_nullable.push_back(1);
                nested_types.push_back(type_nullable->getNestedType());
            }
            else
            {
                is_nullable.push_back(0);
                nested_types.push_back(type);
            }
        }

        transformTypesRecursively(nested_types, transform_simple_types, transform_complex_types, format_settings);
        for (size_t i = 0; i != types.size(); ++i)
        {
            /// Type could be changed so it cannot be inside Nullable anymore.
            const bool can_make_nullable = format_settings ? canBeInsideNullableBySchemaSettings(nested_types[i], *format_settings)
                                                           : nested_types[i]->canBeInsideNullable();
            if (is_nullable[i] && can_make_nullable)
                types[i] = makeNullable(nested_types[i]);
            else
                types[i] = nested_types[i];
        }

        if (transform_complex_types)
        {
            /// Some types could be changed.
            type_indexes = getTypesIndexes(types);
            transform_complex_types(types, type_indexes);
        }

        return;
    }

    /// Arrays
    if (type_indexes.contains(TypeIndex::Array))
    {
        /// All types are Array
        if (type_indexes.size() == 1)
        {
            DataTypes nested_types;
            for (const auto & type : types)
                nested_types.push_back(typeid_cast<const DataTypeArray *>(type.get())->getNestedType());

            transformTypesRecursively(nested_types, transform_simple_types, transform_complex_types, format_settings);
            for (size_t i = 0; i != types.size(); ++i)
                types[i] = make_intrusive<DataTypeArray>(nested_types[i]);
        }

        if (transform_complex_types)
            transform_complex_types(types, type_indexes);

        return;
    }

    /// Tuples
    if (type_indexes.contains(TypeIndex::Tuple))
    {
        /// All types are Tuple
        if (type_indexes.size() == 1)
        {
            std::vector<DataTypes> nested_types;
            const DataTypeTuple * type_tuple = typeid_cast<const DataTypeTuple *>(types[0].get());
            size_t tuple_size = type_tuple->getElements().size();
            bool has_explicit_names = type_tuple->hasExplicitNames();
            nested_types.resize(tuple_size);
            for (size_t elem_idx = 0; elem_idx < tuple_size; ++elem_idx)
                nested_types[elem_idx].reserve(types.size());

            /// Apply transform to elements only if all tuples are the same.
            bool sizes_are_equal = true;
            Names element_names = type_tuple->getElementNames();
            bool all_element_names_are_equal = true;
            for (const auto & type : types)
            {
                type_tuple = typeid_cast<const DataTypeTuple *>(type.get());
                if (type_tuple->getElements().size() != tuple_size)
                {
                    sizes_are_equal = false;
                    break;
                }

                if (type_tuple->getElementNames() != element_names)
                {
                    all_element_names_are_equal = false;
                    break;
                }

                for (size_t elem_idx = 0; elem_idx < tuple_size; ++elem_idx)
                    nested_types[elem_idx].emplace_back(type_tuple->getElements()[elem_idx]);
            }

            if (sizes_are_equal && all_element_names_are_equal)
            {
                std::vector<DataTypes> transposed_nested_types(types.size());
                for (size_t elem_idx = 0; elem_idx < tuple_size; ++elem_idx)
                {
                    transformTypesRecursively(nested_types[elem_idx], transform_simple_types, transform_complex_types, format_settings);
                    for (size_t i = 0; i != types.size(); ++i)
                        transposed_nested_types[i].push_back(nested_types[elem_idx][i]);
                }

                for (size_t i = 0; i != types.size(); ++i)
                {
                    if (has_explicit_names)
                        types[i] = make_intrusive<DataTypeTuple>(transposed_nested_types[i], element_names);
                    else
                        types[i] = make_intrusive<DataTypeTuple>(transposed_nested_types[i]);
                }
            }
        }

        if (transform_complex_types)
            transform_complex_types(types, type_indexes);

        return;
    }

    /// Maps
    if (type_indexes.contains(TypeIndex::Map))
    {
        /// All types are Map
        if (type_indexes.size() == 1)
        {
            DataTypes key_types;
            DataTypes value_types;
            key_types.reserve(types.size());
            value_types.reserve(types.size());
            for (const auto & type : types)
            {
                const DataTypeMap * type_map = typeid_cast<const DataTypeMap *>(type.get());
                key_types.emplace_back(type_map->getKeyType());
                value_types.emplace_back(type_map->getValueType());
            }

            transformTypesRecursively(key_types, transform_simple_types, transform_complex_types, format_settings);
            transformTypesRecursively(value_types, transform_simple_types, transform_complex_types, format_settings);

            for (size_t i = 0; i != types.size(); ++i)
                types[i] = make_intrusive<DataTypeMap>(key_types[i], value_types[i]);
        }

        if (transform_complex_types)
            transform_complex_types(types, type_indexes);

        return;
    }

    transform_simple_types(types, type_indexes);
}

namespace
{

bool hasEqualsAmbiguousAlternatives(const DataTypes & alternatives)
{
    for (size_t i = 0; i + 1 < alternatives.size(); ++i)
        for (size_t j = i + 1; j < alternatives.size(); ++j)
            if (alternatives[i]->equals(*alternatives[j]))
                return true;
    return false;
}

DataTypePtr replaceNestedTypesInPairImpl(
    const DataTypePtr & left,
    const DataTypePtr & right,
    const PairedLeafCallback & on_leaf,
    bool skip_custom_name,
    bool left_is_common_type)
{
    const WhichDataType left_which(left);
    const WhichDataType right_which(right);

    /// Neither wrapper hides a leaf, so a pair differing only by one of them still has to be walked.
    if (right_which.isLowCardinality() && !left_which.isLowCardinality())
        return replaceNestedTypesInPairImpl(left, removeLowCardinality(right), on_leaf, skip_custom_name, left_is_common_type);
    if (right_which.isNullable() && !left_which.isNullable())
        return replaceNestedTypesInPairImpl(left, removeNullable(right), on_leaf, skip_custom_name, left_is_common_type);

    const bool descendable = left_which.isNullable() || left_which.isLowCardinality() || left_which.isArray()
        || left_which.isMap() || left_which.isTuple() || left_which.isVariant() || (left_is_common_type && left_which.isObject());

    if (!descendable)
        return on_leaf(left, right);

    if (left_is_common_type && right_which.isNothing())
        return left;

    /// Rebuilding below cannot keep the name, so hand back `right` whole, and only once the children clear:
    /// restoring a customization over children that did not is how a relabel changes what a level means.
    if (!skip_custom_name && (left->hasCustomName() || (right->hasCustomName() && !left_is_common_type))
        && left->getName() != right->getName())
    {
        if (!left->equals(*right))
            return nullptr;
        return replaceNestedTypesInPairImpl(left, right, on_leaf, /*skip_custom_name=*/ true, left_is_common_type) ? right : nullptr;
    }

    if (left_which.isNullable())
    {
        const DataTypePtr left_nested = removeNullable(left);
        auto nested = replaceNestedTypesInPairImpl(left_nested, removeNullable(right), on_leaf, false, left_is_common_type);
        if (!nested)
            return nullptr;
        return nested.get() == left_nested.get() ? left : makeNullable(nested);
    }

    if (left_which.isLowCardinality())
    {
        const DataTypePtr left_nested = removeLowCardinality(left);
        auto nested = replaceNestedTypesInPairImpl(left_nested, removeLowCardinality(right), on_leaf, false, left_is_common_type);
        if (!nested)
            return nullptr;
        return nested.get() == left_nested.get() ? left : make_intrusive<DataTypeLowCardinality>(nested);
    }

    if (left_which.isArray())
    {
        const auto * right_array = typeid_cast<const DataTypeArray *>(right.get());
        if (!right_array)
            return nullptr;
        const DataTypePtr left_nested = assert_cast<const DataTypeArray &>(*left).getNestedType();
        auto nested = replaceNestedTypesInPairImpl(left_nested, right_array->getNestedType(), on_leaf, false, left_is_common_type);
        if (!nested)
            return nullptr;
        return nested.get() == left_nested.get() ? left : make_intrusive<DataTypeArray>(nested);
    }

    if (left_which.isMap())
    {
        const auto * right_map = typeid_cast<const DataTypeMap *>(right.get());
        if (!right_map)
            return nullptr;
        const auto & left_map = assert_cast<const DataTypeMap &>(*left);
        auto key = replaceNestedTypesInPairImpl(left_map.getKeyType(), right_map->getKeyType(), on_leaf, false, left_is_common_type);
        auto value = replaceNestedTypesInPairImpl(left_map.getValueType(), right_map->getValueType(), on_leaf, false, left_is_common_type);
        if (!key || !value)
            return nullptr;
        if (key.get() == left_map.getKeyType().get() && value.get() == left_map.getValueType().get())
            return left;
        return make_intrusive<DataTypeMap>(key, value);
    }

    if (left_which.isTuple())
    {
        const auto * right_tuple = typeid_cast<const DataTypeTuple *>(right.get());
        const auto & left_tuple = assert_cast<const DataTypeTuple &>(*left);
        if (!right_tuple || right_tuple->getElements().size() != left_tuple.getElements().size())
            return nullptr;
        /// `DataTypeTuple::equals` cannot see the naming mode (an anonymous tuple compares by its ordinal
        /// names), while serialization does (`toJSONString` writes an object or an array), so a pair that
        /// disagrees on it is not interchangeable whether or not a child moves.
        if (!left_is_common_type && right_tuple->hasExplicitNames() != left_tuple.hasExplicitNames())
            return nullptr;
        DataTypes elements;
        elements.reserve(left_tuple.getElements().size());
        bool moved = false;
        for (size_t i = 0; i < left_tuple.getElements().size(); ++i)
        {
            auto nested = replaceNestedTypesInPairImpl(
                left_tuple.getElements()[i], right_tuple->getElements()[i], on_leaf, false, left_is_common_type);
            if (!nested)
                return nullptr;
            moved |= nested.get() != left_tuple.getElements()[i].get();
            elements.push_back(std::move(nested));
        }
        if (!moved)
            return left;
        if (left_tuple.hasExplicitNames())
            return make_intrusive<DataTypeTuple>(elements, left_tuple.getElementNames());
        return make_intrusive<DataTypeTuple>(elements);
    }

    if (left_which.isObject())
    {
        const auto * right_object = typeid_cast<const DataTypeObject *>(right.get());
        if (!right_object)
            return nullptr;
        const auto & left_object = assert_cast<const DataTypeObject &>(*left);
        DataTypeObject::TypedPathsMap typed_paths;
        bool moved = false;
        for (const auto & [path, type] : left_object.getTypedPaths())
        {
            auto it = right_object->getTypedPaths().find(path);
            if (it == right_object->getTypedPaths().end())
                return nullptr;
            auto nested = replaceNestedTypesInPairImpl(type, it->second, on_leaf, false, left_is_common_type);
            if (!nested)
                return nullptr;
            moved |= nested.get() != type.get();
            typed_paths.emplace(path, std::move(nested));
        }
        DataTypePtr default_path_type = left_object.getDefaultPathType();
        const auto & right_default_path_type = right_object->getDefaultPathType();
        if (bool(default_path_type) != bool(right_default_path_type))
            return nullptr;
        if (default_path_type)
        {
            auto nested = replaceNestedTypesInPairImpl(default_path_type, right_default_path_type, on_leaf, false, left_is_common_type);
            if (!nested)
                return nullptr;
            moved |= nested.get() != default_path_type.get();
            default_path_type = std::move(nested);
        }
        if (!moved)
            return left;
        return make_intrusive<DataTypeObject>(
            left_object.getSchemaFormat(),
            std::move(typed_paths),
            left_object.getPathsToSkip(),
            left_object.getPathRegexpsToSkip(),
            left_object.getMaxDynamicPaths(),
            left_object.getMaxDynamicTypes(),
            left_object.getSharedTypedPaths(),
            std::move(default_path_type));
    }

    const auto * right_variant = typeid_cast<const DataTypeVariant *>(right.get());
    const auto & left_variant = assert_cast<const DataTypeVariant &>(*left);
    if (!right_variant || right_variant->getVariants().size() != left_variant.getVariants().size())
        return nullptr;
    DataTypes alternatives;
    alternatives.reserve(left_variant.getVariants().size());
    std::unordered_set<String> names;
    bool moved = false;
    for (size_t i = 0; i < left_variant.getVariants().size(); ++i)
    {
        auto nested = replaceNestedTypesInPairImpl(
            left_variant.getVariants()[i], right_variant->getVariants()[i], on_leaf, false, left_is_common_type);
        if (!nested)
            return nullptr;
        /// A Variant holding one type twice has no unambiguous discriminator for it, and a replacement can
        /// turn two alternatives that differed only in a name into the same type.
        if (!names.insert(nested->getName()).second)
            return nullptr;
        moved |= nested.get() != left_variant.getVariants()[i].get();
        alternatives.push_back(std::move(nested));
    }
    if (!moved)
        return left;
    /// Alternatives are paired by position, which is what `DataTypeVariant::equals` compares, but position
    /// is only a canonical name order: once a side holds two alternatives that are `equals`-equal to each
    /// other, several pairings satisfy `equals` and a replacement would announce one alternative's values
    /// under another's. `allow_suspicious_variant_types` is what admits such a type in the first place.
    if (hasEqualsAmbiguousAlternatives(left_variant.getVariants())
        || hasEqualsAmbiguousAlternatives(right_variant->getVariants()))
        return nullptr;
    /// The canonical constructor sorts alternatives by name and squashes equal ones, either of which would
    /// renumber the discriminators the data was written with.
    return make_intrusive<DataTypeVariant>(alternatives, DataTypeVariant::FixedDiscriminatorOrder{});
}

}

DataTypePtr replaceNestedTypesInPair(
    const DataTypePtr & left, const DataTypePtr & right, const PairedLeafCallback & on_leaf, bool left_is_common_type)
{
    return replaceNestedTypesInPairImpl(left, right, on_leaf, /*skip_custom_name=*/ false, left_is_common_type);
}

}
