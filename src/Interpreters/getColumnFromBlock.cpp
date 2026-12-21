#include <Columns/ColumnArray.h>
#include <Columns/ColumnCompressed.h>
#include <Columns/ColumnTuple.h>
#include <Columns/IColumn.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeMapHelpers.h>
#include <DataTypes/NestedUtils.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/Serializations/SerializationArray.h>
#include <Interpreters/castColumn.h>
#include <Interpreters/getColumnFromBlock.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_FOUND_COLUMN_IN_BLOCK;
}

namespace
{

const Columns * getCompressedParts(const IColumn & column, size_t expected)
{
    const auto * compressed = typeid_cast<const ColumnCompressed *>(&column);
    if (!compressed || compressed->getParts().size() != expected)
        return nullptr;
    return &compressed->getParts();
}

/// Returns what `type.tryGetSubcolumn(subcolumn_name, column.decompress())` would, decompressing only the parts of
/// `column` that the subcolumn consists of, or nullptr if that needs the whole column.
ColumnPtr tryDecompressSubcolumn(const IDataType & type, const IColumn & column, std::string_view subcolumn_name)
{
    switch (type.getTypeId())
    {
        case TypeIndex::String:
        {
            const auto * parts = getCompressedParts(column, 1);
            if (parts && subcolumn_name == "size")
                return arrayOffsetsToSizes(*(*parts)[0]->decompress());
            return nullptr;
        }
        case TypeIndex::Array:
        {
            const auto * parts = getCompressedParts(column, 2);
            if (!parts || subcolumn_name != "size0")
                return nullptr;
            /// `size0` names this array's sizes only when nothing nested claims it, e.g. not for
            /// Array(JSON) or Array(Tuple(size0 ...)) where it resolves to the element instead.
            auto info = type.tryGetSubcolumnInfo(subcolumn_name);
            if (info && SerializationArray::isArraySizesSubcolumn(info->substreams_path))
                return arrayOffsetsToSizes(*(*parts)[1]->decompress());
            return nullptr;
        }
        case TypeIndex::Nullable:
        {
            /// The null map is hidden when the nested type resolves `null` itself, as a JSON does with a path,
            /// see `isHiddenByDynamicSubcolumn` in `subcolumnResolution.cpp`.
            const auto * parts = getCompressedParts(column, 2);
            if (parts && subcolumn_name == "null" && !assert_cast<const DataTypeNullable &>(type).getNestedType()->hasSubcolumn("null"))
                return (*parts)[1]->decompress();
            return nullptr;
        }
        case TypeIndex::Tuple:
        {
            /// A name without a dot can only be an element, not a subcolumn of one.
            if (subcolumn_name.contains('.'))
                return nullptr;
            const auto & names = assert_cast<const DataTypeTuple &>(type).getElementNames();
            const auto * parts = getCompressedParts(column, names.size());
            if (!parts)
                return nullptr;
            for (size_t i = 0; i < names.size(); ++i)
            {
                if (names[i] == subcolumn_name)
                    return (*parts)[i]->decompress();
            }
            return nullptr;
        }
        case TypeIndex::Map:
        {
            const auto * map_parts = getCompressedParts(column, 1);
            const auto * array_parts = map_parts ? getCompressedParts(*(*map_parts)[0], 2) : nullptr;
            if (!array_parts)
                return nullptr;
            const auto & offsets = (*array_parts)[1];
            if (subcolumn_name == "size0")
                return arrayOffsetsToSizes(*offsets->decompress());
            const auto * tuple_parts = getCompressedParts(*(*array_parts)[0], 2);
            if (!tuple_parts)
                return nullptr;
            if (subcolumn_name == "keys")
                return ColumnArray::create((*tuple_parts)[0]->decompress(), offsets->decompress());
            if (subcolumn_name == "values")
                return ColumnArray::create((*tuple_parts)[1]->decompress(), offsets->decompress());
            return nullptr;
        }
        default:
            return nullptr;
    }
}

/// The element `subcolumn_name` of a `Tuple` column and its type, or nullptr if `subcolumn_name` is not an element.
std::pair<ColumnPtr, DataTypePtr> tryGetTupleElement(const IDataType & type, const IColumn & column, std::string_view subcolumn_name)
{
    /// A name without a dot can only be an element, not a subcolumn of one.
    if (type.getTypeId() != TypeIndex::Tuple || subcolumn_name.contains('.'))
        return {};
    const auto * column_tuple = typeid_cast<const ColumnTuple *>(&column);
    if (!column_tuple)
        return {};
    const auto & type_tuple = assert_cast<const DataTypeTuple &>(type);
    const auto & names = type_tuple.getElementNames();
    for (size_t i = 0; i < names.size(); ++i)
    {
        if (names[i] == subcolumn_name)
            return {column_tuple->getColumnPtr(i), type_tuple.getElement(i)};
    }
    return {};
}

}

ColumnPtr tryDecompressArrayOffsets(const IDataType & type, const IColumn & column)
{
    if (!isArray(type))
        return nullptr;
    const auto * parts = getCompressedParts(column, 2);
    return parts ? (*parts)[1]->decompress() : nullptr;
}

ColumnPtr tryGetColumnFromBlock(const Block & block, const NameAndTypePair & requested_column)
{
    const auto * elem = block.findByName(requested_column.getNameInStorage());
    if (!elem)
        return nullptr;

    auto elem_type = elem->type;

    if (!elem->column)
        return nullptr;

    auto elem_column = elem->column->decompress();

    if (requested_column.isSubcolumn())
    {
        auto subcolumn_name = requested_column.getSubcolumnName();
        elem_column = elem_type->tryGetSubcolumn(subcolumn_name, elem_column);
        elem_type = elem_type->tryGetSubcolumnType(subcolumn_name);

        if (!elem_type || !elem_column)
            return nullptr;
    }

    return castColumn({elem_column, elem_type, ""}, requested_column.type);
}

ColumnPtr tryGetSubcolumnFromBlock(const Block & block, const DataTypePtr & requested_column_type, const NameAndTypePair & requested_subcolumn)
{
    auto subcolumn_name = requested_subcolumn.getSubcolumnName();
    const auto * elem = block.findByName(requested_subcolumn.getNameInStorage());
    if (!elem)
    {
        /// For a nested `Map` key subcolumn (e.g. `t.m.key_a` inside `Tuple(m Map(...), ...)`),
        /// `MergeTree` may inject only the enclosing `Map` subcolumn (`t.m`) to avoid reading or
        /// converting unrelated sibling elements of `t`.
        if (auto split = trySplitMapKeyValueSubcolumn(*requested_column_type, subcolumn_name);
            split && !split->owner_subcolumn_name.empty())
        {
            auto owner_column_name = Nested::concatenateName(requested_subcolumn.getNameInStorage(), split->owner_subcolumn_name);
            if (block.has(owner_column_name))
            {
                return tryGetSubcolumnFromBlock(
                    block,
                    split->owner_type,
                    NameAndTypePair{owner_column_name, split->key_subcolumn_name, split->owner_type, requested_subcolumn.type});
            }
        }
        return nullptr;
    }

    if (auto [element_column, element_type] = tryGetTupleElement(*elem->type, *elem->column, subcolumn_name);
        element_column && elem->type->equals(*requested_column_type))
        return castColumn({element_column, element_type, ""}, requested_subcolumn.type);

    const bool types_differ = !elem->type->equals(*requested_column_type);
    const bool is_dynamic = elem->type->hasDynamicStructure() || requested_column_type->hasDynamicStructure();
    const bool is_map_key_subcolumn = isAlteredMapKeyValueSubcolumn(*elem->type, *requested_column_type, subcolumn_name);

    /// When an altered `Map` key subcolumn lives inside an enclosing container (e.g. `t.m.key_a` of
    /// `Tuple(m Map(String, Int32), bad String)` modified to `Tuple(m Map(String, Int64), bad UInt64)`),
    /// extract and cast only the enclosing `Map` (`t.m`) so unread sibling members (`t.bad`) are never cast.
    if (is_map_key_subcolumn)
    {
        if (auto split = trySplitMapKeyValueSubcolumn(*requested_column_type, subcolumn_name);
            split && !split->owner_subcolumn_name.empty())
        {
            if (auto owner_type_in_block = elem->type->tryGetSubcolumnType(split->owner_subcolumn_name))
            {
                auto owner_col = tryDecompressSubcolumn(*elem->type, *elem->column, split->owner_subcolumn_name);
                if (!owner_col)
                    owner_col = elem->type->tryGetSubcolumn(
                        split->owner_subcolumn_name, elem->column->decompress()->convertToFullColumnIfConst());
                if (owner_col)
                {
                    auto cast_owner = castColumn({owner_col->convertToFullColumnIfConst(), owner_type_in_block, ""}, split->owner_type);
                    auto elem_column = split->owner_type->tryGetSubcolumn(split->key_subcolumn_name, cast_owner);
                    auto elem_type = split->owner_type->tryGetSubcolumnType(split->key_subcolumn_name);
                    if (!elem_type || !elem_column)
                        return nullptr;
                    return castColumn({elem_column, elem_type, ""}, requested_subcolumn.type);
                }
            }
        }
    }

    /// Cast the parent to the requested type first, then extract, when the block's type lacks the subcolumn
    /// (an older type after a metadata-only `ALTER MODIFY COLUMN T -> Nullable(T)`, or a type without the
    /// serialization of the column's codec), or when the types differ and the subcolumn is dynamic or a `Map`
    /// key lookup (both key matching and missing-key defaults can change after cast). Otherwise extract it
    /// from the block directly, without casting the whole parent.
    bool block_type_has_subcolumn = elem->type->tryGetSubcolumnType(subcolumn_name) != nullptr;
    if (!block_type_has_subcolumn || (types_differ && (is_dynamic || is_map_key_subcolumn)))
    {
        auto source_column = elem->column->decompress()->convertToFullColumnIfConst();
        auto cast_column = castColumn({source_column, elem->type, ""}, requested_column_type);
        auto elem_column = requested_column_type->tryGetSubcolumn(subcolumn_name, cast_column);
        auto elem_type = requested_column_type->tryGetSubcolumnType(subcolumn_name);

        if (!elem_type || !elem_column)
            return nullptr;

        /// Dynamic subcolumn data already matches after the cast; an extra cast could alter it.
        if (is_dynamic)
            return elem_column;

        return castColumn({elem_column, elem_type, ""}, requested_subcolumn.type);
    }

    auto elem_column = tryDecompressSubcolumn(*elem->type, *elem->column, subcolumn_name);
    if (!elem_column)
        elem_column = elem->type->tryGetSubcolumn(subcolumn_name, elem->column->decompress()->convertToFullColumnIfConst());
    auto elem_type = elem->type->tryGetSubcolumnType(subcolumn_name);

    if (!elem_type || !elem_column)
        return nullptr;

    return castColumn({elem_column, elem_type, ""}, requested_subcolumn.type);
}

ColumnPtr getColumnFromBlock(const Block & block, const NameAndTypePair & requested_column)
{
    auto result_column = tryGetColumnFromBlock(block, requested_column);
    if (!result_column)
        throw Exception(ErrorCodes::NOT_FOUND_COLUMN_IN_BLOCK,
            "Not found column or subcolumn {} in block. There are only columns: {}",
                requested_column.name, block.dumpNames());

    return result_column;
}

}
