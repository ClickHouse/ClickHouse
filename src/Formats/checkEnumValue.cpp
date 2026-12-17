#include <Formats/checkEnumValue.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnObject.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
#include <Common/quoteString.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/TypeTree.h>


namespace DB
{

namespace
{

/// `null_map` is a byte per row of `column`, non-zero for a row that is NULL, or nullptr when no row is NULL.
template <typename EnumType>
void checkEnumColumn(const EnumType & type, const IColumn & column, const UInt8 * null_map)
{
    using FieldType = typename EnumType::FieldType;
    const auto & data = assert_cast<const typename EnumType::ColumnType &>(column).getData();
    const size_t size = data.size();
    /// `getValues` is sorted by value.
    const auto & values = type.getValues();
    const FieldType min_value = values.front().second;
    const FieldType max_value = values.back().second;

    /// Pass A, branch-free so that it vectorizes: is any non-NULL value outside [min_value, max_value]?
    UInt8 suspicious = 0;
    if (null_map)
    {
        for (size_t i = 0; i < size; ++i)
        {
            const FieldType value = data[i];
            suspicious |= static_cast<UInt8>(!null_map[i]) & static_cast<UInt8>((value < min_value) | (value > max_value));
        }
    }
    else
    {
        for (size_t i = 0; i < size; ++i)
        {
            const FieldType value = data[i];
            suspicious |= static_cast<UInt8>((value < min_value) | (value > max_value));
        }
    }

    /// Pass B, only for an `Enum` with a gap and only when pass A found nothing: a table of the range.
    const size_t range = static_cast<size_t>(static_cast<Int64>(max_value) - static_cast<Int64>(min_value) + 1);
    if (!suspicious && range != values.size())
    {
        PaddedPODArray<UInt8> is_element(range, 0);
        for (const auto & [_, value] : values)
            is_element[static_cast<size_t>(static_cast<Int64>(value) - static_cast<Int64>(min_value))] = 1;

        if (null_map)
        {
            /// A NULL row can hold any number, so it reads the entry of `min_value`, which is an element.
            for (size_t i = 0; i < size; ++i)
            {
                const size_t index = null_map[i] ? 0 : static_cast<size_t>(static_cast<Int64>(data[i]) - static_cast<Int64>(min_value));
                suspicious |= static_cast<UInt8>(!is_element[index]);
            }
        }
        else
        {
            for (size_t i = 0; i < size; ++i)
                suspicious |= static_cast<UInt8>(!is_element[static_cast<size_t>(static_cast<Int64>(data[i]) - static_cast<Int64>(min_value))]);
        }
    }

    if (!suspicious)
        return;

    /// Pass C: find the first non-NULL value that is not an element and throw for it, as the text formats do.
    for (size_t i = 0; i < size; ++i)
    {
        if (null_map && null_map[i])
            continue;
        if (!type.hasValue(data[i]))
            (void)type.getNameForValue(data[i]); /// Throws UNKNOWN_ELEMENT_OF_ENUM.
    }
}

bool containsEnum(const IDataType & type)
{
    return anyInTypeTree(type, [](const IDataType & nested) { return isEnum(nested); });
}

void checkColumn(const IDataType & type, const IColumn & column, const UInt8 * null_map)
{
    if (!containsEnum(type))
        return;

    switch (type.getTypeId())
    {
        case TypeIndex::Enum8:
            checkEnumColumn(assert_cast<const DataTypeEnum8 &>(type), column, null_map);
            break;
        case TypeIndex::Enum16:
            checkEnumColumn(assert_cast<const DataTypeEnum16 &>(type), column, null_map);
            break;
        case TypeIndex::Nullable:
        {
            /// Under a NULL the nested column holds a default that need not be an element. A NULL of an outer
            /// `Nullable(Tuple)` or `Nullable(JSON)` hides the row as well.
            /// A column without a null map has no NULLs (`SerializationNullable` reads into one while the data has none).
            const auto & nullable = assert_cast<const ColumnNullable &>(column);
            const UInt8 * nested_null_map = null_map;
            NullMap combined_null_map;
            if (const auto * own_null_map = nullable.tryGetNullMapColumn())
            {
                const auto & own = own_null_map->getData();
                if (!null_map)
                {
                    nested_null_map = own.data();
                }
                else
                {
                    combined_null_map.resize(own.size());
                    for (size_t i = 0; i < own.size(); ++i)
                        combined_null_map[i] = own[i] | null_map[i];
                    nested_null_map = combined_null_map.data();
                }
            }
            checkColumn(*assert_cast<const DataTypeNullable &>(type).getNestedType(), nullable.getNestedColumn(), nested_null_map);
            break;
        }
        case TypeIndex::Array:
            checkColumn(*assert_cast<const DataTypeArray &>(type).getNestedType(), assert_cast<const ColumnArray &>(column).getData(), nullptr);
            break;
        case TypeIndex::Map:
            checkColumn(*assert_cast<const DataTypeMap &>(type).getNestedType(), assert_cast<const ColumnMap &>(column).getNestedColumn(), nullptr);
            break;
        case TypeIndex::Tuple:
        {
            /// The elements have the rows of the tuple, so a NULL of a `Nullable(Tuple)` applies to them.
            const auto & elements = assert_cast<const DataTypeTuple &>(type).getElements();
            const auto & tuple = assert_cast<const ColumnTuple &>(column);
            for (size_t i = 0; i < elements.size(); ++i)
                checkColumn(*elements[i], tuple.getColumn(i), null_map);
            break;
        }
        case TypeIndex::Variant:
        {
            /// A NULL of an outer `Nullable(Tuple)` or `Nullable(JSON)` is a NULL of the extracted `Variant` as well.
            const auto & variants = assert_cast<const DataTypeVariant &>(type).getVariants();
            const auto & variant = assert_cast<const ColumnVariant &>(column);
            for (size_t i = 0; i < variants.size(); ++i)
            {
                const auto local = variant.localDiscriminatorByGlobal(static_cast<ColumnVariant::Discriminator>(i));
                const auto & variant_column = variant.getVariantByLocalDiscriminator(local);
                NullMap variant_null_map;
                if (null_map && containsEnum(*variants[i]))
                {
                    variant_null_map.resize_fill(variant_column.size(), 0);
                    for (size_t row = 0; row < variant.size(); ++row)
                    {
                        if (null_map[row] && variant.localDiscriminatorAt(row) == local)
                            variant_null_map[variant.offsetAt(row)] = 1;
                    }
                }
                checkColumn(*variants[i], variant_column, variant_null_map.empty() ? nullptr : variant_null_map.data());
            }
            break;
        }
        case TypeIndex::Object:
        {
            /// The typed paths have the rows of the object, so a NULL of a `Nullable(JSON)` applies to them.
            const auto & typed_paths = assert_cast<const ColumnObject &>(column).getTypedPaths();
            for (const auto & [path, path_type] : assert_cast<const DataTypeObject &>(type).getTypedPaths())
                checkColumn(*path_type, *typed_paths.at(path), null_map);
            break;
        }
        default:
            break;
    }
}

}

void checkEnumValues(const Block & header, const Columns & columns)
{
    for (size_t i = 0; i < columns.size(); ++i)
    {
        const auto & type = *header.getByPosition(i).type;
        /// A format that parses with the serialization hints of the table (`RowBinary`) can return a sparse column.
        if (containsEnum(type))
        {
            try
            {
                checkColumn(type, *removeSpecialRepresentations(columns[i]), nullptr);
            }
            catch (Exception & e)
            {
                e.addMessage("while reading column {}", backQuote(header.getByPosition(i).name));
                throw;
            }
        }
    }
}

}
