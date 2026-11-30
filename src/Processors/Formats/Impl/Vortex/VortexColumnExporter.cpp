#include <Processors/Formats/Impl/Vortex/VortexColumnExporter.h>

#if USE_VORTEX

#include <Columns/ColumnArray.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnTuple.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <Processors/Formats/Impl/Vortex/VortexFFIHelpers.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>

#include <vortex_ffi.h>

namespace DB::ErrorCodes
{
    extern const int INCORRECT_DATA;
}

namespace DB::Vortex
{
namespace
{

using namespace ArrowIPC;

/// Makes sure that the exporter writes the values of the type of the column that receives them. The column type
/// comes from the Arrow schema and the values from the Vortex type, so the two must agree. The exporter reports
/// timestamps with no time zone, because the time zone does not change the stored values.
void checkWrittenType(const FFI_VortexColumnView & view, const DataTypePtr & type, const String & path)
{
    if (!view.clickhouse_type)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Vortex writes no values into the {} column '{}'", type->getName(), path);

    DataTypePtr expected = type;
    if (const auto * date_time = typeid_cast<const DataTypeDateTime64 *>(type.get()))
        expected = std::make_shared<DataTypeDateTime64>(date_time->getScale());

    const auto written = DataTypeFactory::instance().get(view.clickhouse_type);
    if (!written->equals(*expected))
        throw Exception(
            ErrorCodes::INCORRECT_DATA, "Vortex writes {} values into the {} column '{}'", written->getName(), type->getName(), path);
}

struct ColumnExporter
{
    const FormatSettings & settings;
    const UnorderedMapWithMemoryTracking<String, DataTypePtr> & requested_types;

    ColumnPtr read(
        const FFI_VortexColumnView & view,
        const ArrowField & field,
        const DataTypePtr & parent_hint,
        const String & path,
        size_t list_depth,
        const NullMap * parent_nulls) const
    {
        /// A full column rather than a constant, as the parent columns and `buildChunk` need.
        if (field.type.kind == TypeKind::Null)
        {
            auto nulls = fieldToCHType(field, settings, true, true)->createColumn();
            nulls->insertManyDefaults(view.rows);
            return nulls;
        }

        if (view.num_children != field.type.children.size())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected number of Vortex child columns for '{}'", path);

        const auto hint = resolveHint(parent_hint, path, list_depth, &requested_types);
        const bool is_array
            = field.type.kind == TypeKind::List || field.type.kind == TypeKind::FixedSizeList || field.type.kind == TypeKind::Map;
        auto null_map = field.nullable && !is_array ? ColumnUInt8::create(view.rows) : nullptr;
        NullMap combined;
        auto invisibleRows = [&]() -> const NullMap *
        {
            return null_map ? unionNullMaps(null_map->getData(), parent_nulls, combined) : parent_nulls;
        };
        auto write = [&](std::span<UInt8> values, std::span<UInt64> offsets)
        {
            char * error = nullptr;
            if (vortex_ffi_column_write(
                    view,
                    reinterpret_cast<uint8_t *>(values.data()),
                    values.size(),
                    offsets.data(),
                    offsets.size(),
                    null_map ? reinterpret_cast<uint8_t *>(null_map->getData().data()) : nullptr,
                    null_map ? view.rows : 0,
                    &error))
                throwVortexError(error, {});
        };
        auto readChild = [&](size_t i, const DataTypePtr & child_hint, const String & child_path, size_t depth, const NullMap * nulls)
        {
            return read(vortex_ffi_column_child(view, i), field.type.children[i], child_hint, child_path, depth, nulls);
        };

        ColumnPtr column;
        switch (field.type.kind)
        {
            case TypeKind::List:
            case TypeKind::FixedSizeList:
            case TypeKind::Map:
            {
                auto ends = ColumnUInt64::create(view.rows);
                write({}, ends->getData());
                /// The exporter already removed the element ranges of null lists and null parents.
                const bool is_map = field.type.kind == TypeKind::Map;
                auto child = readChild(0, is_map ? mapEntriesHint(hint) : arrayElementHint(hint), path, list_depth + 1, nullptr);
                column = ColumnArray::create(child, std::move(ends));
                if (is_map)
                    column = ColumnMap::create(std::move(column));
                break;
            }
            case TypeKind::Struct:
            {
                write({}, {});
                const auto * invisible = invisibleRows();
                const auto hints = structFieldHints(hint, field.type, settings.arrow.case_insensitive_column_matching);
                Columns children;
                children.reserve(view.num_children);
                for (size_t i = 0; i < view.num_children; ++i)
                    children.push_back(readChild(i, hints[i], structFieldPath(path, field.type, i), list_depth, invisible));
                column = children.empty() ? ColumnTuple::create(view.rows) : ColumnTuple::create(children);
                break;
            }
            case TypeKind::BinaryView:
            case TypeKind::Utf8View:
            {
                checkWrittenType(view, std::make_shared<DataTypeString>(), path);

                auto strings = ColumnString::create();
                strings->getOffsets().resize(view.rows);
                strings->getChars().resize(view.value_bytes);
                write(strings->getChars(), strings->getOffsets());
                /// The strings are the raw bytes of the type only if every visible value of the split has its width, so
                /// that the result does not depend on how the split is cut into blocks.
                const auto raw_hint = stripHint(hint);
                const size_t raw_width = raw_hint ? rawByteWidth(WhichDataType(raw_hint)) : 0;
                if (raw_width && vortex_ffi_column_values_have_width(view, raw_width))
                    column = reinterpretStringLeaf(*strings, invisibleRows(), raw_hint);
                if (!column)
                    column = std::move(strings);
                break;
            }
            default:
            {
                const auto type = fieldToCHType(field, settings, false, true);
                checkWrittenType(view, type, path);

                auto fixed = type->createColumn();
                auto data = fixed->insertRawUninitialized(view.rows);
                write({reinterpret_cast<UInt8 *>(data.data()), data.size()}, {});
                if (field.type.kind == TypeKind::Date && field.type.unit == flatbuf::DateUnit_DAY)
                {
                    const auto stripped = stripHint(hint);
                    if (!stripped || !(isNumber(stripped) || isDecimal(stripped)))
                    {
                        auto & days = assert_cast<ColumnInt32 &>(*fixed).getData();
                        readDate32Values(days, days, stripped, settings, invisibleRows());
                    }
                }
                column = std::move(fixed);
                break;
            }
        }

        if (null_map && wrapsInNullable(field, *column, hint, settings))
            column = ColumnNullable::create(column, std::move(null_map));
        return column;
    }
};

}

ArrowIPC::RecordBatchDecoder::DecodedColumns exportVortexColumns(
    const FFI_VortexColumnView & root,
    const ArrowIPC::ArrowSchema & schema,
    const FormatSettings & settings,
    const UnorderedMapWithMemoryTracking<String, DataTypePtr> & requested_types)
{
    if (root.num_children != schema.fields.size())
        throw Exception(
            ErrorCodes::INCORRECT_DATA, "Vortex scan returned {} columns, expected {}", root.num_children, schema.fields.size());

    const ColumnExporter exporter{settings, requested_types};
    ArrowIPC::RecordBatchDecoder::DecodedColumns columns;
    columns.reserve(root.num_children);
    for (size_t i = 0; i < root.num_children; ++i)
    {
        const auto child = vortex_ffi_column_child(root, i);
        const auto & field = schema.fields[i];
        if (child.rows != root.rows)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Vortex column '{}' has {} rows, expected {}", field.name, child.rows, root.rows);
        auto column = exporter.read(child, field, nullptr, field.name, 0, nullptr);
        auto type = ArrowIPC::matchColumnNullability(
            ArrowIPC::fieldToCHType(field, settings, ArrowIPC::isNullableField(field), true), column);
        columns.emplace_back(field.name, std::move(type), std::move(column), &field);
    }
    return columns;
}

}

#endif
