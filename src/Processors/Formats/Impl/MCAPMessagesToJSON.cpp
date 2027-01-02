#include <Processors/Formats/Impl/MCAPMessagesToJSON.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnObject.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Common/checkStackSize.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/castColumn.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

namespace
{

ColumnPtr mergeNulls(const ColumnPtr & outer, const ColumnPtr & inner)
{
    if (!outer || !inner)
        return outer ? outer : inner;

    const auto & outer_data = assert_cast<const ColumnUInt8 &>(*outer).getData();
    const auto & inner_data = assert_cast<const ColumnUInt8 &>(*inner).getData();
    auto res = ColumnUInt8::create(outer_data.size());
    for (size_t i = 0; i < outer_data.size(); ++i)
        res->getData()[i] = outer_data[i] | inner_data[i];
    return res;
}

ColumnPtr makeDynamic(const DataTypeObject & object_type, const DataTypePtr & type, ColumnPtr values, const ColumnPtr & nulls)
{
    const size_t num_rows = values->size();
    const auto variant_type = make_intrusive<DataTypeVariant>(DataTypes{type, ColumnDynamic::getSharedVariantDataType()});
    const auto discriminator = *variant_type->tryGetVariantDiscriminator(type->getName());

    auto discriminators = ColumnVariant::ColumnDiscriminators::create(num_rows, discriminator);
    auto offsets = ColumnVariant::ColumnOffsets::create(num_rows);
    IColumn::Filter is_present(num_rows, 1);
    size_t num_present = 0;
    for (size_t i = 0; i < num_rows; ++i)
    {
        offsets->getData()[i] = num_present;
        if (nulls && nulls->getBool(i))
        {
            discriminators->getData()[i] = ColumnVariant::NULL_DISCRIMINATOR;
            is_present[i] = 0;
        }
        num_present += is_present[i];
    }
    if (num_present != num_rows)
        values = values->filter(is_present, num_present);

    Columns variants(2);
    variants[discriminator] = std::move(values);
    variants[1 - discriminator] = ColumnDynamic::getSharedVariantDataType()->createColumn();

    const size_t max_types = object_type.getMaxDynamicTypes();
    const size_t max_types_of_values = std::max<size_t>(max_types, 1);
    ColumnPtr res = ColumnDynamic::create(
        ColumnVariant::create(std::move(discriminators), std::move(offsets), variants), variant_type, max_types_of_values, max_types_of_values);
    if (max_types != 0)
        return res;

    auto without_types = ColumnDynamic::create(0);
    without_types->insertRangeFrom(*res, 0, num_rows);
    return without_types;
}

}

const DataTypePtr & MCAPMessagesToJSON::getType()
{
    static const DataTypePtr type = DataTypeFactory::instance().get("JSON");
    return type;
}

MutableColumnPtr MCAPMessagesToJSON::convert(
    const ColumnPtr & messages, const DataTypePtr & type, const MCAPFields & message_fields, const ColumnPtr & nulls) const
{
    const auto & object_type = assert_cast<const DataTypeObject &>(*getType());
    Fields fields;
    addMessage(object_type, "", type, message_fields, messages, nulls, fields);
    return makeObjects(object_type, std::move(fields), messages->size());
}

void MCAPMessagesToJSON::addMessage(
    const DataTypeObject & object_type, const String & prefix, const DataTypePtr & type, const MCAPFields & message_fields,
    const ColumnPtr & column, const ColumnPtr & nulls, Fields & fields) const
{
    const auto & element_types = assert_cast<const DataTypeTuple &>(*type).getElements();
    const auto & elements = assert_cast<const ColumnTuple &>(*column);
    for (size_t i = 0; i < element_types.size(); ++i)
        addValue(
            object_type, prefix + message_fields[i].name, element_types[i], message_fields[i].fields,
            elements.getColumnPtr(i), nulls, fields);
}

void MCAPMessagesToJSON::addValue(
    const DataTypeObject & object_type, const String & path, DataTypePtr type, const MCAPFields & message_fields,
    ColumnPtr column, ColumnPtr nulls, Fields & fields) const
{
    checkStackSize();

    if (type->lowCardinality())
    {
        column = column->convertToFullColumnIfLowCardinality();
        type = removeLowCardinality(type);
    }
    if (const auto * nullable = typeid_cast<const ColumnNullable *>(column.get()))
    {
        nulls = mergeNulls(nulls, nullable->tryGetNullMapColumnPtr());
        column = nullable->getNestedColumnPtr();
        type = removeNullable(type);
    }

    if (isTuple(type))
    {
        addMessage(object_type, path + ".", type, message_fields, column, nulls, fields);
        return;
    }
    if (typeid_cast<const DataTypeMap *>(type.get()))
    {
        addMap(object_type, path, type, message_fields, column, fields);
        return;
    }

    if (const auto * array_type = typeid_cast<const DataTypeArray *>(type.get()))
    {
        const auto & array = assert_cast<const ColumnArray &>(*column);
        const DataTypePtr & element_type = array_type->getNestedType();
        if (isTuple(element_type))
        {
            const DataTypePtr nested_type = object_type.getTypeOfNestedObjects();
            const auto & nested_object_type = assert_cast<const DataTypeObject &>(*nested_type);
            Fields element_fields;
            addMessage(nested_object_type, "", element_type, message_fields, array.getDataPtr(), nullptr, element_fields);
            column = ColumnArray::create(makeObjects(nested_object_type, std::move(element_fields), array.getData().size()), array.getOffsetsPtr());
            type = make_intrusive<DataTypeArray>(nested_type);
        }
        else if (element_type->lowCardinality())
        {
            column = ColumnArray::create(array.getData().convertToFullColumnIfLowCardinality(), array.getOffsetsPtr());
            type = make_intrusive<DataTypeArray>(removeLowCardinality(element_type));
        }
    }

    /// All NULL is the same as no path.
    if (nulls && std::ranges::all_of(assert_cast<const ColumnUInt8 &>(*nulls).getData(), [](UInt8 is_null) { return is_null != 0; }))
        return;
    fields.values.emplace_back(path, makeDynamic(object_type, type, column, nulls));
}

void MCAPMessagesToJSON::addMap(
    const DataTypeObject & object_type, const String & path, const DataTypePtr & type, const MCAPFields & message_fields,
    const ColumnPtr & column, Fields & fields) const
{
    static const DataTypePtr key_type = make_intrusive<DataTypeString>();

    const auto & map_type = assert_cast<const DataTypeMap &>(*type);
    const auto & map = assert_cast<const ColumnMap &>(*column);
    const auto & entries = map.getNestedData();

    Map res;
    res.path = path;
    res.keys = castColumn({entries.getColumnPtr(0), map_type.getKeyType(), {}}, key_type);
    res.offsets = map.getNestedColumn().getOffsetsPtr();
    if (escape_dots_in_keys)
    {
        auto keys = ColumnString::create();
        for (size_t i = 0; i < res.keys->size(); ++i)
        {
            String key;
            escapeDotInJSONKey(key, res.keys->getDataAt(i));
            keys->insertData(key.data(), key.size());
        }
        res.keys = std::move(keys);
    }
    addValue(object_type, "", map_type.getValueType(), message_fields, entries.getColumnPtr(1), nullptr, res.values);
    fields.maps.push_back(std::move(res));
}

void MCAPMessagesToJSON::addMapValues(const Map & map, const String & prefix, size_t row, PathValues & values)
{
    checkStackSize();

    const String key_prefix = prefix + map.path + ".";
    const auto & offsets = assert_cast<const ColumnArray::ColumnOffsets &>(*map.offsets).getData();
    for (size_t i = offsets[static_cast<ssize_t>(row) - 1]; i < offsets[row]; ++i)
    {
        const String key_path = key_prefix + String(map.keys->getDataAt(i));
        for (const auto & [value_path, column] : map.values.values)
            values.push_back({key_path + value_path, assert_cast<const ColumnDynamic *>(column.get()), i});
        for (const auto & nested_map : map.values.maps)
            addMapValues(nested_map, key_path, i, values);
    }
}

MutableColumnPtr MCAPMessagesToJSON::makeObjects(const DataTypeObject & object_type, Fields fields, size_t num_rows)
{
    MutableColumnPtr res = object_type.createColumn();
    auto & object = assert_cast<ColumnObject &>(*res);

    size_t num_paths = 0;
    for (; num_paths < fields.values.size() && object.canAddNewDynamicPath(); ++num_paths)
    {
        auto & [path, column] = fields.values[num_paths];
        object.addNewDynamicPath(path, IColumn::mutate(std::move(column)));
    }
    if (num_paths == fields.values.size() && fields.maps.empty())
    {
        object.getSharedDataColumn().insertManyDefaults(num_rows);
        return res;
    }

    /// The keys of maps differ between rows, so they and the paths over the limit are filled by rows.
    const auto [shared_paths, shared_values] = object.getSharedDataPathsAndValues();
    auto & shared_offsets = object.getSharedDataOffsets();
    PathValues values;
    for (size_t row = 0; row < num_rows; ++row)
    {
        values.clear();
        for (size_t i = num_paths; i < fields.values.size(); ++i)
            values.push_back({fields.values[i].first, assert_cast<const ColumnDynamic *>(fields.values[i].second.get()), row});
        for (const auto & map : fields.maps)
            addMapValues(map, "", row, values);

        std::ranges::sort(values, {}, &PathValue::path);
        if (const auto repeated = std::ranges::adjacent_find(values, {}, &PathValue::path); repeated != values.end())
            throw Exception(ErrorCodes::INCORRECT_DATA, "A message has two values for the path '{}' of the type JSON", repeated->path);

        for (const auto & value : values)
        {
            if (value.column->isNullAt(value.row))
                continue;

            const auto & paths = object.getDynamicPathsPtrs();
            const auto found = paths.find(value.path);
            auto * column = found != paths.end() ? found->second : object.tryToAddNewDynamicPath(value.path);
            if (!column)
            {
                ColumnObject::serializePathAndValueIntoSharedData(shared_paths, shared_values, value.path, *value.column, value.row);
                continue;
            }
            if (column->size() > row)
                throw Exception(ErrorCodes::INCORRECT_DATA, "A message has two values for the path '{}' of the type JSON", value.path);
            column->insertManyDefaults(row - column->size());
            column->insertFrom(*value.column, value.row);
        }
        shared_offsets.push_back(shared_paths->size());
    }

    for (const auto & [_, column] : object.getDynamicPathsPtrs())
        column->insertManyDefaults(num_rows - column->size());
    return res;
}

}
