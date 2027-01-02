#include <Processors/Formats/Impl/MCAPMessageDecoder.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>
#include <Common/checkStackSize.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/NestedUtils.h>
#include <Formats/FormatSettings.h>
#include <Processors/Formats/Impl/MCAPColumns.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
}

namespace
{

/// Leaves the parsing to a cast.
class JSONMessageReader final : public IMCAPMessageReader
{
public:
    JSONMessageReader() { type = make_intrusive<DataTypeString>(); }

    bool read(std::string_view message, IColumn & to) override
    {
        const size_t first = message.find_first_not_of(" \t\n\r");
        const bool is_object = first != std::string_view::npos && message[first] == '{';
        const std::string_view text = is_object ? message : "{}";
        to.insertData(text.data(), text.size());
        return is_object;
    }
};

DataTypePtr removeArraysAndNullable(DataTypePtr type)
{
    type = removeNullable(type);
    while (const auto * array = typeid_cast<const DataTypeArray *>(type.get()))
        type = removeNullable(array->getNestedType());
    return type;
}

constexpr auto map_values = "values";

/// NULL is only a missing field. A type that is not Nullable gets its default value.
RequestedTypeCastSettings getCastSettings(const FormatSettings & format_settings)
{
    RequestedTypeCastSettings settings = getMCAPCastSettings(format_settings);
    settings.null_as_default = true;
    return settings;
}

}

bool MCAPMessageColumn::isJSON() const
{
    return path.empty() && !isTuple(removeNullable(type));
}

/// `ProtobufSerializer` reads a message with a field `null` only as a whole.
static String cutBeforeFieldNull(const String & path)
{
    const size_t pos = fmt::format(".{}.", path).find(".null.");
    return pos == String::npos ? path : path.substr(0, pos == 0 ? 0 : pos - 1);
}

MCAPFieldPaths::MCAPFieldPaths(const MCAPMessageColumns & columns)
    : is_json(std::ranges::all_of(columns, &MCAPMessageColumn::isJSON))
{
    for (const auto & column : columns)
    {
        if (column.json_paths.empty())
            add(column.path, column.type);
        for (const auto & path : column.json_paths)
            paths.push_back(cutBeforeFieldNull(path));
    }
}

void MCAPFieldPaths::add(const String & path, const DataTypePtr & type)
{
    /// A tuple needs only the fields that it names.
    const DataTypePtr value_type = removeArraysAndNullable(type);
    if (const auto * map = typeid_cast<const DataTypeMap *>(value_type.get()))
    {
        add(Nested::concatenateName(path, map_values), map->getValueType());
        return;
    }

    const auto * tuple = typeid_cast<const DataTypeTuple *>(value_type.get());
    if (!tuple || !tuple->hasExplicitNames() || tuple->getElements().empty())
    {
        paths.push_back(path);
        return;
    }

    for (size_t i = 0; i < tuple->getElements().size(); ++i)
        add(Nested::concatenateName(path, tuple->getElementNames()[i]), tuple->getElement(i));
}

MCAPFieldPaths MCAPFieldPaths::getMapValues() const
{
    /// In `JSON` the keys are a part of the paths.
    if (is_json)
        return all();

    /// Empty if the query needs only the keys.
    MCAPFieldPaths res = get(map_values);
    return res.empty() ? all() : res;
}

bool MCAPFieldPaths::areTypesFromSchema() const
{
    return is_json || std::ranges::any_of(paths, &String::empty);
}

MCAPFieldPaths MCAPFieldPaths::get(std::string_view field) const
{
    Paths res;
    for (const auto & path : paths)
    {
        if (path.empty() || path == field)
            res.emplace_back();
        else if (path.size() > field.size() && path.starts_with(field) && path[field.size()] == '.')
            res.push_back(path.substr(field.size() + 1));
    }
    return MCAPFieldPaths(std::move(res), is_json);
}

DataTypePtr MCAPFieldPaths::makeTuple(const DataTypes & types, const Names & names) const
{
    const bool needs_names = !is_json && !std::ranges::all_of(paths, &String::empty);
    if (needs_names || DataTypeTuple::hasValidElementNames(names))
        return make_intrusive<DataTypeTuple>(types, names);
    return make_intrusive<DataTypeTuple>(types);
}

MCAPMessageDecoder::MCAPMessageDecoder(
    const MCAPChannel & channel, const MCAPSchema & schema, MCAPMessageColumns columns_, const FormatSettings & format_settings)
    : columns(std::move(columns_))
    , cast_settings(getCastSettings(format_settings))
    , messages_to_json(format_settings.json.json_type_escape_dots_in_keys)
    , has_fields(!std::ranges::all_of(columns, &MCAPMessageColumn::isJSON))
{
    auto reader_or_error = createMCAPMessageReader(channel, schema, MCAPFieldPaths(columns));
    if (reader_or_error)
        reader = std::move(*reader_or_error);

    if (has_fields && (!reader || (reader->getType() && !isTuple(reader->getType()))))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The messages of the topic '{}' cannot be read into columns: {}. "
            "The setting `input_format_mcap_topic` or a condition on `topic` selects other messages",
            channel.topic, reader ? "JSON messages can be read only as the type JSON" : reader_or_error.error());

    if (reader && reader->getType())
        max_rows_to_convert = std::max<size_t>(1, format_settings.mcap.prefer_block_bytes / getMinBytesOfValue(reader->getType()));
}

void MCAPMessageDecoder::add(std::string_view message)
{
    bool is_read = reader != nullptr;
    if (reader && reader->getType())
    {
        if (!messages)
            messages = reader->createColumn();
        is_read = reader->read(message, *messages);
        if (!is_read && has_fields)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "The message is in a variant of its encoding that is not supported, such as XCDR2 of ROS 2, so it cannot be read into columns");
    }

    nulls.push_back(static_cast<UInt8>(!is_read));
    if (nulls.size() == max_rows_to_convert)
        convert();
}

Columns MCAPMessageDecoder::takeColumns()
{
    if (!nulls.empty())
        convert();

    Columns res;
    res.reserve(converted.size());
    for (auto & column : converted)
        res.push_back(std::move(column));
    converted.clear();
    return res;
}

void MCAPMessageDecoder::convert()
{
    auto value_nulls = ColumnUInt8::create();
    value_nulls->getData().swap(nulls);
    const size_t num_rows = value_nulls->size();
    const ColumnPtr values = messages ? reader->finish(std::exchange(messages, nullptr)) : nullptr;

    for (size_t i = 0; i < columns.size(); ++i)
    {
        ColumnPtr column = columns[i].isJSON()
            ? makeJSONColumn(columns[i], values, value_nulls->getPtr())
            : makeFieldColumn(columns[i], values, num_rows);
        if (i == converted.size())
            converted.push_back(IColumn::mutate(std::move(column)));
        else
            converted[i]->insertRangeFrom(*column, 0, num_rows);
    }
}

ColumnPtr MCAPMessageDecoder::makeJSONColumn(const MCAPMessageColumn & column, const ColumnPtr & values, const ColumnPtr & value_nulls) const
{
    ColumnWithTypeAndName res(values, reader ? reader->getType() : nullptr, column.name);
    if (!values)
        res = {MCAPMessagesToJSON::getType()->createColumn()->cloneResized(value_nulls->size()), MCAPMessagesToJSON::getType(), column.name};
    else if (isTuple(res.type))
        res = {messages_to_json.convert(values, res.type, reader->getFields(), value_nulls), MCAPMessagesToJSON::getType(), column.name};

    if (isNullableOrLowCardinalityNullable(column.type))
        res = {ColumnNullable::create(res.column, value_nulls), makeNullable(res.type), column.name};
    castColumnToRequestedType(res, column.type, cast_settings);
    return res.column->convertToFullColumnIfConst();
}

/// Throws if the path goes into a value that is not a message.
static void checkFieldIsMissing(const IDataType & type, const String & path)
{
    for (size_t dot = path.find('.'); dot != String::npos; dot = path.find('.', dot + 1))
    {
        const String beginning = path.substr(0, dot);
        const DataTypePtr nested = type.tryGetSubcolumnType(beginning);
        if (!nested)
            continue;

        const DataTypePtr value_type = removeArraysAndNullable(nested);
        if (!isTuple(value_type))
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "The field '{}' of the messages has the type {}, so it has no field '{}'", beginning, value_type->getName(), path.substr(dot + 1));
    }
}

ColumnPtr MCAPMessageDecoder::makeFieldColumn(const MCAPMessageColumn & column, const ColumnPtr & values, size_t num_rows) const
{
    const DataTypePtr & type = reader->getType();
    const DataTypePtr field_type = !type || column.path.empty() ? type : type->tryGetSubcolumnType(column.path);
    if (field_type)
    {
        ColumnWithTypeAndName field(column.path.empty() ? values : type->getSubcolumn(column.path, values), field_type, column.name);
        castColumnToRequestedType(field, column.type, cast_settings);
        return field.column->convertToFullColumnIfConst();
    }

    if (type)
        checkFieldIsMissing(*type, column.path);
    return column.type->createColumnConstWithDefaultValue(num_rows)->convertToFullColumnIfConst();
}

namespace
{

/// Every field is Nullable, because another recording can miss it. A nested message is not, because a Nullable tuple is read as a whole.
/// Returns null if there are no fields that a tuple can have.
DataTypePtr getInferredType(const DataTypePtr & type, const MCAPFields & fields, bool is_field, UInt64 make_columns_nullable)
{
    checkStackSize();

    const DataTypePtr nested = removeNullableOrLowCardinalityNullable(type);
    if (const auto * tuple = typeid_cast<const DataTypeTuple *>(nested.get()))
    {
        DataTypes elements;
        Names names;
        for (size_t i = 0; i < fields.size(); ++i)
        {
            if (!DataTypeTuple::hasValidElementNames({fields[i].name}))
                continue;
            if (auto element = getInferredType(tuple->getElement(i), fields[i].fields, /* is_field = */ true, make_columns_nullable))
            {
                elements.push_back(std::move(element));
                names.push_back(fields[i].name);
            }
        }
        return elements.empty() ? nullptr : make_intrusive<DataTypeTuple>(elements, names);
    }
    if (const auto * array = typeid_cast<const DataTypeArray *>(nested.get()))
    {
        const auto element = getInferredType(array->getNestedType(), fields, /* is_field = */ false, make_columns_nullable);
        return element ? make_intrusive<DataTypeArray>(element) : nullptr;
    }
    if (const auto * map = typeid_cast<const DataTypeMap *>(nested.get()))
    {
        const auto value = getInferredType(map->getValueType(), fields, /* is_field = */ false, make_columns_nullable);
        return value ? make_intrusive<DataTypeMap>(map->getKeyType(), value) : nullptr;
    }

    const bool is_nullable = make_columns_nullable == 1 || (make_columns_nullable != 0 && is_field);
    return is_nullable ? makeNullableOrLowCardinalityNullable(nested) : nested;
}

}

MCAPMessageReaderOrError createMCAPMessageReader(const MCAPChannel & channel, const MCAPSchema & schema, const MCAPFieldPaths & paths)
{
    if (channel.message_encoding == "json")
        return std::make_unique<JSONMessageReader>();
    if (channel.message_encoding == "cdr" && schema.encoding == "ros2msg")
        return createMCAPROS2MessageReader(schema, paths);
    if (channel.message_encoding == "protobuf" && schema.encoding == "protobuf")
        return createMCAPProtobufMessageReader(schema, paths);
    return std::unexpected(fmt::format(
        "the encoding '{}' with a schema in the encoding '{}' is not supported", channel.message_encoding, schema.encoding));
}

DataTypePtr tryGetMCAPMessageType(const MCAPChannel & channel, const MCAPSchema & schema, const FormatSettings & format_settings)
{
    const auto reader = createMCAPMessageReader(channel, schema, MCAPFieldPaths::all());
    if (!reader || !(*reader)->getType() || !isTuple((*reader)->getType()))
        return nullptr;
    return getInferredType(
        (*reader)->getType(), (*reader)->getFields(), /* is_field = */ true, format_settings.schema_inference_make_columns_nullable);
}

}
