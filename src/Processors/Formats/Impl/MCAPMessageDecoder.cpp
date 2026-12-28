#include <Processors/Formats/Impl/MCAPMessageDecoder.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Common/checkStackSize.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/NestedUtils.h>
#include <Formats/FormatSettings.h>
#include <IO/WriteBufferFromVector.h>
#include <IO/WriteHelpers.h>
#include <Processors/Formats/Impl/MCAPColumns.h>

#include <algorithm>
#include <utility>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
}

MCAPFieldPaths::MCAPFieldPaths(const MCAPMessageColumns & columns)
{
    for (const auto & column : columns)
        add(column.path, column.type);
}

void MCAPFieldPaths::add(const String & path, const DataTypePtr & type)
{
    /// Only the fields that the type names are needed.
    DataTypePtr nested = removeNullable(type);
    while (const auto * array = typeid_cast<const DataTypeArray *>(nested.get()))
        nested = removeNullable(array->getNestedType());

    const auto * tuple = typeid_cast<const DataTypeTuple *>(nested.get());
    if (!tuple || !tuple->hasExplicitNames() || tuple->getElements().empty())
    {
        paths.push_back(path);
        return;
    }

    for (size_t i = 0; i < tuple->getElements().size(); ++i)
        add(Nested::concatenateName(path, tuple->getElementNames()[i]), tuple->getElement(i));
}

bool MCAPFieldPaths::isWhole() const
{
    return std::ranges::any_of(paths, [](const auto & path) { return path.empty(); });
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
    return MCAPFieldPaths(std::move(res));
}

MCAPMessageDecoder::MCAPMessageDecoder(
    const MCAPChannel & channel, const MCAPSchema & schema, MCAPMessageColumns columns_, const FormatSettings & format_settings)
    : columns(std::move(columns_))
    , cast_settings(getMCAPCastSettings(format_settings))
    , reader(createMCAPMessageReader(channel, schema, MCAPFieldPaths(columns)))
    , is_json_text(channel.message_encoding == "json")
    , json(ColumnString::create())
    , omitted_paths(ColumnArray::create(ColumnString::create()))
{
    for (const auto & column : columns)
        (column.kind == MCAPMessageColumn::Kind::Field ? has_fields : has_json) = true;
    /// The NULLs are only the fields that a message does not have, and they are the default values of other types.
    cast_settings.null_as_default = true;

    if (!reader && has_fields)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Messages in the encoding '{}' with a schema in the encoding '{}' cannot be read into columns, only as the type JSON. "
            "The setting `input_format_mcap_topic` or a condition on `topic` selects other messages",
            channel.message_encoding, schema.encoding);
    if (reader && reader->getType() && has_json)
        json_writer.emplace(reader->getType(), reader->getBinaryFields());
}

void MCAPMessageDecoder::add(std::string_view message)
{
    ++num_messages;
    if (!reader)
    {
        addText(message);
        return;
    }

    bool is_read = true;
    if (reader->getType())
    {
        if (!messages)
            messages = reader->createColumn();
        is_read = reader->read(message, *messages);
        if (!is_read)
        {
            if (has_fields)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "The message is in a variant of its encoding that is not supported, such as XCDR2 of ROS 2, so it cannot be read into columns");
            messages->insertDefault();
        }
    }
    if (!has_json)
        return;

    null_map.push_back(static_cast<UInt8>(!is_read));
    /// The columns of all the fields of a type can take much more memory than the messages, so they have only a few of them.
    static constexpr size_t max_messages_before_json = 64;
    if (messages && !has_fields && messages->size() == max_messages_before_json)
        writeJSON(reader->finish(std::exchange(messages, nullptr)));
}

/// Takes a JSON message as it is. A message that is not an object or is not supported is NULL.
void MCAPMessageDecoder::addText(std::string_view message)
{
    const size_t first = message.find_first_not_of(" \t\n\r");
    const bool is_object = is_json_text && first != std::string_view::npos && message[first] == '{';
    const std::string_view text = is_object ? message : "{}";
    json->insertData(text.data(), text.size());
    null_map.push_back(static_cast<UInt8>(!is_object));
    omitted_paths->insertDefault();
}

void MCAPMessageDecoder::writeJSON(const ColumnPtr & finished)
{
    auto & text = assert_cast<ColumnString &>(*json);
    auto & paths = assert_cast<ColumnArray &>(*omitted_paths);
    const size_t num_written = text.size();
    const size_t old_size = text.getChars().size();
    WriteBufferFromVector<ColumnString::Chars> out(text.getChars(), AppendModeTag());
    MCAPJSONWriter::OmittedPaths omitted;
    for (size_t i = num_written; i < null_map.size(); ++i)
    {
        omitted.clear();
        /// It is the value of a NULL for the types that have none.
        if (null_map[i] || !finished)
            writeCString("{}", out);
        else
            json_writer->write(*finished, i - num_written, out, omitted);
        text.getOffsets().push_back(old_size + out.count());

        for (const auto & path : omitted)
            assert_cast<ColumnString &>(paths.getData()).insertData(path.data(), path.size());
        paths.getOffsets().push_back(paths.getData().size());
    }
    out.finalize();
}

Columns MCAPMessageDecoder::takeColumns()
{
    const ColumnPtr finished = messages ? reader->finish(std::exchange(messages, nullptr)) : nullptr;
    if (has_json)
        writeJSON(finished);

    /// They are taken also if the query needs only one of them, because the next call starts with empty ones.
    auto nulls = ColumnUInt8::create();
    nulls->getData().swap(null_map);
    const ColumnPtr texts = ColumnNullable::create(std::exchange(json, ColumnString::create()), std::move(nulls));
    const ColumnPtr paths = std::exchange(omitted_paths, ColumnArray::create(ColumnString::create()));

    Columns res;
    res.reserve(columns.size());
    for (const auto & column : columns)
    {
        switch (column.kind)
        {
            case MCAPMessageColumn::Kind::Field:
                res.push_back(makeFieldColumn(column, finished));
                break;
            case MCAPMessageColumn::Kind::JSON:
                res.push_back(texts);
                break;
            case MCAPMessageColumn::Kind::OmittedPaths:
                res.push_back(paths);
                break;
        }
    }
    num_messages = 0;
    return res;
}

/// Only a field that the schema does not have is missing. A value that is not a message has no fields.
static void checkFieldIsMissing(const IDataType & type, const String & path)
{
    for (size_t dot = path.find('.'); dot != String::npos; dot = path.find('.', dot + 1))
    {
        const String beginning = path.substr(0, dot);
        DataTypePtr nested = type.tryGetSubcolumnType(beginning);
        if (!nested)
            continue;

        nested = removeNullable(nested);
        while (const auto * array = typeid_cast<const DataTypeArray *>(nested.get()))
            nested = removeNullable(array->getNestedType());
        if (!isTuple(nested))
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "The field '{}' of the messages has the type {}, so it has no field '{}'", beginning, nested->getName(), path.substr(dot + 1));
    }
}

ColumnPtr MCAPMessageDecoder::makeFieldColumn(const MCAPMessageColumn & column, const ColumnPtr & finished) const
{
    const DataTypePtr & type = reader->getType();
    const DataTypePtr field_type = !type || column.path.empty() ? type : type->tryGetSubcolumnType(column.path);
    if (finished && field_type)
    {
        ColumnWithTypeAndName field(column.path.empty() ? finished : type->getSubcolumn(column.path, finished), field_type, column.name);
        castColumnToRequestedType(field, column.type, cast_settings);
        return field.column->convertToFullColumnIfConst();
    }

    if (type)
        checkFieldIsMissing(*type, column.path);
    return column.type->createColumnConstWithDefaultValue(num_messages)->convertToFullColumnIfConst();
}

namespace
{

/// Applies `schema_inference_make_columns_nullable`. A tuple that can be left out gets Nullable fields and is not Nullable itself,
/// because ClickHouse reads a field of a Nullable tuple only together with the other fields.
DataTypePtr getInferredType(DataTypePtr type, bool can_be_missing, UInt64 make_columns_nullable)
{
    checkStackSize();

    can_be_missing |= isNullableOrLowCardinalityNullable(type);
    type = removeNullableOrLowCardinalityNullable(type);

    if (const auto * tuple = typeid_cast<const DataTypeTuple *>(type.get()))
    {
        DataTypes elements;
        elements.reserve(tuple->getElements().size());
        for (const auto & element : tuple->getElements())
            elements.push_back(getInferredType(element, can_be_missing, make_columns_nullable));
        return make_intrusive<DataTypeTuple>(std::move(elements), tuple->getElementNames());
    }
    if (const auto * array = typeid_cast<const DataTypeArray *>(type.get()))
        return make_intrusive<DataTypeArray>(getInferredType(array->getNestedType(), false, make_columns_nullable));
    if (const auto * map = typeid_cast<const DataTypeMap *>(type.get()))
        return make_intrusive<DataTypeMap>(map->getKeyType(), getInferredType(map->getValueType(), false, make_columns_nullable));

    if (make_columns_nullable == 1 || (make_columns_nullable != 0 && can_be_missing))
        return makeNullableOrLowCardinalityNullable(type);
    return type;
}

}

MCAPMessageReaderPtr createMCAPMessageReader(const MCAPChannel & channel, const MCAPSchema & schema, const MCAPFieldPaths & paths)
{
    if (channel.message_encoding == "cdr" && schema.encoding == "ros2msg")
        return createMCAPROS2MessageReader(schema, paths);
    if (channel.message_encoding == "protobuf" && schema.encoding == "protobuf")
        return createMCAPProtobufMessageReader(schema, paths);
    return nullptr;
}

DataTypePtr getMCAPMessageType(const MCAPChannel & channel, const MCAPSchema & schema, const FormatSettings & format_settings)
{
    const auto reader = createMCAPMessageReader(channel, schema, MCAPFieldPaths::all());
    if (!reader || !reader->getType())
        return nullptr;
    return getInferredType(reader->getType(), false, format_settings.schema_inference_make_columns_nullable);
}

}
