#include <Processors/Formats/Impl/MCAPMessageDecoder.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/JSONParsers/DummyJSONParser.h>
#include <Common/JSONParsers/RapidJSONParser.h>
#include <Common/JSONParsers/SimdJSONParser.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/checkStackSize.h>
#include <Common/quoteString.h>
#include <Core/Names.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <Formats/FormatSettings.h>
#include <Formats/JSONExtractTree.h>
#include <IO/WriteBuffer.h>
#include <Interpreters/Context.h>
#include <base/find_symbols.h>

#include <algorithm>

#include <boost/algorithm/string/replace.hpp>

#include "config.h"

namespace DB
{

namespace Setting
{
    extern const SettingsBool allow_simdjson;
}

namespace ErrorCodes
{
    extern const int DUPLICATE_COLUMN;
    extern const int INCORRECT_DATA;
}

namespace
{

class MCAPJSONMessageDecoder final : public IMCAPMessageDecoder
{
public:
    bool decode(std::string_view data, WriteBuffer & out, MCAPOmittedPaths *) override
    {
        const char * begin = data.data();
        const char * end = begin + data.size();
        const char * first = find_first_not_symbols<' ', '\t', '\n', '\r'>(begin, end);
        if (first == end || *first != '{')
            return false;

        out.write(begin, data.size());
        return true;
    }
};

/// Inserts JSON values into a column of one type. The elements of named tuples are found by their names at any level,
/// and the ones that an object does not have get the default values.
template <typename Parser>
class JSONValueReader
{
public:
    using Element = typename Parser::Element;

    explicit JSONValueReader(DataTypePtr type_)
        : type(std::move(type_))
        , is_nullable(type->isNullable())
    {
        const DataTypePtr nested = removeNullable(type);
        if (const auto * tuple = typeid_cast<const DataTypeTuple *>(nested.get()); tuple && tuple->hasExplicitNames())
        {
            names = tuple->getElementNames();
            for (const auto & element_type : tuple->getElements())
                readers.emplace_back(element_type);
        }
        else if (const auto * array = typeid_cast<const DataTypeArray *>(nested.get()))
        {
            readers.emplace_back(array->getNestedType());
        }
        else
            node = buildJSONExtractTree<Parser>(type, "MCAP");
    }

    void insert(const Element & element, IColumn & to, const FormatSettings & format_settings) const
    {
        if (node)
        {
            String error;
            if (!node->insertResultToColumn(to, element, {}, format_settings, error))
                throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot read a JSON value as the type {}{}{}", type->getName(), error.empty() ? "" : ": ", error);
            return;
        }

        if (element.isNull() && (is_nullable || format_settings.null_as_default))
        {
            insertDefault(to);
            return;
        }

        if (is_nullable)
        {
            auto & nullable = assert_cast<ColumnNullable &>(to);
            insertNested(element, nullable.getNestedColumn(), format_settings);
            nullable.getNullMapData().push_back(static_cast<UInt8>(0));
        }
        else
            insertNested(element, to, format_settings);
    }

    void insertDefault(IColumn & to) const { type->insertDefaultInto(to); }

private:
    const DataTypePtr type;
    const bool is_nullable;
    /// The names of the elements of a tuple. Empty for other types.
    Names names;
    /// Of the elements of a tuple, or one for the elements of an array.
    VectorWithMemoryTracking<JSONValueReader> readers;
    /// For the types that are neither named tuples nor arrays.
    std::unique_ptr<JSONExtractTreeNode<Parser>> node;

    void insertNested(const Element & element, IColumn & to, const FormatSettings & format_settings) const
    {
        checkStackSize();

        if (names.empty())
        {
            if (!element.isArray())
                throwWrongType("an array");

            auto & array = assert_cast<ColumnArray &>(to);
            for (const auto & value : element.getArray())
                readers.front().insert(value, array.getData(), format_settings);
            array.getOffsets().push_back(array.getData().size());
            return;
        }

        if (!element.isObject())
            throwWrongType("an object");

        const auto object = element.getObject();
        auto & tuple = assert_cast<ColumnTuple &>(to);
        for (size_t i = 0; i < names.size(); ++i)
        {
            Element value;
            if (object.find(names[i], value))
                readers[i].insert(value, tuple.getColumn(i), format_settings);
            else
                readers[i].insertDefault(tuple.getColumn(i));
        }
    }

    [[noreturn]] void throwWrongType(std::string_view expected) const
    {
        throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot read a JSON value as the type {}: it is not {}", type->getName(), expected);
    }
};

template <typename Parser>
class MCAPJSONTypedMessageDecoder final : public IMCAPTypedMessageDecoder
{
public:
    using Element = typename Parser::Element;

    MCAPJSONTypedMessageDecoder(const MCAPMessageColumns & columns_, const FormatSettings & format_settings_)
        : format_settings(format_settings_)
    {
        for (const auto & column : columns_)
            columns.emplace_back(column);
    }

    void add(std::string_view data) override
    {
        Element message;
        if (!parser.parse(data, message) || !message.isObject())
            throw Exception(ErrorCodes::INCORRECT_DATA, "The message is not a JSON object, and only an object can be read into columns");

        for (auto & column : columns)
        {
            try
            {
                insert(message, column.path, column, 0, *column.values);
            }
            catch (Exception & e)
            {
                e.addMessage("while reading the column {}", backQuote(column.name));
                throw;
            }
        }
    }

    Columns takeColumns() override
    {
        Columns res;
        res.reserve(columns.size());
        for (auto & column : columns)
        {
            res.push_back(std::move(column.values));
            column.values = column.type->createColumn();
        }
        return res;
    }

private:
    struct Column
    {
        explicit Column(const MCAPMessageColumn & column)
            : name(column.name)
            , path(column.path)
            , type(column.type)
            , values(type->createColumn())
        {
            DataTypePtr nested = type;
            readers.emplace_back(nested);
            while (const auto * array = typeid_cast<const DataTypeArray *>(nested.get()))
            {
                nested = array->getNestedType();
                readers.emplace_back(nested);
            }
        }

        String name;
        String path;
        DataTypePtr type;
        MutableColumnPtr values;
        /// For the type of the column, for the type of the elements of the array that it is, and so on. A field of the elements
        /// of an array is an array, and then a value of the field has the type of its elements.
        VectorWithMemoryTracking<JSONValueReader<Parser>> readers;
    };

    const FormatSettings & format_settings;
    Parser parser;
    VectorWithMemoryTracking<Column> columns;

    enum class FieldStatus : UInt8
    {
        Missing,
        /// The value before the field is not an object.
        WrongType,
        Found,
    };

    void insert(Element element, std::string_view path, const Column & column, size_t num_arrays, IColumn & to) const
    {
        const bool can_be_array = num_arrays + 1 < column.readers.size();
        switch (find(element, path, can_be_array))
        {
            case FieldStatus::Missing:
                column.readers[num_arrays].insertDefault(to);
                return;
            case FieldStatus::WrongType:
                throw Exception(ErrorCodes::INCORRECT_DATA, "The value before the field '{}' is not an object", path);
            case FieldStatus::Found:
                break;
        }

        if (path.empty())
        {
            column.readers[num_arrays].insert(element, to, format_settings);
            return;
        }

        auto & array = assert_cast<ColumnArray &>(to);
        for (const auto & value : element.getArray())
            insert(value, path, column, num_arrays + 1, array.getData());
        array.getOffsets().push_back(array.getData().size());
    }

    /// Goes from `element` to the field `path`, or to the array whose elements have the rest of the path.
    static FieldStatus find(Element & element, std::string_view & path, bool can_be_array)
    {
        if (path.empty() || (can_be_array && element.isArray()))
            return FieldStatus::Found;
        if (!element.isObject())
            return element.isNull() ? FieldStatus::Missing : FieldStatus::WrongType;

        const auto object = element.getObject();
        const std::string_view full_path = path;
        if (!full_path.contains('.'))
        {
            path = {};
            return object.find(full_path, element) ? FieldStatus::Found : FieldStatus::Missing;
        }

        /// The name of a field can also have dots, so each beginning of the path can be a name.
        auto status = FieldStatus::Missing;
        size_t found_name_size = 0;
        for (const auto & [name, value] : object)
        {
            const bool is_whole_path = name.size() == full_path.size();
            const bool is_beginning = name.size() + 1 < full_path.size() && full_path[name.size()] == '.';
            if ((!is_whole_path && !is_beginning) || !full_path.starts_with(name))
                continue;

            Element field = value;
            std::string_view rest = is_whole_path ? std::string_view() : full_path.substr(name.size() + 1);
            const auto field_status = find(field, rest, can_be_array);
            if (field_status == FieldStatus::Found && status == FieldStatus::Found)
            {
                /// The first field with a name is taken, as in the whole message.
                if (name.size() == found_name_size)
                    continue;
                throwMultipleFields(full_path);
            }

            status = std::max(status, field_status);
            if (field_status == FieldStatus::Found)
            {
                element = field;
                path = rest;
                found_name_size = name.size();
            }
        }
        return status;
    }

    [[noreturn]] static void throwMultipleFields(std::string_view path)
    {
        throw Exception(ErrorCodes::DUPLICATE_COLUMN,
            "The message has multiple fields with the path '{}'. Note that a field of an object is addressed by its flattened path, "
            "so it collides with a field that has a dot in its name. Select the whole `message` to read them", path);
    }
};

/// Makes a type from a JSON Schema, https://json-schema.org.
template <typename Parser>
class JSONSchemaTypeBuilder
{
public:
    using Element = typename Parser::Element;

    /// Returns null if the schema does not tell the fields of the messages.
    DataTypePtr build(std::string_view schema)
    {
        if (!parser.parse(schema, root))
            return nullptr;

        const DataTypePtr type = removeNullable(getType(root));
        return isTuple(type) ? type : nullptr;
    }

private:
    /// The schemas that a value has to match all.
    using Parts = VectorWithMemoryTracking<Element>;

    static constexpr size_t max_depth = 100;
    static constexpr size_t max_num_parts = 10000;

    Parser parser;
    Element root;
    size_t depth = 0;
    size_t num_parts = 0;
    /// The references that lead to the current schema. A schema can refer to itself, and a type cannot.
    VectorWithMemoryTracking<std::string_view> open_references{"#"};

    static bool find(const Element & schema, std::string_view key, Element & value)
    {
        return schema.isObject() && schema.getObject().find(key, value);
    }

    static bool find(const Parts & parts, std::string_view key, Element & value)
    {
        return std::ranges::any_of(parts, [&](const Element & part) { return find(part, key, value); });
    }

    /// The value of a type that is not clear stays the text of JSON.
    static DataTypePtr getTypeOfAnyValue() { return make_intrusive<DataTypeString>(); }

    DataTypePtr getType(const Element & schema)
    {
        checkStackSize();
        if (depth == max_depth)
            return getTypeOfAnyValue();

        ++depth;
        const size_t num_outer_references = open_references.size();
        Parts parts;
        const DataTypePtr type = addParts(schema, num_outer_references, parts) ? getTypeOfParts(parts) : getTypeOfAnyValue();
        open_references.resize(num_outer_references);
        --depth;
        return type;
    }

    /// Adds the schema, the one that it refers to and the ones of its `allOf`. Returns false if the type cannot be made from them.
    bool addParts(const Element & schema, size_t num_outer_references, Parts & parts)
    {
        checkStackSize();
        if (++num_parts > max_num_parts)
            return false;
        parts.push_back(schema);

        if (Element reference; find(schema, "$ref", reference) && reference.isString())
        {
            const auto open = std::ranges::find(open_references, reference.getString());
            if (open == open_references.end())
            {
                Element definition;
                if (!resolve(reference.getString(), definition))
                    return false;
                open_references.push_back(reference.getString());
                if (!addParts(definition, num_outer_references, parts))
                    return false;
            }
            else if (static_cast<size_t>(open - open_references.begin()) < num_outer_references)
                return false;
        }

        if (Element all_of; find(schema, "allOf", all_of) && all_of.isArray())
            for (const auto & part : all_of.getArray())
                if (!addParts(part, num_outer_references, parts))
                    return false;
        return true;
    }

    DataTypePtr getTypeOfParts(const Parts & parts)
    {
        Element value;
        if (find(parts, "type", value))
        {
            auto get_type = [&](const Element & name) { return getTypeByName(name.isString() ? name.getString() : std::string_view(), parts); };
            return value.isArray() ? getTypeOfAlternatives(value, get_type) : get_type(value);
        }
        if (find(parts, "properties", value))
            return getObjectType(parts);
        if ((find(parts, "anyOf", value) || find(parts, "oneOf", value)) && value.isArray())
            return getTypeOfAlternatives(value, [&](const Element & schema) { return getType(schema); });
        /// An enumeration can be a list of alternatives with one number in each.
        if (find(parts, "const", value) && value.isInt64())
            return make_intrusive<DataTypeInt64>();
        return getTypeOfAnyValue();
    }

    /// `alternatives` has names of types or schemas. One of them can be null, as in `["number", "null"]`.
    template <typename GetType>
    DataTypePtr getTypeOfAlternatives(const Element & alternatives, GetType && get_type)
    {
        DataTypePtr type;
        bool can_be_null = false;
        for (const auto & alternative : alternatives.getArray())
        {
            Element name = alternative;
            if ((name.isString() || find(alternative, "type", name)) && name.isString() && name.getString() == "null")
            {
                can_be_null = true;
                continue;
            }

            const DataTypePtr alternative_type = get_type(alternative);
            if (type && !type->equals(*alternative_type))
                return makeNullable(getTypeOfAnyValue());
            type = alternative_type;
        }

        if (!type)
            return getTypeOfAnyValue();
        return can_be_null ? makeNullableSafe(type) : type;
    }

    DataTypePtr getTypeByName(std::string_view name, const Parts & parts)
    {
        if (name == "object")
            return getObjectType(parts);
        if (name == "array")
        {
            Element items;
            return make_intrusive<DataTypeArray>(find(parts, "items", items) ? getType(items) : getTypeOfAnyValue());
        }
        if (name == "number")
            return make_intrusive<DataTypeFloat64>();
        if (name == "integer")
        {
            /// It is how the generators of schemas tell that an integer is unsigned.
            if (Element minimum; find(parts, "minimum", minimum) && isNotNegative(minimum))
                return make_intrusive<DataTypeUInt64>();
            return make_intrusive<DataTypeInt64>();
        }
        if (name == "boolean")
            return DataTypeFactory::instance().get("Bool");
        return getTypeOfAnyValue();
    }

    static bool isNotNegative(const Element & number)
    {
        return number.isUInt64() || (number.isInt64() && number.getInt64() >= 0) || (number.isDouble() && number.getDouble() >= 0);
    }

    DataTypePtr getObjectType(const Parts & parts)
    {
        UnorderedSetWithMemoryTracking<std::string_view> required;
        for (const auto & part : parts)
            if (Element value; find(part, "required", value) && value.isArray())
                for (const auto & name : value.getArray())
                    if (name.isString())
                        required.insert(name.getString());

        Names names;
        DataTypes types;
        UnorderedSetWithMemoryTracking<std::string_view> known_names;
        for (const auto & part : parts)
        {
            Element properties;
            if (!find(part, "properties", properties) || !properties.isObject())
                continue;

            for (const auto & [name, property] : properties.getObject())
            {
                if (name.empty() || !known_names.insert(name).second)
                    continue;
                const DataTypePtr type = getType(property);
                names.emplace_back(name);
                types.push_back(required.contains(name) ? type : makeNullableSafe(type));
            }
        }

        if (types.empty())
            return getTypeOfAnyValue();
        return make_intrusive<DataTypeTuple>(std::move(types), names);
    }

    /// Finds the definition by a reference inside of the schema, such as `#/definitions/Pose`.
    bool resolve(std::string_view reference, Element & definition) const
    {
        if (!reference.starts_with('#'))
            return false;
        reference.remove_prefix(1);

        definition = root;
        while (!reference.empty())
        {
            if (!reference.starts_with('/'))
                return false;
            reference.remove_prefix(1);
            String key(reference.substr(0, reference.find('/')));
            reference.remove_prefix(key.size());
            boost::replace_all(key, "~1", "/");
            boost::replace_all(key, "~0", "~");

            Element next;
            if (!find(definition, key, next))
                return false;
            definition = next;
        }
        return true;
    }
};

/// Calls `f` with the parser that the query uses.
template <typename F>
auto callWithJSONParser(F && f)
{
#if USE_SIMDJSON
    auto context = CurrentThread::tryGetQueryContext();
    if (!context)
        context = Context::getGlobalContextInstance();
    if (context->getSettingsRef()[Setting::allow_simdjson])
        return f.template operator()<SimdJSONParser>();
#endif

#if USE_RAPIDJSON
    return f.template operator()<RapidJSONParser>();
#else
    return f.template operator()<DummyJSONParser>();
#endif
}

}

MCAPMessageDecoderPtr createMCAPJSONMessageDecoder()
{
    return std::make_unique<MCAPJSONMessageDecoder>();
}

MCAPTypedMessageDecoderPtr createMCAPJSONTypedMessageDecoder(const MCAPMessageColumns & columns, const FormatSettings & format_settings)
{
    return callWithJSONParser([&]<typename Parser>() -> MCAPTypedMessageDecoderPtr
    {
        return std::make_unique<MCAPJSONTypedMessageDecoder<Parser>>(columns, format_settings);
    });
}

DataTypePtr getMCAPJSONMessageType(const MCAPSchema & schema)
{
    if (schema.encoding != "jsonschema")
        return nullptr;

    return callWithJSONParser([&]<typename Parser>() { return JSONSchemaTypeBuilder<Parser>().build(schema.data); });
}

}
