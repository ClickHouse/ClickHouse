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

#include "config.h"

namespace DB
{

namespace Setting
{
    extern const SettingsBool allow_simdjson;
}

namespace ErrorCodes
{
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

    const FormatSettings format_settings;
    Parser parser;
    VectorWithMemoryTracking<Column> columns;

    /// Finds the field `path` inside of `element`. The path goes through `num_arrays` arrays before it.
    void insert(const Element & element, std::string_view path, const Column & column, size_t num_arrays, IColumn & to) const
    {
        const auto & reader = column.readers[num_arrays];
        if (path.empty())
        {
            reader.insert(element, to, format_settings);
            return;
        }

        if (element.isArray() && num_arrays + 1 < column.readers.size())
        {
            auto & array = assert_cast<ColumnArray &>(to);
            for (const auto & value : element.getArray())
                insert(value, path, column, num_arrays + 1, array.getData());
            array.getOffsets().push_back(array.getData().size());
            return;
        }

        /// The name of a field can also have dots.
        if (element.isObject())
        {
            for (size_t end = path.find('.');; end = path.find('.', end + 1))
            {
                Element value;
                if (element.getObject().find(path.substr(0, end), value))
                {
                    insert(value, end == std::string_view::npos ? std::string_view() : path.substr(end + 1), column, num_arrays, to);
                    return;
                }
                if (end == std::string_view::npos)
                    break;
            }
        }
        else if (!element.isNull())
            throw Exception(ErrorCodes::INCORRECT_DATA, "The value before the field '{}' is not an object", path);

        reader.insertDefault(to);
    }
};

/// Makes a type from a JSON Schema, https://json-schema.org.
template <typename Parser>
class JSONSchemaTypeBuilder
{
public:
    using Element = typename Parser::Element;

    explicit JSONSchemaTypeBuilder(UInt64 make_columns_nullable_)
        : make_columns_nullable(make_columns_nullable_)
    {
    }

    /// Returns null if the schema does not tell the fields of the messages.
    DataTypePtr build(std::string_view schema)
    {
        if (!parser.parse(schema, root))
            return nullptr;

        DataTypePtr type = getType(root, false);
        return type && isTuple(type) ? type : nullptr;
    }

private:
    /// A schema can refer to itself, and a type cannot.
    static constexpr size_t max_depth = 100;
    static constexpr size_t max_num_fields = 10000;

    const UInt64 make_columns_nullable;
    Parser parser;
    Element root;
    size_t depth = 0;
    size_t num_fields = 0;

    static bool find(const Element & schema, std::string_view key, Element & value)
    {
        return schema.isObject() && schema.getObject().find(key, value);
    }

    /// The value of a type that is not clear stays the text of JSON.
    static DataTypePtr getTypeOfAnyValue() { return make_intrusive<DataTypeString>(); }

    [[nodiscard]] DataTypePtr makeNullable(DataTypePtr type, bool can_be_missing) const
    {
        const bool is_nullable = make_columns_nullable == 1 || (make_columns_nullable != 0 && can_be_missing);
        /// Arrays and tuples have default values instead.
        return is_nullable && !isTuple(type) ? makeNullableSafe(type) : type;
    }

    DataTypePtr getType(const Element & schema, bool can_be_missing)
    {
        checkStackSize();
        if (depth == max_depth || ++num_fields > max_num_fields)
            return makeNullable(getTypeOfAnyValue(), can_be_missing);

        ++depth;
        const DataTypePtr type = getTypeWithoutDepth(schema, can_be_missing);
        --depth;
        return type;
    }

    DataTypePtr getTypeWithoutDepth(const Element & schema, bool can_be_missing)
    {
        Element value;
        if (find(schema, "$ref", value) && value.isString())
        {
            Element definition;
            if (!resolve(value.getString(), definition))
                return makeNullable(getTypeOfAnyValue(), can_be_missing);
            return getType(definition, can_be_missing);
        }

        /// `["number", "null"]` is a number that can be null.
        std::string_view type_name;
        if (find(schema, "type", value))
        {
            if (value.isString())
                type_name = value.getString();
            else if (value.isArray())
            {
                for (const auto & item : value.getArray())
                {
                    if (!item.isString())
                        continue;
                    if (item.getString() == "null")
                        can_be_missing = true;
                    else if (type_name.empty())
                        type_name = item.getString();
                    else
                        return makeNullable(getTypeOfAnyValue(), true);
                }
            }
        }

        if (type_name == "object" || (type_name.empty() && find(schema, "properties", value)))
            return getObjectType(schema, can_be_missing);
        if (type_name == "array")
        {
            Element items;
            if (!find(schema, "items", items) || !items.isObject())
                return make_intrusive<DataTypeArray>(getTypeOfAnyValue());
            return make_intrusive<DataTypeArray>(getType(items, false));
        }

        DataTypePtr type;
        if (type_name == "number")
            type = make_intrusive<DataTypeFloat64>();
        else if (type_name == "integer")
            type = make_intrusive<DataTypeInt64>();
        else if (type_name == "boolean")
            type = DataTypeFactory::instance().get("Bool");
        else
            type = getTypeOfAnyValue();
        return makeNullable(std::move(type), can_be_missing);
    }

    DataTypePtr getObjectType(const Element & schema, bool can_be_missing)
    {
        Element properties;
        if (!find(schema, "properties", properties) || !properties.isObject())
            return makeNullable(getTypeOfAnyValue(), can_be_missing);

        UnorderedSetWithMemoryTracking<std::string_view> required;
        if (Element value; find(schema, "required", value) && value.isArray())
            for (const auto & name : value.getArray())
                if (name.isString())
                    required.insert(name.getString());

        Names names;
        DataTypes types;
        UnorderedSetWithMemoryTracking<std::string_view> known_names;
        for (const auto & [name, property] : properties.getObject())
        {
            if (name.empty() || !known_names.insert(name).second)
                continue;
            names.emplace_back(name);
            types.push_back(getType(property, can_be_missing || !required.contains(name)));
        }

        if (types.empty())
            return makeNullable(getTypeOfAnyValue(), can_be_missing);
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
            const std::string_view key = reference.substr(0, reference.find('/'));
            Element next;
            if (!find(definition, key, next))
                return false;
            definition = next;
            reference.remove_prefix(key.size());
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

DataTypePtr getMCAPJSONMessageType(const MCAPSchema & schema, const FormatSettings & format_settings)
{
    if (schema.encoding != "jsonschema")
        return nullptr;

    return callWithJSONParser([&]<typename Parser>()
    {
        return JSONSchemaTypeBuilder<Parser>(format_settings.schema_inference_make_columns_nullable).build(schema.data);
    });
}

}
