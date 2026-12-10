#pragma once

#include <Columns/ColumnObject.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Common/JSONParsers/ElementTypes.h>
#include <Common/StringWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/defines.h>
#include <base/types.h>

#include <array>
#include <cstring>
#include <memory>
#include <optional>
#include <string_view>
#include <type_traits>
#include <utility>


namespace DB
{

class DataTypeObject;
class ColumnDynamic;
class ColumnString;
class ISerialization;
struct FormatSettings;
struct RapidJSONParser;

/// Splits a key argument of a JSON function on a `JSON` value into the keys it addresses, the way the insert splits the keys
/// of a document into a path: at every dot, or not at all with `escape_dots_in_keys`. Stops when `callback` returns false.
template <typename Callback>
bool splitJSONKeyIntoPathComponents(std::string_view key, bool escape_dots_in_keys, Callback && callback)
{
    if (escape_dots_in_keys)
        return callback(key);

    size_t begin = 0;
    while (true)
    {
        size_t dot = key.find('.', begin);
        if (dot == std::string_view::npos)
            return callback(key.substr(begin));
        if (!callback(key.substr(begin, dot - begin)))
            return false;
        begin = dot + 1;
    }
}

namespace ObjectColumnJSON
{

struct ObjectView;
struct Lookup;

/// A node of the document of a `JSON` value: the element the text parser makes of the part of `CAST(j AS String)`
/// that the value writes, without the text.
struct Node
{
    enum class Kind : uint8_t
    {
        Null,
        Bool,
        Int64,
        /// Above the `Int64` range.
        UInt64,
        Double,
        String,
        Array,
        /// A `Tuple` written as an array.
        TupleArray,
        /// A row of a `ColumnObject` at a path prefix.
        Paths,
        /// A `Tuple` written as an object.
        TupleObject,
        MapObject,
        /// A binary encoded type and value, from the shared data or the shared variant of `Dynamic`, decoded on access.
        Encoded,
        /// The JSON text of a value of a type without a rule, parsed by the text parser on access.
        Text,
        /// An element of the text parser.
        Parsed,
    };

    struct ColumnValue
    {
        const IColumn * column;
        const IDataType * type;
        size_t row;
    };

    struct PathsValue
    {
        const ObjectView * view;
        size_t row;
        /// Empty for the whole row, otherwise ends with `.`.
        const char * prefix;
        size_t prefix_size;
    };

    struct StringValue
    {
        const char * data;
        size_t size;
    };

    union Value
    {
        bool boolean;
        Int64 int64;
        UInt64 uint64;
        double float64;
        StringValue string;
        ColumnValue column;
        PathsValue paths;
        /// The bytes of an element of the text parser.
        char text[32];
    };

    Value value{};
    Kind kind = Kind::Null;
    /// The column of a container lives only until the end of the row, see `Document::decode`.
    bool in_row = false;
};

/// The members of an object node, in the order of the document.
struct ObjectCursor
{
    /// Of a row of a `ColumnObject`.
    std::optional<ColumnObject::SortedPathsIterator> paths_it;
    std::string_view current_path;
    /// The current member is the sub-object of the paths with this size of prefix.
    size_t sub_object_prefix_size = 0;
    /// The ordinal of the member for a row, its index for a `Tuple` or a `Map`.
    size_t position = 0;
    size_t end_position = 0;
    bool at_end = false;
};

/// The part of `ObjectColumnJSONParser` that does not depend on the text parser.
class Document
{
public:
    Document();
    ~Document();
    Document(const Document &) = delete;
    Document & operator=(const Document &) = delete;

    void prepare(const ColumnObject & column, const DataTypeObject & type, const FormatSettings & format_settings);
    /// Releases the values of the previous row.
    Node startRow(size_t row);

    [[nodiscard]] size_t arraySize(const Node & array) const;
    [[nodiscard]] Node arrayElement(const Node & array, size_t index);

    [[nodiscard]] ObjectCursor objectBegin(const Node & object);
    void objectNext(const Node & object, ObjectCursor & cursor);
    [[nodiscard]] std::string_view objectKey(const Node & object, const ObjectCursor & cursor);
    [[nodiscard]] Node objectValue(const Node & object, const ObjectCursor & cursor);
    [[nodiscard]] size_t objectSize(const Node & object);
    bool objectFind(const Node & object, std::string_view key, Node & result);

    /// Of an `Encoded` node: the decoded value, never `Encoded`.
    [[nodiscard]] Node decode(const Node & encoded);

    [[nodiscard]] bool escapeDotsInKeys() const { return escape_dots_in_keys; }

private:
    struct DecodedValue;

    /// `in_row`: `column` and `type` live only until the end of the row, see `decode`.
    Node makeValue(const IColumn & column, size_t row, const IDataType & type, bool in_row);
    Node makeDynamicValue(const ColumnDynamic & column, size_t row, UInt8 shared_variant_discriminator, bool in_row);
    Node makePathValue(const ObjectView & view, size_t index, size_t row);
    static Node makeEncoded(std::string_view data);
    static Node makeString(std::string_view data);
    static Node makePaths(const ObjectView & view, size_t row, std::string_view prefix);
    template <typename T>
    Node makeInteger(const T & value);
    template <typename T>
    Node makeFloat(T value);
    template <typename T>
    Node makeDecimal(const IColumn & column, size_t row, UInt32 scale);
    template <typename T>
    std::string_view writeQuotedNumber(T value);

    const ObjectView & getView(const ColumnObject & column, const DataTypeObject & type, bool in_row);
    [[nodiscard]] const Lookup & getLookup(const ObjectView & view, std::string_view prefix, std::string_view key) const;
    bool findMember(const Node & object, std::string_view key, Node & result);
    void setCurrentMember(const Node & object, ObjectCursor & cursor) const;
    void skipNullTupleElements(const Node & object, ObjectCursor & cursor) const;
    std::string_view getKey(std::string_view path_component);
    std::string_view writeText(const IColumn & column, size_t row, const IDataType & type, bool json, bool in_row);
    StringWithMemoryTracking & newString();
    void clearRow();

    const FormatSettings * format_settings = nullptr;
    bool escape_dots_in_keys = false;
    bool skip_null_typed_paths = false;
    const ObjectView * root = nullptr;
    UnorderedMapWithMemoryTracking<const ColumnObject *, std::unique_ptr<ObjectView>> views;
    UnorderedMapWithMemoryTracking<const IDataType *, std::shared_ptr<const ISerialization>> serializations;

    /// Of the current row.
    bool row_used = false;
    UnorderedMapWithMemoryTracking<const ColumnObject *, std::unique_ptr<ObjectView>> row_views;
    UnorderedMapWithMemoryTracking<const IDataType *, std::shared_ptr<const ISerialization>> row_serializations;
    DequeWithMemoryTracking<DecodedValue> decoded_values;
    DequeWithMemoryTracking<StringWithMemoryTracking> strings;
};

}

/// The `JSONParser` interface (see `DummyJSONParser`) over the rows of a `JSON` column: the document of a row is
/// `CAST(j AS String)` with the format settings given to `prepare`, as `TextParser` would parse it, read from the columns.
/// Objects, arrays and scalars are native nodes; a value of a type without a rule is written as its part of the document and
/// parsed by `TextParser`. The elements of a row are valid until the next `getDocument`.
template <typename TextParser>
class ObjectColumnJSONParser
{
    using Node = ObjectColumnJSON::Node;
    using Kind = Node::Kind;

    static constexpr bool is_rapidjson = std::is_same_v<TextParser, RapidJSONParser>;
    /// `RapidJSONParser` types every integer >= 0 as `UINT64`, simdjson only those above the `Int64` range.
    static constexpr bool non_negative_integers_are_unsigned = is_rapidjson;

public:
    class Array;
    class Object;

    class Element
    {
    public:
        Element() = default;

        [[nodiscard]] ALWAYS_INLINE ElementType type() const
        {
            if (node.kind < Kind::Encoded) [[likely]]
            {
                if constexpr (non_negative_integers_are_unsigned)
                {
                    if (node.kind == Kind::Int64 && node.value.int64 >= 0)
                        return ElementType::UINT64;
                }
                return native_types[static_cast<size_t>(node.kind)];
            }
            return node.kind == Kind::Parsed ? text().type() : resolve().type();
        }

        [[nodiscard]] bool isInt64() const
        {
            if (node.kind == Kind::Int64)
                return true;
            return isResolvable() ? resolve().isInt64() : (node.kind == Kind::Parsed && text().isInt64());
        }

        [[nodiscard]] bool isUInt64() const
        {
            if (node.kind == Kind::UInt64)
                return true;
            if (node.kind == Kind::Int64)
                return non_negative_integers_are_unsigned && node.value.int64 >= 0;
            return isResolvable() ? resolve().isUInt64() : (node.kind == Kind::Parsed && text().isUInt64());
        }

        [[nodiscard]] bool isDouble() const { return type() == ElementType::DOUBLE; }
        [[nodiscard]] bool isString() const { return type() == ElementType::STRING; }
        [[nodiscard]] bool isArray() const { return type() == ElementType::ARRAY; }
        [[nodiscard]] bool isObject() const { return type() == ElementType::OBJECT; }
        [[nodiscard]] bool isBool() const { return type() == ElementType::BOOL; }
        [[nodiscard]] bool isNull() const { return type() == ElementType::NULL_VALUE; }

        [[nodiscard]] Int64 getInt64() const
        {
            if (node.kind == Kind::Int64 || node.kind == Kind::UInt64)
                return node.value.int64;
            return node.kind == Kind::Parsed ? text().getInt64() : resolve().getInt64();
        }

        [[nodiscard]] UInt64 getUInt64() const
        {
            if (node.kind == Kind::Int64 || node.kind == Kind::UInt64)
                return node.value.uint64;
            return node.kind == Kind::Parsed ? text().getUInt64() : resolve().getUInt64();
        }

        [[nodiscard]] double getDouble() const
        {
            if (node.kind == Kind::Double)
                return node.value.float64;
            return node.kind == Kind::Parsed ? text().getDouble() : resolve().getDouble();
        }

        [[nodiscard]] bool getBool() const
        {
            if (node.kind == Kind::Bool)
                return node.value.boolean;
            return node.kind == Kind::Parsed ? text().getBool() : resolve().getBool();
        }

        [[nodiscard]] std::string_view getString() const
        {
            if (node.kind == Kind::String)
                return {node.value.string.data, node.value.string.size};
            return node.kind == Kind::Parsed ? text().getString() : resolve().getString();
        }

        [[nodiscard]] Array getArray() const;
        [[nodiscard]] Object getObject() const;

    private:
        friend class ObjectColumnJSONParser;
        friend class Array;
        friend class Object;

        /// A native node, never `Parsed`, see `wrap`.
        ALWAYS_INLINE Element(ObjectColumnJSONParser * parser_, const Node & node_) : parser(parser_), node(node_) { chassert(node.kind != Kind::Parsed); }

        /// Of the kinds before `Encoded`.
        static constexpr ElementType native_types[] = {
            ElementType::NULL_VALUE, ElementType::BOOL, ElementType::INT64, ElementType::UINT64, ElementType::DOUBLE, ElementType::STRING,
            ElementType::ARRAY, ElementType::ARRAY, ElementType::OBJECT, ElementType::OBJECT, ElementType::OBJECT};
        static_assert(std::size(native_types) == static_cast<size_t>(Kind::Encoded));

        [[nodiscard]] bool isResolvable() const { return node.kind == Kind::Encoded || node.kind == Kind::Text; }
        [[nodiscard]] const Element & resolve() const { return parser->resolve(*this); }

        ObjectColumnJSONParser * parser = nullptr;
        Node node;
        /// Of a `Parsed` node.
        [[nodiscard]] typename TextParser::Element text() const
        {
            typename TextParser::Element result;
            memcpy(static_cast<void *>(&result), node.value.text, sizeof(result));
            return result;
        }
    };

    class Array
    {
    public:
        class Iterator
        {
        public:
            Element operator*() const
            {
                if (text_it)
                    return array.parser->wrap(**text_it);
                return Array(array)[index];
            }

            Iterator & operator++()
            {
                if (text_it)
                    ++*text_it;
                else
                    ++index;
                return *this;
            }

            Iterator operator++(int) /// NOLINT
            {
                auto res = *this;
                ++*this;
                return res;
            }

            friend bool operator==(const Iterator & left, const Iterator & right)
            {
                if (left.text_it)
                    return *left.text_it == *right.text_it;
                return left.index == right.index;
            }

            friend bool operator!=(const Iterator & left, const Iterator & right) { return !(left == right); }

        private:
            friend class Array;

            Element array;
            size_t index = 0;
            std::optional<typename TextParser::Array::Iterator> text_it;
        };

        [[nodiscard]] Iterator begin() const { return makeIterator(true); }
        [[nodiscard]] Iterator end() const { return makeIterator(false); }

        [[nodiscard]] size_t size() const
        {
            if (element.node.kind == Kind::Parsed)
                return element.text().getArray().size();
            return element.parser->document.arraySize(element.node);
        }

        Element operator[](size_t index) const
        {
            if (element.node.kind == Kind::Parsed)
                return element.parser->wrap(element.text().getArray()[index]);
            return Element(element.parser, element.parser->document.arrayElement(element.node, index));
        }

    private:
        friend class Element;
        explicit Array(const Element & element_) : element(element_) {}

        [[nodiscard]] Iterator makeIterator(bool is_begin) const
        {
            Iterator it;
            it.array = element;
            if (element.node.kind == Kind::Parsed)
                it.text_it.emplace(is_begin ? element.text().getArray().begin() : element.text().getArray().end());
            else
                it.index = is_begin ? 0 : size();
            return it;
        }

        Element element;
    };

    using KeyValuePair = std::pair<std::string_view, Element>;

    class Object
    {
    public:
        class Iterator
        {
        public:
            KeyValuePair operator*() const
            {
                if (text_it)
                {
                    auto [key, value] = **text_it;
                    return {key, object.parser->wrap(value)};
                }
                auto & object_document = object.parser->document;
                return {object_document.objectKey(object.node, cursor), Element(object.parser, object_document.objectValue(object.node, cursor))};
            }

            Iterator & operator++()
            {
                if (text_it)
                    ++*text_it;
                else
                    object.parser->document.objectNext(object.node, cursor);
                return *this;
            }

            Iterator operator++(int) /// NOLINT
            {
                auto res = *this;
                ++*this;
                return res;
            }

            friend bool operator==(const Iterator & left, const Iterator & right)
            {
                if (left.text_it)
                    return *left.text_it == *right.text_it;
                if (left.cursor.at_end || right.cursor.at_end)
                    return left.cursor.at_end == right.cursor.at_end;
                return left.cursor.position == right.cursor.position;
            }

            friend bool operator!=(const Iterator & left, const Iterator & right) { return !(left == right); }

        private:
            friend class Object;

            Iterator(const Element & object_, ObjectColumnJSON::ObjectCursor && cursor_) : object(object_), cursor(std::move(cursor_)) {}

            Element object;
            ObjectColumnJSON::ObjectCursor cursor;
            std::optional<typename TextParser::Object::Iterator> text_it;
        };

        [[nodiscard]] Iterator begin() const
        {
            if (element.node.kind != Kind::Parsed)
                return Iterator(element, element.parser->document.objectBegin(element.node));
            Iterator it(element, {});
            it.text_it.emplace(element.text().getObject().begin());
            return it;
        }

        [[nodiscard]] Iterator end() const
        {
            ObjectColumnJSON::ObjectCursor cursor;
            cursor.at_end = true;
            Iterator it(element, std::move(cursor));
            if (element.node.kind == Kind::Parsed)
                it.text_it.emplace(element.text().getObject().end());
            return it;
        }

        [[nodiscard]] size_t size() const
        {
            if (element.node.kind == Kind::Parsed)
                return element.text().getObject().size();
            return element.parser->document.objectSize(element.node);
        }

        bool find(std::string_view key, Element & result) const
        {
            if (element.node.kind == Kind::Parsed)
            {
                typename TextParser::Element found;
                if (!element.text().getObject().find(key, found))
                    return false;
                result = element.parser->wrap(found);
                return true;
            }

            /// `RapidJSONParser::Object::find` looks the key up as a C string, up to its first zero byte.
            if constexpr (is_rapidjson)
                key = key.substr(0, key.find('\0'));

            result.parser = element.parser;
            return element.parser->document.objectFind(element.node, key, result.node);
        }

        bool findCaseInsensitive(std::string_view key, Element & result) const
        {
            if (element.node.kind == Kind::Parsed)
            {
                typename TextParser::Element found;
                if (!element.text().getObject().findCaseInsensitive(key, found))
                    return false;
                result = element.parser->wrap(found);
                return true;
            }

            for (auto it = begin(), end_it = end(); it != end_it; ++it)
            {
                auto member = *it;
                if (keysEqualCaseInsensitive(member.first, key))
                {
                    result = member.second;
                    return true;
                }
            }
            return false;
        }

        KeyValuePair operator[](size_t index) const
        {
            auto it = begin();
            for (size_t i = 0; i != index; ++i)
                ++it;
            return *it;
        }

    private:
        friend class Element;
        explicit Object(const Element & element_) : element(element_) {}

        Element element;
    };

    ObjectColumnJSONParser();
    ~ObjectColumnJSONParser();
    ObjectColumnJSONParser(const ObjectColumnJSONParser &) = delete;
    ObjectColumnJSONParser & operator=(const ObjectColumnJSONParser &) = delete;

    /// `column`, `type` and `format_settings` must outlive the parser or the next `prepare`.
    void prepare(const ColumnObject & column, const DataTypeObject & type, const FormatSettings & format_settings);

    /// The whole row. Invalidates the elements of the previous row.
    Element getDocument(size_t row);

    /// The comparison of keys of `TextParser::Object::findCaseInsensitive`.
    static bool keysEqualCaseInsensitive(std::string_view left, std::string_view right);

private:
    [[nodiscard]] Element wrap(const typename TextParser::Element & text) const
    {
        static_assert(std::is_trivially_copyable_v<typename TextParser::Element> && sizeof(text) <= sizeof(Node::Value::text));
        Element result;
        result.parser = const_cast<ObjectColumnJSONParser *>(this);
        result.node.kind = Kind::Parsed;
        memcpy(result.node.value.text, static_cast<const void *>(&text), sizeof(text));
        return result;
    }

    const Element & resolve(const Element & element);

    ObjectColumnJSON::Document document;

    /// Of the current row.
    bool row_used = false;
    UnorderedMapWithMemoryTracking<const char *, Element> resolved;
    DequeWithMemoryTracking<std::unique_ptr<TextParser>> text_parsers;
    size_t used_text_parsers = 0;
};

template <typename TextParser>
typename ObjectColumnJSONParser<TextParser>::Array ObjectColumnJSONParser<TextParser>::Element::getArray() const
{
    if (isResolvable())
        return resolve().getArray();
    return Array(*this);
}

template <typename TextParser>
typename ObjectColumnJSONParser<TextParser>::Object ObjectColumnJSONParser<TextParser>::Element::getObject() const
{
    if (isResolvable())
        return resolve().getObject();
    return Object(*this);
}

}
