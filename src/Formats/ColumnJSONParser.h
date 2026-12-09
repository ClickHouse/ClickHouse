#pragma once

#include <Columns/IColumn_fwd.h>
#include <DataTypes/IDataType_fwd.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Common/JSONParsers/ElementTypes.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/PODArray_fwd.h>
#include <Common/StringWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/defines.h>
#include <base/types.h>

#include <array>
#include <memory>
#include <span>
#include <string_view>
#include <utility>


namespace DB
{

class ColumnDynamic;
class ColumnObject;
class ColumnString;
class DataTypeObject;
class ISerialization;
class WriteBuffer;
struct FormatSettings;

/// The path components of a key of a `JSON` object: the key split at `.`, as the `JSON` type splits the keys of its input, or
/// the key with its dots escaped as one component with `json_type_escape_dots_in_keys`.
void appendJSONKeyPathComponents(std::string_view key, bool escape_dots_in_keys, VectorWithMemoryTracking<String> & components);

/// Of the path `components` in a value of the `JSON` type `type`, the number that address one path of its column: all of
/// them, or up to and including the first typed path whose value can hold the rest of the path (a `JSON`, a `Map`, a `Tuple`,
/// ...), because that value is a column of its own type. With `case_insensitive` a typed path matches case-insensitively.
size_t resolveJSONFunctionPathPrefix(const DataTypeObject & type, std::span<const String> components, bool case_insensitive = false);

/// The `JSONParser` interface (see `DummyJSONParser`) over the rows of a column, so that the JSON functions read the stored
/// values of a `JSON` or `Dynamic` column without any text. An object is a row of a `ColumnObject` with a path prefix, a named
/// `Tuple` or a `Map`; an array is a row of an `Array` or an unnamed `Tuple`; any other element is a value of its stored type.
/// The elements of a row are valid until the next `getDocument`.
class ColumnJSONParser
{
    struct ObjectView;

public:
    class Array;
    class Object;

    class Element
    {
    public:
        Element() = default;

        [[nodiscard]] ElementType type() const
        {
            switch (kind)
            {
                case Kind::Null: return ElementType::NULL_VALUE;
                case Kind::Bool: return ElementType::BOOL;
                case Kind::Int64: return ElementType::INT64;
                case Kind::UInt64: return ElementType::UINT64;
                case Kind::Double:
                case Kind::StoredDouble: return ElementType::DOUBLE;
                case Kind::String:
                case Kind::StoredString: return ElementType::STRING;
                case Kind::ArrayColumn:
                case Kind::TupleArray: return ElementType::ARRAY;
                case Kind::Paths:
                case Kind::TupleObject:
                case Kind::MapObject: return ElementType::OBJECT;
                case Kind::Encoded: return resolve().type();
            }
            UNREACHABLE();
        }

        [[nodiscard]] bool isInt64() const { return type() == ElementType::INT64; }
        [[nodiscard]] bool isUInt64() const { return type() == ElementType::UINT64; }
        [[nodiscard]] bool isDouble() const { return type() == ElementType::DOUBLE; }
        [[nodiscard]] bool isString() const { return type() == ElementType::STRING; }
        [[nodiscard]] bool isArray() const { return type() == ElementType::ARRAY; }
        [[nodiscard]] bool isObject() const { return type() == ElementType::OBJECT; }
        [[nodiscard]] bool isBool() const { return type() == ElementType::BOOL; }
        [[nodiscard]] bool isNull() const { return type() == ElementType::NULL_VALUE; }

        [[nodiscard]] Int64 getInt64() const { return kind == Kind::Encoded ? resolve().getInt64() : value.int64; }
        [[nodiscard]] UInt64 getUInt64() const { return kind == Kind::Encoded ? resolve().getUInt64() : value.uint64; }
        [[nodiscard]] bool getBool() const { return kind == Kind::Encoded ? resolve().getBool() : value.boolean; }

        [[nodiscard]] double getDouble() const
        {
            if (kind == Kind::Double)
                return value.float64;
            return getDoubleSlow();
        }

        [[nodiscard]] std::string_view getString() const
        {
            if (kind == Kind::String)
                return {value.string.data, value.string.size};
            return getStringSlow();
        }

        [[nodiscard]] Array getArray() const;
        [[nodiscard]] Object getObject() const;
        [[nodiscard]] const Element & getElement() const { return *this; }

        /// Of a scalar whose stored type is not one of the types of the elements (`Bool`, `Int64`, `UInt64`, `Float64`, `String`
        /// and the smaller integers, `FixedString`): the stored value. A `Decimal`, a date, a `UUID`, ...
        [[nodiscard]] bool getStoredValue(const IColumn *& column, size_t & row, const IDataType *& type) const;

        /// Writes a value of `getStoredValue` as JSON with its type. Returns false for any other element.
        bool writeStoredValueAsJSON(WriteBuffer & buf, const FormatSettings & settings) const;

        /// Inserts the value with its stored type: a value of the `JSON` type is a value of a `JSON` type, never its text.
        void insertIntoDynamic(ColumnDynamic & dest) const;

    private:
        friend class ColumnJSONParser;
        friend class Array;
        friend class Object;

        enum class Kind : uint8_t
        {
            Null,
            Bool,
            Int64,
            UInt64,
            Double,
            /// A number of a type other than `Float64`, see `getStoredValue`: `Float32`, `Decimal`, big integers.
            StoredDouble,
            String,
            /// A value of a type that is neither a number nor a string, see `getStoredValue`: dates, `UUID`, `Enum`, ...
            StoredString,
            ArrayColumn,
            /// A tuple without names.
            TupleArray,
            /// A row of a `ColumnObject`: the paths with a prefix.
            Paths,
            /// A tuple with names.
            TupleObject,
            MapObject,
            /// A binary encoded type and value, from the shared data of `JSON` or the shared variant of `Dynamic`, decoded when
            /// it is read.
            Encoded,
        };

        struct ColumnValue
        {
            const IColumn * column = nullptr;
            const IDataType * type = nullptr;
            size_t row = 0;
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
            PathsValue paths;
        };

        [[nodiscard]] const Element & resolve() const;
        [[nodiscard]] double getDoubleSlow() const;
        [[nodiscard]] std::string_view getStringSlow() const;

        ColumnJSONParser * parser = nullptr;
        Value value{};
        /// The stored value of a scalar, an array, a tuple or a map.
        ColumnValue source;
        /// The row of `Dynamic` the element is the value of, if any.
        const ColumnDynamic * dynamic_column = nullptr;
        size_t dynamic_row = 0;
        /// The row of `LowCardinality` the element is the value of, if any: `Dynamic` keeps the type, as `CAST` does.
        ColumnValue low_cardinality_source;
        Kind kind = Kind::Null;
        /// The value is in the decoded values of the current row, and so are the objects in it.
        bool in_scratch = false;
    };

    class Array
    {
    public:
        class Iterator
        {
        public:
            Element operator*() const { return Array(array)[index]; }
            Iterator & operator++()
            {
                ++index;
                return *this;
            }
            Iterator operator++(int) /// NOLINT
            {
                auto res = *this;
                ++index;
                return res;
            }
            friend bool operator==(const Iterator & left, const Iterator & right) { return left.index == right.index; }
            friend bool operator!=(const Iterator & left, const Iterator & right) { return left.index != right.index; }

        private:
            friend class Array;
            Iterator(const Element & array_, size_t index_) : array(array_), index(index_) {}

            Element array;
            size_t index;
        };

        [[nodiscard]] Iterator begin() const { return {element, 0}; }
        [[nodiscard]] Iterator end() const { return {element, size()}; }
        [[nodiscard]] size_t size() const;
        Element operator[](size_t index) const;

    private:
        friend class Element;
        explicit Array(const Element & element_) : element(element_) {}

        Element element;
    };

    using KeyValuePair = std::pair<std::string_view, Element>;

    class Object
    {
    public:
        /// Of a row of a `ColumnObject`: every key once, in the order of the paths, with the value `find` gives for it.
        class Iterator
        {
        public:
            KeyValuePair operator*() const { return {getKey(), getValue()}; }
            Iterator & operator++();
            Iterator operator++(int) /// NOLINT
            {
                auto res = *this;
                ++*this;
                return res;
            }
            friend bool operator==(const Iterator & left, const Iterator & right)
            {
                return left.position == right.position && left.shared_data_position == right.shared_data_position;
            }
            friend bool operator!=(const Iterator & left, const Iterator & right) { return !(left == right); }

        private:
            friend class Object;

            [[nodiscard]] std::string_view getKey() const;
            [[nodiscard]] Element getValue() const;
            /// Moves to the next path that starts a member of a row: a present value at a path of a key, or the first present
            /// path under a key that has no value.
            void skipToMember();
            /// The path at `position` of a row comes from the shared data.
            [[nodiscard]] bool isInSharedData() const;
            [[nodiscard]] std::string_view getPath() const;
            /// The part of the current path of a row after the prefix of the object, up to the next `.`.
            [[nodiscard]] std::string_view getPathComponent() const;

            Element object;
            /// Of the member of a tuple or a map; of the typed or dynamic path for a row.
            size_t position = 0;
            size_t end_position = 0;
            /// Of the path in the shared data, for a row.
            size_t shared_data_position = 0;
            size_t shared_data_end = 0;
        };

        [[nodiscard]] Iterator begin() const;
        [[nodiscard]] Iterator end() const;
        [[nodiscard]] size_t size() const;
        bool find(std::string_view key, Element & result) const;
        bool findCaseInsensitive(std::string_view key, Element & result) const;
        KeyValuePair operator[](size_t index) const;

    private:
        friend class Element;
        explicit Object(const Element & element_) : element(element_) {}

        /// The typed and dynamic paths, and the paths in the shared data, of a row with the prefix of the object.
        struct Range
        {
            size_t begin = 0;
            size_t end = 0;
            size_t shared_data_begin = 0;
            size_t shared_data_end = 0;
        };

        const Range & getRange() const;
        bool findMemberCaseInsensitive(std::string_view key, Element & result) const;
        /// `findMember` with case-insensitive path components.
        bool findPathCaseInsensitive(std::string_view key, Element & result) const;

        Element element;
        mutable Range range;
        mutable bool has_range = false;
    };

    ColumnJSONParser();
    ~ColumnJSONParser();
    ColumnJSONParser(const ColumnJSONParser &) = delete;
    ColumnJSONParser & operator=(const ColumnJSONParser &) = delete;

    /// `column`, `type` and `format_settings` must outlive the parser. The column is a `ColumnObject`, a `Dynamic` column, or a
    /// column of any other type. `format_settings` gives `json_type_escape_dots_in_keys`, `type_json_skip_null_typed_paths` and
    /// the text of the values that are read as strings.
    void prepare(const IColumn & column, const IDataType & type, const FormatSettings & format_settings);

    /// The value of the row. Invalidates the elements of the previous row.
    Element getDocument(size_t row);

private:
    struct Lookup;
    struct DecodedValue;
    struct SubObject;

    Element makeValue(const IColumn & column, size_t row, const IDataType & type, bool in_scratch);
    Element makeDynamicValue(const ColumnDynamic & column, size_t row, UInt8 shared_variant_discriminator, bool in_scratch);
    /// The value of the typed or dynamic path with the index in `view`.
    Element makePathValue(const ObjectView & view, size_t index, size_t row);
    Element makeSharedDataValue(const ObjectView & view, size_t index);
    Element makePaths(const ObjectView & view, size_t row, std::string_view prefix);
    const ObjectView & getView(const ColumnObject & column, const DataTypeObject & type, bool in_scratch);
    [[nodiscard]] const Lookup & getLookup(const ObjectView & view, std::string_view prefix, std::string_view key);
    bool findMember(const Element & object, std::string_view key, Element & result);
    /// The sub-object under `lookup.path_with_dot` in a row, if it is not empty.
    bool findSubObject(const ObjectView & view, size_t row, const Lookup & lookup, Element & result);
    /// The value at `path` in a row, if any: a typed path, a dynamic path that is not NULL, or a path in the shared data.
    [[nodiscard]] bool hasValueAtPath(const ObjectView & view, size_t row, std::string_view path) const;
    std::string_view getKey(std::string_view path_component);
    const Element & decode(const Element & encoded);
    double toDouble(const Element & element);
    std::string_view toString(const Element & element);
    std::string_view writeText(const IColumn & column, size_t row, const IDataType & type, bool in_scratch);
    const ISerialization & getSerialization(const IDataType & type, bool in_scratch);
    bool writeStoredValueAsJSON(const Element & element, WriteBuffer & buf, const FormatSettings & settings);
    void insertIntoDynamic(const Element & element, ColumnDynamic & dest);
    void insertLowCardinalityValueIntoDynamic(const Element & element, ColumnDynamic & dest);
    void insertValueIntoDynamic(const IColumn & column, size_t row, const IDataType & type, bool in_scratch, ColumnDynamic & dest);
    void clearRow();

    const FormatSettings * format_settings = nullptr;
    bool escape_dots_in_keys = false;
    bool skip_null_typed_paths = false;
    const IColumn * document_column = nullptr;
    const IDataType * document_type = nullptr;
    UnorderedMapWithMemoryTracking<const ColumnObject *, std::unique_ptr<ObjectView>> views;
    UnorderedMapWithMemoryTracking<const IDataType *, std::shared_ptr<const ISerialization>> serializations;
    UnorderedMapWithMemoryTracking<const IDataType *, String> type_names;
    MapWithMemoryTracking<std::pair<const ObjectView *, String>, std::unique_ptr<SubObject>> sub_objects;

    /// Of the current row.
    bool has_row_scratch = false;
    UnorderedMapWithMemoryTracking<const ColumnObject *, std::unique_ptr<ObjectView>> row_views;
    UnorderedMapWithMemoryTracking<const IDataType *, std::shared_ptr<const ISerialization>> row_serializations;
    MapWithMemoryTracking<std::pair<const ObjectView *, String>, std::unique_ptr<SubObject>> row_sub_objects;
    UnorderedMapWithMemoryTracking<const char *, Element> decoded;
    VectorWithMemoryTracking<DecodedValue> decoded_values;
    std::array<MutableColumnPtr, 256> simple_type_columns;
    VectorWithMemoryTracking<UInt8> used_simple_type_columns;
    DequeWithMemoryTracking<StringWithMemoryTracking> strings;
};

inline ColumnJSONParser::Array ColumnJSONParser::Element::getArray() const
{
    if (kind == Kind::Encoded)
        return resolve().getArray();
    return Array(*this);
}

inline ColumnJSONParser::Object ColumnJSONParser::Element::getObject() const
{
    if (kind == Kind::Encoded)
        return resolve().getObject();
    return Object(*this);
}

}
