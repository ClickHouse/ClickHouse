#pragma once

#include <Columns/IColumn_fwd.h>
#include <DataTypes/IDataType_fwd.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Common/JSONParsers/ElementTypes.h>
#include <Common/PODArray_fwd.h>
#include <Common/StringWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/defines.h>
#include <base/extended_types.h>
#include <base/types.h>

#include <array>
#include <memory>
#include <string_view>
#include <utility>


namespace DB
{

class ColumnDynamic;
class ColumnObject;
class ColumnString;
class DataTypeObject;
class ISerialization;
struct FormatSettings;

/// The `JSONParser` interface (see `DummyJSONParser`) over the rows of a `JSON` column, so that the JSON functions read the
/// column as they read its text, without any text. An object is a row of a `ColumnObject` with a path prefix, a named `Tuple`
/// or a `Map`; any other element is the value of a column of its stored type. The elements of a row are valid until the next
/// `getDocument`.
class ObjectColumnJSONParser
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
                case Kind::LazyDouble: return ElementType::DOUBLE;
                case Kind::String:
                case Kind::LazyString: return ElementType::STRING;
                case Kind::ArrayColumn:
                case Kind::TupleArray: return ElementType::ARRAY;
                case Kind::Paths:
                case Kind::TupleObject:
                case Kind::MapObject: return ElementType::OBJECT;
                case Kind::Encoded: return resolve().type();
                case Kind::Unsupported: throwUnsupported();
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

        /// Of a string that is a stored integer outside the 64-bit range, as the parser of the text reads one: the integer.
        [[nodiscard]] bool getBigInteger(bool & negative, UInt256 & magnitude) const;

        /// Of a string that is the text of a stored value (a date, a `UUID`, ...): the value.
        [[nodiscard]] bool getStoredValue(const IColumn *& column, size_t & row, const IDataType *& type) const;

        [[nodiscard]] Array getArray() const;
        [[nodiscard]] Object getObject() const;
        [[nodiscard]] const Element & getElement() const { return *this; }

    private:
        friend class ObjectColumnJSONParser;
        friend class Array;
        friend class Object;

        enum class Kind : uint8_t
        {
            Null,
            Bool,
            Int64,
            UInt64,
            Double,
            /// A number converted to `Double` only when it is read: `Float32` and `Decimal`.
            LazyDouble,
            String,
            /// A value whose text is the string, written only when it is read: dates, `UUID`, big integers, ...
            LazyString,
            ArrayColumn,
            /// A tuple without names.
            TupleArray,
            /// A row of a `ColumnObject`: the paths with a prefix.
            Paths,
            /// A tuple with names.
            TupleObject,
            MapObject,
            /// A binary encoded type and value, from the shared data or the shared variant of `Dynamic`, decoded when it is read.
            Encoded,
            Unsupported,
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
        };

        [[nodiscard]] const Element & resolve() const;
        [[nodiscard]] double getDoubleSlow() const;
        [[nodiscard]] std::string_view getStringSlow() const;
        [[noreturn]] void throwUnsupported() const;

        ObjectColumnJSONParser * parser = nullptr;
        Value value{};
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
            /// Skips the absent paths of a row.
            void skipAbsent();
            /// The member at `position` of a row comes from the shared data.
            [[nodiscard]] bool isInSharedData() const;
            [[nodiscard]] std::string_view getPath() const;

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

        Element element;
        mutable Range range;
        mutable bool has_range = false;
    };

    ObjectColumnJSONParser();
    ~ObjectColumnJSONParser();
    ObjectColumnJSONParser(const ObjectColumnJSONParser &) = delete;
    ObjectColumnJSONParser & operator=(const ObjectColumnJSONParser &) = delete;

    /// `column` and `type` must outlive the parser. `format_settings` gives `json_type_escape_dots_in_keys` and
    /// `type_json_skip_null_typed_paths`, which change the text of a row; `function_name` is for the error messages.
    void prepare(const ColumnObject & column, const DataTypeObject & type, const FormatSettings & format_settings, const char * function_name);

    /// The whole row. Invalidates the elements of the previous row.
    Element getDocument(size_t row);

private:
    struct Lookup;
    struct DecodedValue;

    Element makeValue(const IColumn & column, size_t row, const IDataType & type, bool in_scratch);
    Element makeDynamicValue(const ColumnDynamic & column, size_t row, UInt8 shared_variant_discriminator, bool in_scratch);
    /// The value of the typed or dynamic path with the index in `view`.
    Element makePathValue(const ObjectView & view, size_t index, size_t row);
    Element makePaths(const ObjectView & view, size_t row, std::string_view prefix);
    const ObjectView & getView(const ColumnObject & column, const DataTypeObject & type, bool in_scratch);
    [[nodiscard]] const Lookup & getLookup(const ObjectView & view, std::string_view prefix, std::string_view key) const;
    bool findMember(const Element & object, std::string_view key, Element & result);
    std::string_view getKey(std::string_view path_component);
    const Element & decode(const Element & encoded);
    double toDouble(const Element & element);
    std::string_view toString(const Element & element);
    std::string_view writeText(const IColumn & column, size_t row, const IDataType & type, bool in_scratch);
    void clearRow();

    const char * function_name = "";
    bool escape_dots_in_keys = false;
    bool skip_null_typed_paths = false;
    const ObjectView * root = nullptr;
    UnorderedMapWithMemoryTracking<const ColumnObject *, std::unique_ptr<ObjectView>> views;
    UnorderedMapWithMemoryTracking<const IDataType *, std::shared_ptr<const ISerialization>> serializations;

    /// Of the current row.
    bool has_row_scratch = false;
    UnorderedMapWithMemoryTracking<const ColumnObject *, std::unique_ptr<ObjectView>> row_views;
    UnorderedMapWithMemoryTracking<const IDataType *, std::shared_ptr<const ISerialization>> row_serializations;
    UnorderedMapWithMemoryTracking<const char *, Element> decoded;
    VectorWithMemoryTracking<DecodedValue> decoded_values;
    std::array<MutableColumnPtr, 256> simple_type_columns;
    VectorWithMemoryTracking<UInt8> used_simple_type_columns;
    DequeWithMemoryTracking<StringWithMemoryTracking> strings;
};

inline ObjectColumnJSONParser::Array ObjectColumnJSONParser::Element::getArray() const
{
    if (kind == Kind::Encoded)
        return resolve().getArray();
    return Array(*this);
}

inline ObjectColumnJSONParser::Object ObjectColumnJSONParser::Element::getObject() const
{
    if (kind == Kind::Encoded)
        return resolve().getObject();
    return Object(*this);
}

}
