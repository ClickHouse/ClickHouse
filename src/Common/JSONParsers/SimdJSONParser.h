#pragma once

#include "config.h"

#if USE_SIMDJSON
#    include <base/types.h>
#    include <base/defines.h>
#    include <simdjson.h>
#    include <Common/JSONParsers/ElementTypes.h>

namespace DB
{

/// This class can be used as an argument for the template class FunctionJSON.
/// It provides ability to parse JSONs using simdjson library.
struct SimdJSONParser
{
    class Array;
    class Object;

    /// Store integers that do not fit in 64 bits as raw digit strings on the tape instead of
    /// failing the whole document with `BIGINT_ERROR`, so they can be parsed into wider integer
    /// types (Int128/UInt128/Int256/UInt256).
    SimdJSONParser() { parser.number_as_string(true); }

    /// References an element in a JSON document, representing a JSON null, boolean, string, number,
    /// array or object.
    class Element
    {
    public:
        ALWAYS_INLINE Element() {} /// NOLINT
        ALWAYS_INLINE Element(const simdjson::dom::element & element_) : element(element_) {} /// NOLINT

        [[nodiscard]] ALWAYS_INLINE ElementType type() const
        {
            switch (element.type())
            {
                case simdjson::dom::element_type::INT64: return ElementType::INT64;
                case simdjson::dom::element_type::UINT64: return ElementType::UINT64;
                case simdjson::dom::element_type::DOUBLE: return ElementType::DOUBLE;
                case simdjson::dom::element_type::STRING: return ElementType::STRING;
                case simdjson::dom::element_type::ARRAY: return ElementType::ARRAY;
                case simdjson::dom::element_type::OBJECT: return ElementType::OBJECT;
                case simdjson::dom::element_type::BOOL: return ElementType::BOOL;
                case simdjson::dom::element_type::NULL_VALUE: return ElementType::NULL_VALUE;
                /// Big integers are stored as raw digit strings; report as String so the numeric
                /// extraction path parses them into wider integer types.
                case simdjson::dom::element_type::BIGINT: return ElementType::STRING;
            }
        }

        [[nodiscard]] ALWAYS_INLINE bool isInt64() const { return element.type() == simdjson::dom::element_type::INT64; }
        [[nodiscard]] ALWAYS_INLINE bool isUInt64() const { return element.type() == simdjson::dom::element_type::UINT64; }
        [[nodiscard]] ALWAYS_INLINE bool isDouble() const { return element.type() == simdjson::dom::element_type::DOUBLE; }
        /// Expose a big integer as a string so `isString`-gated callers parse it into wider types.
        [[nodiscard]] ALWAYS_INLINE bool isString() const
        {
            return element.type() == simdjson::dom::element_type::STRING
                || element.type() == simdjson::dom::element_type::BIGINT;
        }
        [[nodiscard]] ALWAYS_INLINE bool isArray() const { return element.type() == simdjson::dom::element_type::ARRAY; }
        [[nodiscard]] ALWAYS_INLINE bool isObject() const { return element.type() == simdjson::dom::element_type::OBJECT; }
        [[nodiscard]] ALWAYS_INLINE bool isBool() const { return element.type() == simdjson::dom::element_type::BOOL; }
        [[nodiscard]] ALWAYS_INLINE bool isNull() const { return element.type() == simdjson::dom::element_type::NULL_VALUE; }

        [[nodiscard]] ALWAYS_INLINE Int64 getInt64() const { return element.get_int64().value_unsafe(); }
        [[nodiscard]] ALWAYS_INLINE UInt64 getUInt64() const { return element.get_uint64().value_unsafe(); }
        [[nodiscard]] ALWAYS_INLINE double getDouble() const { return element.get_double().value_unsafe(); }
        [[nodiscard]] ALWAYS_INLINE bool getBool() const { return element.get_bool().value_unsafe(); }
        [[nodiscard]] ALWAYS_INLINE std::string_view getString() const
        {
            /// A big integer is stored on the tape as a raw digit string and must be read via
            /// `get_bigint`; `get_string` works only for real JSON strings.
            if (element.type() == simdjson::dom::element_type::BIGINT)
                return element.get_bigint().value_unsafe();
            return element.get_string().value_unsafe();
        }
        [[nodiscard]] ALWAYS_INLINE Array getArray() const;
        [[nodiscard]] ALWAYS_INLINE Object getObject() const;

        [[nodiscard]] ALWAYS_INLINE simdjson::dom::element getElement() const { return element; }

    private:
        simdjson::dom::element element;
    };

    /// References an array in a JSON document.
    class Array
    {
    public:
        class Iterator
        {
        public:
            ALWAYS_INLINE Iterator(const simdjson::dom::array::iterator & it_) : it(it_) {} /// NOLINT
            ALWAYS_INLINE Element operator*() const { return *it; }
            ALWAYS_INLINE Iterator & operator++() { ++it; return *this; }
            ALWAYS_INLINE Iterator operator++(int) { auto res = *this; ++it; return res; } /// NOLINT
            ALWAYS_INLINE friend bool operator!=(const Iterator & left, const Iterator & right) { return left.it != right.it; }
            ALWAYS_INLINE friend bool operator==(const Iterator & left, const Iterator & right) { return !(left != right); }
        private:
            simdjson::dom::array::iterator it;
        };

        ALWAYS_INLINE Array(const simdjson::dom::array & array_) : array(array_) {} /// NOLINT
        [[nodiscard]] ALWAYS_INLINE Iterator begin() const { return array.begin(); }
        [[nodiscard]] ALWAYS_INLINE Iterator end() const { return array.end(); }
        [[nodiscard]] ALWAYS_INLINE size_t size() const { return array.size(); }
        ALWAYS_INLINE Element operator[](size_t index) const { chassert(index < size()); return array.at(index).value_unsafe(); }

    private:
        simdjson::dom::array array;
    };

    using KeyValuePair = std::pair<std::string_view, Element>;

    /// References an object in a JSON document.
    class Object
    {
    public:
        class Iterator
        {
        public:
            ALWAYS_INLINE Iterator(const simdjson::dom::object::iterator & it_) : it(it_) {} /// NOLINT
            ALWAYS_INLINE KeyValuePair operator*() const { const auto & res = *it; return {res.key, res.value}; }
            ALWAYS_INLINE Iterator & operator++() { ++it; return *this; }
            ALWAYS_INLINE Iterator operator++(int) { auto res = *this; ++it; return res; } /// NOLINT
            ALWAYS_INLINE friend bool operator!=(const Iterator & left, const Iterator & right) { return left.it != right.it; }
            ALWAYS_INLINE friend bool operator==(const Iterator & left, const Iterator & right) { return !(left != right); }
        private:
            simdjson::dom::object::iterator it;
        };

        ALWAYS_INLINE Object(const simdjson::dom::object & object_) : object(object_) {} /// NOLINT
        [[nodiscard]] ALWAYS_INLINE Iterator begin() const { return object.begin(); }
        [[nodiscard]] ALWAYS_INLINE Iterator end() const { return object.end(); }
        [[nodiscard]] ALWAYS_INLINE size_t size() const { return object.size(); }

        bool find(std::string_view key, Element & result) const
        {
            auto x = object.at_key(key);
            if (x.error())
                return false;

            result = x.value_unsafe();
            return true;
        }

        bool findCaseInsensitive(std::string_view key, Element & result) const
        {
            auto x = object.at_key_case_insensitive(key);
            if (x.error())
                return false;

            result = x.value_unsafe();
            return true;
        }

        /// Optional: Provides access to an object's element by index.
        KeyValuePair operator[](size_t index) const
        {
            chassert(index < size());
            auto it = object.begin();
            while (index != 0)
            {
                --index;
                ++it;
            }
            const auto & res = *it;
            return {res.key, res.value};
        }

    private:
        simdjson::dom::object object;
    };

    /// Parses a JSON document, returns the reference to its root element if succeeded.
    bool parse(std::string_view json, Element & result)
    {
        auto document = parser.parse(json.data(), json.size());
        if (document.error())
            return false;

        result = document.value_unsafe();
        return true;
    }

    /// Same as above, for a document followed in memory by `readable_bytes_after` initialized bytes, such as the next rows
    /// of a `ColumnString`. simdjson reads up to `SIMDJSON_PADDING` bytes past the end of the document, and it does not
    /// matter what they contain. When enough bytes follow, the document is parsed where it is, without being copied
    /// into the padded buffer of the parser.
    bool parse(std::string_view json, size_t readable_bytes_after, Element & result)
    {
        auto document = parser.parse(json.data(), json.size(), readable_bytes_after < simdjson::SIMDJSON_PADDING);
        if (document.error())
            return false;

        result = document.value_unsafe();
        return true;
    }

    /// Optional: Allocates memory to parse JSON documents faster.
    void reserve(size_t max_size);

private:
    simdjson::dom::parser parser;
};

inline ALWAYS_INLINE SimdJSONParser::Array SimdJSONParser::Element::getArray() const
{
    return element.get_array().value_unsafe();
}

inline ALWAYS_INLINE SimdJSONParser::Object SimdJSONParser::Element::getObject() const
{
    return element.get_object().value_unsafe();
}

}

#endif
