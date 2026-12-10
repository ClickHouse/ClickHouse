#pragma once

#include "config.h"

#if USE_RAPIDJSON

/// Prevent stack overflow:
#define RAPIDJSON_PARSE_DEFAULT_FLAGS (kParseIterativeFlag)

#include <base/types.h>
#include <base/defines.h>
#include <rapidjson/document.h>
#include <Common/CacheLine.h>
#include <Common/JSONParsers/ElementTypes.h>
#include <Common/JSONParsers/RapidJSONMemoryTrackerAllocator.h>
#include <Common/StringUtils.h>

#include <optional>

namespace DB
{

/// This class can be used as an argument for the template class FunctionJSON.
/// It provides ability to parse JSONs using rapidjson library.
struct RapidJSONParser /// NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - value_pool_buffer is arena storage, written before read
{
    /// With `keep_number_text` a floating-point number also keeps its input text, see `Element::getNumberText`.
    explicit RapidJSONParser(bool keep_number_text_ = false) : keep_number_text(keep_number_text_) {} /// NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
    /// `document` points to `value_pool`, whose bookkeeping lives inside `value_pool_buffer`, so a
    /// copy or a move would leave one of the three aiming into the other object.
    RapidJSONParser(const RapidJSONParser &) = delete;
    RapidJSONParser & operator=(const RapidJSONParser &) = delete;
    RapidJSONParser(RapidJSONParser &&) = delete;
    RapidJSONParser & operator=(RapidJSONParser &&) = delete;

    /// Allocations past the small inline pool buffer go through the memory tracker, so a huge or
    /// deeply nested untrusted document is rejected with MEMORY_LIMIT_EXCEEDED instead of allocating
    /// without bound (see RapidJSONMemoryTrackerAllocator).
    using PoolAllocator = rapidjson::MemoryPoolAllocator<RapidJSONMemoryTrackerAllocator>;
    using Value = rapidjson::GenericValue<rapidjson::UTF8<>, PoolAllocator>;
    using Document = rapidjson::GenericDocument<rapidjson::UTF8<>, PoolAllocator, RapidJSONMemoryTrackerAllocator>;

    class Array;
    class Object;

    /// References an element in a JSON document, representing a JSON null, boolean, string, number,
    /// array or object.
    class Element
    {
    public:
        ALWAYS_INLINE Element() = default;
        ALWAYS_INLINE Element(const Value & value_) : ptr(&value_) {} /// NOLINT

        [[nodiscard]] ALWAYS_INLINE ElementType type() const
        {
            switch (ptr->GetType())
            {
                case rapidjson::kNumberType: return ptr->IsDouble() ? ElementType::DOUBLE : (ptr->IsUint64() ? ElementType::UINT64 : ElementType::INT64);
                case rapidjson::kStringType: return ElementType::STRING;
                case rapidjson::kArrayType: return ElementType::ARRAY;
                case rapidjson::kObjectType: return ElementType::OBJECT;
                case rapidjson::kTrueType: return ElementType::BOOL;
                case rapidjson::kFalseType: return ElementType::BOOL;
                case rapidjson::kNullType: return ElementType::NULL_VALUE;
            }
        }

        [[nodiscard]] ALWAYS_INLINE bool isInt64() const { return ptr->IsInt64(); }
        [[nodiscard]] ALWAYS_INLINE bool isUInt64() const { return ptr->IsUint64(); }
        [[nodiscard]] ALWAYS_INLINE bool isDouble() const { return ptr->IsDouble(); }
        [[nodiscard]] ALWAYS_INLINE bool isString() const { return ptr->IsString(); }
        [[nodiscard]] ALWAYS_INLINE bool isArray() const { return ptr->IsArray(); }
        [[nodiscard]] ALWAYS_INLINE bool isObject() const { return ptr->IsObject(); }
        [[nodiscard]] ALWAYS_INLINE bool isBool() const { return ptr->IsBool(); }
        [[nodiscard]] ALWAYS_INLINE bool isNull() const { return ptr->IsNull(); }

        [[nodiscard]] ALWAYS_INLINE Int64 getInt64() const { return ptr->GetInt64(); }
        [[nodiscard]] ALWAYS_INLINE UInt64 getUInt64() const { return ptr->GetUint64(); }
        [[nodiscard]] ALWAYS_INLINE double getDouble() const { return ptr->GetDouble(); }
        /// The text of a floating-point number as written in the input, if the parser kept it.
        [[nodiscard]] ALWAYS_INLINE std::optional<std::string_view> getNumberText() const
        {
            if (!ptr->HasNumberText())
                return std::nullopt;
            return std::string_view{ptr->GetNumberText(), ptr->GetNumberTextLength()};
        }
        [[nodiscard]] ALWAYS_INLINE bool getBool() const { return ptr->GetBool(); }
        [[nodiscard]] ALWAYS_INLINE std::string_view getString() const { return {ptr->GetString(), ptr->GetStringLength()}; }
        [[nodiscard]] Array getArray() const;
        [[nodiscard]] Object getObject() const;

    private:
        const Value * ptr = nullptr;
    };

    /// References an array in a JSON document.
    class Array
    {
    public:
        class Iterator
        {
        public:
            ALWAYS_INLINE Iterator(const Value::ConstValueIterator & it_) : it(it_) {} /// NOLINT
            ALWAYS_INLINE Element operator*() const { return *it; } /// NOLINT
            ALWAYS_INLINE Iterator & operator ++() { ++it; return *this; }
            ALWAYS_INLINE Iterator operator ++(int) { auto res = *this; ++it; return res; } /// NOLINT
            ALWAYS_INLINE friend bool operator ==(const Iterator & left, const Iterator & right) { return left.it == right.it; }
            ALWAYS_INLINE friend bool operator !=(const Iterator & left, const Iterator & right) { return !(left == right); }
        private:
            Value::ConstValueIterator it;
        };

        ALWAYS_INLINE Array(const Value & value_) : ptr(&value_) {} /// NOLINT
        [[nodiscard]] ALWAYS_INLINE Iterator begin() const { return ptr->Begin(); }
        [[nodiscard]] ALWAYS_INLINE Iterator end() const { return ptr->End(); }
        [[nodiscard]] ALWAYS_INLINE size_t size() const { return ptr->Size(); }
        ALWAYS_INLINE Element operator[](size_t index) const { chassert(index < size()); return *(ptr->Begin() + index); }

    private:
        const Value * ptr = nullptr;
    };

    using KeyValuePair = std::pair<std::string_view, Element>;

    /// References an object in a JSON document.
    class Object
    {
    public:
        class Iterator
        {
        public:
            ALWAYS_INLINE Iterator(const Value::ConstMemberIterator & it_) : it(it_) {} /// NOLINT
            ALWAYS_INLINE KeyValuePair operator *() const { std::string_view key{it->name.GetString(), it->name.GetStringLength()}; return {key, it->value}; }
            ALWAYS_INLINE Iterator & operator ++() { ++it; return *this; }
            ALWAYS_INLINE Iterator operator ++(int) { auto res = *this; ++it; return res; } /// NOLINT
            ALWAYS_INLINE friend bool operator ==(const Iterator & left, const Iterator & right) { return left.it == right.it; }
            ALWAYS_INLINE friend bool operator !=(const Iterator & left, const Iterator & right) { return !(left == right); }
        private:
            Value::ConstMemberIterator it;
        };

        ALWAYS_INLINE Object(const Value & value_) : ptr(&value_) {} /// NOLINT
        [[nodiscard]] ALWAYS_INLINE Iterator begin() const { return ptr->MemberBegin(); }
        [[nodiscard]] ALWAYS_INLINE Iterator end() const { return ptr->MemberEnd(); }
        [[nodiscard]] ALWAYS_INLINE size_t size() const { return ptr->MemberCount(); }

        bool find(std::string_view key_, Element & result) const
        {
            /// Here we have to create a temporary std::string, because it has to be 0-terminated.
            std::string key{key_};

            auto it = ptr->FindMember(rapidjson::StringRef(key.c_str(), key.length()));
            if (it == ptr->MemberEnd())
                return false;

            result = it->value;
            return true;
        }

        bool findCaseInsensitive(std::string_view key, Element & result) const
        {
            // RapidJSON doesn't have native case-insensitive search, so we iterate
            for (auto it = ptr->MemberBegin(); it != ptr->MemberEnd(); ++it)
            {
                std::string_view member_key(it->name.GetString(), it->name.GetStringLength());
                if (member_key.size() == key.size())
                {
                    bool match = true;
                    for (size_t i = 0; i < key.size(); ++i)
                    {
                        if (!equalsCaseInsensitive(member_key[i], key[i]))
                        {
                            match = false;
                            break;
                        }
                    }
                    if (match)
                    {
                        result = it->value;
                        return true;
                    }
                }
            }
            return false;
        }

        /// Optional: Provides access to an object's element by index.
        ALWAYS_INLINE KeyValuePair operator[](size_t index) const
        {
            chassert(index < size());
            auto it = ptr->MemberBegin() + index;
            std::string_view key{it->name.GetString(), it->name.GetStringLength()};
            return {key, it->value};
        }

    private:
        const Value * ptr = nullptr;
    };

    /// Parses a JSON document, returns the reference to its root element if succeeded.
    /// Every `Element` obtained earlier from this parser is invalidated: the memory is reused.
    bool parse(std::string_view json, Element & result)
    {
        value_pool.Clear();
        /// Realigns this frame, so the reader in `ParseStream` has the same offset in a cache line for every caller.
        alignas(CH_CACHE_LINE_SIZE) rapidjson::MemoryStream ms(json.data(), json.size());
        rapidjson::EncodedInputStream<rapidjson::UTF8<>, rapidjson::MemoryStream> is(ms);
        if (keep_number_text)
            document.ParseStream<rapidjson::kParseDefaultFlags | rapidjson::kParseNumberTextFlag>(is);
        else
            document.ParseStream(is);
        if (document.HasParseError() || (ms.Tell() != json.size()))
            return false;
        result = document;
        return true;
    }

#if 0
    /// Optional: Allocates memory to parse JSON documents faster.
    void reserve(size_t max_size);
#endif

private:
    /// The pool serves allocations from this buffer first, with 8-byte alignment as rapidjson
    /// requires, and falls back to memory-tracked chunks that `Clear` releases while keeping the
    /// buffer. Declared before `value_pool` and `document` so both are destroyed while the storage
    /// they point into is still alive.
    static constexpr size_t value_pool_buffer_size = 8192;
    alignas(8) char value_pool_buffer[value_pool_buffer_size];
    PoolAllocator value_pool{value_pool_buffer, value_pool_buffer_size};
    Document document{&value_pool};
    bool keep_number_text = false;
};

inline ALWAYS_INLINE RapidJSONParser::Array RapidJSONParser::Element::getArray() const
{
    return *ptr;
}

inline ALWAYS_INLINE RapidJSONParser::Object RapidJSONParser::Element::getObject() const
{
    return *ptr;
}

}
#endif
