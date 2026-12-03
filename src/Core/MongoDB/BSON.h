#pragma once

#include <Common/StringWithMemoryTracking.h>
#include <Formats/BSONTypes.h>
#include <base/types.h>

#include <array>
#include <iterator>
#include <optional>
#include <string_view>
#include <utility>

/// BSON documents as they are exchanged with a MongoDB server: non-owning views for reading,
/// and builders that produce owned documents. See https://bsonspec.org/spec.html
///
/// Documents come from the network, so every length and terminator is checked before the bytes are used.
/// A malformed document is reported with an exception of type `INCORRECT_DATA`.

namespace DB
{
class WriteBuffer;
}

namespace DB::BSON
{

class DocumentView;

/// The identifier that MongoDB assigns to a document: a timestamp, a random value of the process, and a counter.
struct ObjectId
{
    std::array<UInt8, BSON_OBJECT_ID_SIZE> bytes{};

    /// A new identifier, unique for this process.
    static ObjectId generate();

    /// From 24 hexadecimal digits. `parse` throws `BAD_ARGUMENTS` for anything else.
    static ObjectId parse(std::string_view hex);
    static bool tryParse(std::string_view hex, ObjectId & result);

    /// 24 lowercase hexadecimal digits.
    [[nodiscard]] String toString() const;

    /// The time when the identifier was generated, in seconds since the epoch.
    [[nodiscard]] UInt32 getTimestamp() const;

    /// The order of the bytes, which is the order of the timestamps for the identifiers of different seconds.
    auto operator<=>(const ObjectId &) const = default;
};

/// A decimal floating point number of IEEE 754-2008 (`decimal128`) in the binary integer decimal encoding:
/// up to 34 decimal digits and a decimal exponent from -6176 to 6111.
struct Decimal128
{
    UInt64 low = 0;
    UInt64 high = 0;

    /// Accepts `[+-]digits[.digits][E[+-]digits]`, `Infinity`, `Inf` and `NaN` (case-insensitive).
    /// Throws `BAD_ARGUMENTS` if the text is not a number, or if the number cannot be represented exactly.
    static Decimal128 parse(std::string_view text);
    /// Like `parse`, but returns false instead of throwing.
    static bool tryParse(std::string_view text, Decimal128 & result);

    /// The shortest of the plain and the scientific notation that keeps all digits, for example
    /// `1.50`, `1.2E+10`, `-Infinity`, `NaN`.
    [[nodiscard]] String toString() const;

    bool operator==(const Decimal128 &) const = default;
};

struct Binary
{
    UInt8 subtype = 0;
    std::string_view data;
};

/// The internal MongoDB timestamp (used in the oplog), not to be confused with the date type.
struct Timestamp
{
    UInt32 increment = 0;
    UInt32 seconds = 0;
};

struct Regex
{
    std::string_view pattern;
    std::string_view options;
};

struct DBPointer
{
    std::string_view collection;
    ObjectId id;
};

/// One element of a document or of an array: a type, a name and a value. Does not own the bytes.
class Element
{
public:
    Element(BSONType type_, std::string_view name_, std::string_view value_) : element_type(type_), element_name(name_), value(value_) { }

    [[nodiscard]] BSONType type() const { return element_type; }
    [[nodiscard]] std::string_view name() const { return element_name; }

    /// The getters throw `INCORRECT_DATA` if the element has another type.
    [[nodiscard]] Float64 getDouble() const;
    [[nodiscard]] std::string_view getString() const;
    [[nodiscard]] DocumentView getDocument() const;
    [[nodiscard]] DocumentView getArray() const;
    [[nodiscard]] Binary getBinary() const;
    [[nodiscard]] ObjectId getObjectId() const;
    [[nodiscard]] bool getBool() const;
    /// Milliseconds since the epoch.
    [[nodiscard]] Int64 getDateTime() const;
    [[nodiscard]] Regex getRegex() const;
    [[nodiscard]] DBPointer getDBPointer() const;
    [[nodiscard]] std::string_view getJavaScriptCode() const;
    [[nodiscard]] std::string_view getSymbol() const;
    /// The code and the scope (a document with the variables) of the `JavaScript code w/ scope` type.
    [[nodiscard]] std::pair<std::string_view, DocumentView> getJavaScriptCodeWithScope() const;
    [[nodiscard]] Int32 getInt32() const;
    [[nodiscard]] Timestamp getTimestamp() const;
    [[nodiscard]] Int64 getInt64() const;
    [[nodiscard]] Decimal128 getDecimal128() const;

    [[nodiscard]] bool isNumber() const;
    /// The value of `Int32`, `Int64`, `Bool`, or of a `Double` that is an integer. Servers are not consistent
    /// about the numeric type of the fields of their replies. Throws `INCORRECT_DATA` for other types
    /// and for a `Double` with a fraction: the numbers of the protocol are not rounded.
    [[nodiscard]] Int64 getNumberAsInt64() const;
    /// For the flags of the protocol, such as `ok` of a reply: `Bool` as is, numbers are true if nonzero.
    /// A value of any other type is not a flag, and it is false: a reply with `ok: "denied"` is not a success.
    [[nodiscard]] bool isTrue() const;

    /// The encoded value, without the type and the name.
    [[nodiscard]] std::string_view rawValue() const { return value; }

    /// Appends the value in the format of `DocumentView::toJSON`.
    void writeJSON(WriteBuffer & out) const;

private:
    void checkType(BSONType expected) const;

    BSONType element_type;
    std::string_view element_name;
    std::string_view value;
};

/// A document or an array (an array is a document whose names are the decimal indices). Does not own the bytes.
class DocumentView
{
public:
    /// The empty document.
    DocumentView();

    /// Checks only the length and the terminator of the document itself.
    /// The elements are checked while they are iterated.
    explicit DocumentView(std::string_view data_);

    /// For a document whose length and terminator are already checked.
    struct Unchecked {};
    DocumentView(std::string_view data_, Unchecked) : bytes(data_) { }

    /// The encoded document, with its length and terminator.
    [[nodiscard]] std::string_view data() const { return bytes; }

    /// True if there are no elements.
    [[nodiscard]] bool empty() const { return bytes.size() == 5; }

    class Iterator
    {
    public:
        using iterator_category = std::forward_iterator_tag;
        using value_type = Element;
        using difference_type = std::ptrdiff_t;
        using pointer = const Element *;
        using reference = const Element &;

        Iterator() = default;

        reference operator*() const { return *element; }
        pointer operator->() const { return &*element; }
        Iterator & operator++();
        bool operator==(const Iterator & other) const { return position == other.position; }

    private:
        friend class DocumentView;
        Iterator(std::string_view document_, size_t position_);
        void parse();

        std::string_view document;
        /// The offset of the type byte of the current element, or of the terminator of the document.
        size_t position = 0;
        size_t next_position = 0;
        std::optional<Element> element;
    };

    [[nodiscard]] Iterator begin() const;
    [[nodiscard]] Iterator end() const;

    /// The first element with this name.
    [[nodiscard]] std::optional<Element> find(std::string_view name) const;

    /// Like `find`, but throws `INCORRECT_DATA` if there is no such element.
    [[nodiscard]] Element at(std::string_view name) const;

    /// The MongoDB Extended JSON in its legacy form, with the spacing that the MongoDB tools use:
    /// `{ "a" : 1, "b" : [ 1, 2 ], "c" : { "$date" : 1577836800000 } }`. It is meant for logs.
    [[nodiscard]] String toJSON(bool is_array = false) const;
    void writeJSON(WriteBuffer & out, bool is_array = false) const;

private:
    std::string_view bytes;
};

/// An owned document or array.
/// A document can be as large as a server likes to send, so its memory is allocated with the allocator that
/// throws when a memory limit is exceeded, unlike the allocator of `String`, which only counts the memory.
class Document
{
public:
    /// The empty document.
    Document() = default;

    /// Takes the encoded document. Checks the length and the terminator.
    explicit Document(StringWithMemoryTracking && data_);

    /// Takes a buffer that holds the encoded document at the given position, to avoid copying it out of a message.
    Document(StringWithMemoryTracking && buffer, size_t offset_, size_t length_);

    Document(const Document &) = default;
    Document & operator=(const Document &) = default;
    Document(Document && other) noexcept;
    Document & operator=(Document && other) noexcept;

    [[nodiscard]] DocumentView view() const { return DocumentView(data(), DocumentView::Unchecked{}); }
    operator DocumentView() const { return view(); } /// NOLINT(google-explicit-constructor)

    [[nodiscard]] std::string_view data() const;
    [[nodiscard]] bool empty() const { return length <= 5; }

    [[nodiscard]] DocumentView::Iterator begin() const { return view().begin(); }
    [[nodiscard]] DocumentView::Iterator end() const { return view().end(); }
    [[nodiscard]] std::optional<Element> find(std::string_view name) const { return view().find(name); }
    [[nodiscard]] Element at(std::string_view name) const { return view().at(name); }
    [[nodiscard]] String toJSON(bool is_array = false) const { return view().toJSON(is_array); }

private:
    StringWithMemoryTracking bytes;
    size_t offset = 0;
    /// Zero stands for the empty document, which needs no storage.
    size_t length = 0;
};

/// Appends elements to a document. `build` returns the document and leaves the builder empty.
class DocumentBuilder
{
public:
    DocumentBuilder();

    DocumentBuilder & addDouble(std::string_view name, Float64 value);
    DocumentBuilder & addString(std::string_view name, std::string_view value);
    DocumentBuilder & addDocument(std::string_view name, const DocumentView & value);
    DocumentBuilder & addArray(std::string_view name, const DocumentView & value);
    DocumentBuilder & addBinary(std::string_view name, std::string_view value, UInt8 subtype = 0);
    DocumentBuilder & addObjectId(std::string_view name, const ObjectId & value);
    DocumentBuilder & addBool(std::string_view name, bool value);
    /// Milliseconds since the epoch.
    DocumentBuilder & addDateTime(std::string_view name, Int64 value);
    DocumentBuilder & addNull(std::string_view name);
    DocumentBuilder & addInt32(std::string_view name, Int32 value);
    DocumentBuilder & addInt64(std::string_view name, Int64 value);
    DocumentBuilder & addDecimal128(std::string_view name, const Decimal128 & value);
    DocumentBuilder & addMinKey(std::string_view name);
    DocumentBuilder & addMaxKey(std::string_view name);

    /// Copies an element of another document, with its name.
    DocumentBuilder & addElement(const Element & element);
    /// Copies all elements of another document.
    DocumentBuilder & addElements(const DocumentView & document);

    [[nodiscard]] bool empty() const { return bytes.size() == 4; }

    /// The size of the document that `build` would return, in bytes.
    [[nodiscard]] size_t size() const { return bytes.size() + 1; }

    Document build();

private:
    friend class ArrayBuilder;

    void addHeader(BSONType type, std::string_view name);

    template <typename T>
    void addLittleEndian(T value);

    /// The length prefix (filled in `build`) and the elements, without the terminator.
    StringWithMemoryTracking bytes;
};

/// Appends elements to an array. `build` returns the array and leaves the builder empty.
class ArrayBuilder
{
public:
    ArrayBuilder & addDouble(Float64 value) { document.addDouble(nextName(), value); return *this; }
    ArrayBuilder & addString(std::string_view value) { document.addString(nextName(), value); return *this; }
    ArrayBuilder & addDocument(const DocumentView & value) { document.addDocument(nextName(), value); return *this; }
    ArrayBuilder & addArray(const DocumentView & value) { document.addArray(nextName(), value); return *this; }
    ArrayBuilder & addBinary(std::string_view value, UInt8 subtype = 0) { document.addBinary(nextName(), value, subtype); return *this; }
    ArrayBuilder & addObjectId(const ObjectId & value) { document.addObjectId(nextName(), value); return *this; }
    ArrayBuilder & addBool(bool value) { document.addBool(nextName(), value); return *this; }
    ArrayBuilder & addDateTime(Int64 value) { document.addDateTime(nextName(), value); return *this; }
    ArrayBuilder & addNull() { document.addNull(nextName()); return *this; }
    ArrayBuilder & addInt32(Int32 value) { document.addInt32(nextName(), value); return *this; }
    ArrayBuilder & addInt64(Int64 value) { document.addInt64(nextName(), value); return *this; }
    ArrayBuilder & addDecimal128(const Decimal128 & value) { document.addDecimal128(nextName(), value); return *this; }
    ArrayBuilder & addMinKey() { document.addMinKey(nextName()); return *this; }
    ArrayBuilder & addMaxKey() { document.addMaxKey(nextName()); return *this; }

    [[nodiscard]] size_t size() const { return count; }
    [[nodiscard]] bool empty() const { return count == 0; }

    Document build();

private:
    std::string_view nextName();

    DocumentBuilder document;
    size_t count = 0;
    char name_buffer[24]{};
};

}
