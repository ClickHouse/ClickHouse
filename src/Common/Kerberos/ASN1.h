#pragma once

#include <base/types.h>

#include <optional>
#include <string_view>
#include <type_traits>
#include <utility>

/// A strict DER reader and a canonical DER writer for the ASN.1 types of Kerberos, GSS token framing and SPNEGO.
/// Every error is an exception with `ErrorCodes::KERBEROS_ERROR` that names what was being parsed.
namespace DB::Kerberos::ASN1
{

enum class TagClass : UInt8
{
    Universal = 0x00,
    Application = 0x40,
    Context = 0x80,
    Private = 0xC0,
};

/// Numbers of the universal tags we use.
namespace UniversalTag
{
    constexpr UInt32 INTEGER = 2;
    constexpr UInt32 BIT_STRING = 3;
    constexpr UInt32 OCTET_STRING = 4;
    constexpr UInt32 OBJECT_IDENTIFIER = 6;
    constexpr UInt32 ENUMERATED = 10;
    constexpr UInt32 SEQUENCE = 16;
    constexpr UInt32 GENERALIZED_TIME = 24;
    constexpr UInt32 GENERAL_STRING = 27;
}

struct Tag
{
    TagClass tag_class = TagClass::Universal;
    bool constructed = false;
    UInt32 number = 0;

    bool operator==(const Tag & other) const = default;
};

/// One DER element. Both views point into the input of the reader.
struct Element
{
    Tag tag;
    /// The content octets.
    std::string_view contents;
    /// The whole element: identifier, length and contents.
    std::string_view encoding;
};

/// Constructed elements nested deeper than this are refused.
constexpr size_t MAX_NESTING_DEPTH = 32;

/// Tag numbers above this are refused.
constexpr UInt32 MAX_TAG_NUMBER = (1U << 21) - 1;

/// Encoded contents (without tag and length) of object identifiers used by Kerberos and SPNEGO.
namespace ObjectIdentifier
{
    /// 1.2.840.113554.1.2.2, the Kerberos 5 GSS-API mechanism (RFC 4121).
    constexpr std::string_view KERBEROS_5{"\x2a\x86\x48\x86\xf7\x12\x01\x02\x02", 9};
    /// 1.2.840.48018.1.2.2, the same mechanism under the OID that old Windows versions use.
    constexpr std::string_view KERBEROS_5_MICROSOFT{"\x2a\x86\x48\x82\xf7\x12\x01\x02\x02", 9};
    /// 1.3.6.1.5.5.2, SPNEGO (RFC 4178).
    constexpr std::string_view SPNEGO{"\x2b\x06\x01\x05\x05\x02", 6};
}

/// Dotted form of encoded object identifier contents, for messages. Throws if the encoding is invalid.
/// Contents longer than 64 bytes are not formatted: only their size is named.
String objectIdentifierToString(std::string_view encoded);

/// `YYYYMMDDHHMMSSZ` to seconds since the epoch and back. Years 0000 to 9999 of the proleptic Gregorian calendar.
Int64 parseGeneralizedTime(std::string_view text, std::string_view what);
String formatGeneralizedTime(Int64 seconds);

/// Reads DER elements one after another from a byte string. Never reads outside of it.
class Reader
{
public:
    /// A reader at nesting depth 0.
    explicit Reader(std::string_view input_) : input(input_) {}

    bool empty() const { return input.empty(); }
    size_t depth() const { return nesting_depth; }

    /// The tag of the next element, `std::nullopt` at the end. Does not consume anything.
    std::optional<Tag> peekTag(std::string_view what) const;

    /// True if the next element has this class and number.
    bool nextIs(TagClass tag_class, UInt32 number, std::string_view what) const;

    /// Reads any element.
    Element readElement(std::string_view what);

    /// Reads an element and checks its tag.
    Element readElement(Tag expected, std::string_view what);

    /// A reader over the contents of a constructed element, one level deeper.
    Reader enter(const Element & element, std::string_view what) const;

    /// Reads a constructed element with this tag and returns a reader over its contents.
    Reader readConstructed(TagClass tag_class, UInt32 number, std::string_view what);
    Reader readSequence(std::string_view what) { return readConstructed(TagClass::Universal, UniversalTag::SEQUENCE, what); }
    Reader readApplication(UInt32 number, std::string_view what) { return readConstructed(TagClass::Application, number, what); }
    /// Explicit tag `[number]`.
    Reader readContext(UInt32 number, std::string_view what) { return readConstructed(TagClass::Context, number, what); }

    Int64 readInteger(std::string_view what);
    Int32 readInt32(std::string_view what);
    /// From 0 to 2^32 - 1.
    UInt32 readUInt32(std::string_view what);
    /// From -2^31 to 2^32 - 1, negative values wrap. Some implementations encode `UInt32` values as `Int32`.
    UInt32 readUInt32AllowingNegative(std::string_view what);
    Int64 readEnumerated(std::string_view what);

    /// BIT STRING as Kerberos flags, bit 0 is the most significant bit of the result.
    /// Like MIT, shorter strings are padded with zero bits and bits after the 32nd are ignored.
    UInt32 readFlags(std::string_view what);

    String readOctetString(std::string_view what);

    /// `GeneralString` (`KerberosString`, `Realm`) as bytes. Like MIT, no character set check, but NUL bytes are refused.
    String readGeneralString(std::string_view what);

    /// `GeneralizedTime` in the form `YYYYMMDDHHMMSSZ` (`KerberosTime`), as seconds since the epoch.
    Int64 readGeneralizedTime(std::string_view what);

    /// The encoded contents of an OBJECT IDENTIFIER, checked to be valid. Compare with `ObjectIdentifier` constants.
    std::string_view readObjectIdentifier(std::string_view what);

    /// Everything that is left, for data that is not DER, such as the inner token of RFC 2743 framing.
    std::string_view readRemaining();

    /// Throws if anything is left.
    void expectEnd(std::string_view what) const;

private:
    Reader(std::string_view input_, size_t nesting_depth_) : input(input_), nesting_depth(nesting_depth_) {}

    std::string_view readPrimitive(UInt32 number, std::string_view what);

    std::string_view input;
    size_t nesting_depth = 0;
};

/// Reads the components of a SEQUENCE in which every component has an explicit context tag `[n]`,
/// as all Kerberos messages do. Components must come in increasing order of `n`.
/// Ask for the fields in increasing order; a field that comes before the one asked for is an error.
/// After the last known field call `finish`: it skips the unknown fields with higher numbers (RFC 4120 extensibility).
class FieldReader
{
public:
    FieldReader(Reader contents_, std::string_view what_) : contents(contents_), what(what_) {}

    /// Contents of the field `[number]`, if it is the next one.
    std::optional<Reader> optionalField(UInt32 number);
    Reader requiredField(UInt32 number);

    /// Reads field `[number]` with `read`, then checks that the field held exactly one element.
    /// `read` is a member function of `Reader` taking the name of the field, as `&Reader::readInt32`,
    /// or a callable taking `Reader &` and optionally the name of the field.
    template <typename Read>
    auto required(UInt32 number, std::string_view field_name, Read && read)
    {
        Reader field = requiredField(number);
        return readSingle(field, field_name, std::forward<Read>(read));
    }

    template <typename Read>
    auto optional(UInt32 number, std::string_view field_name, Read && read)
    {
        std::optional<Reader> field = optionalField(number);
        using Result = decltype(readSingle(*field, field_name, std::forward<Read>(read)));
        if (!field)
            return std::optional<Result>{};
        return std::optional<Result>{readSingle(*field, field_name, std::forward<Read>(read))};
    }

    /// Skips the remaining fields with numbers above every field asked for, then checks that nothing is left.
    void finish();

private:
    template <typename Read>
    static auto readSingle(Reader & field, std::string_view field_name, Read && read)
    {
        if constexpr (std::is_member_function_pointer_v<std::decay_t<Read>>)
        {
            auto value = (field.*read)(field_name);
            field.expectEnd(field_name);
            return value;
        }
        else if constexpr (std::is_invocable_v<Read, Reader &, std::string_view>)
        {
            auto value = read(field, field_name);
            field.expectEnd(field_name);
            return value;
        }
        else
        {
            auto value = read(field);
            field.expectEnd(field_name);
            return value;
        }
    }

    Reader contents;
    std::string_view what;
    /// The highest number asked for so far, -1 at the start.
    Int64 last_number = -1;
};

/// Writes canonical DER: minimal lengths, minimal integers, definite lengths only.
class Writer
{
public:
    void writeInteger(Int64 value);
    void writeUInt32(UInt32 value) { writeInteger(static_cast<Int64>(value)); }
    void writeEnumerated(Int64 value);
    /// Kerberos flags as a BIT STRING of 32 bits.
    void writeFlags(UInt32 flags);
    void writeOctetString(std::string_view value);
    /// Throws on NUL bytes, which the reader refuses.
    void writeGeneralString(std::string_view value);
    void writeGeneralizedTime(Int64 seconds);
    /// Encoded contents of an OBJECT IDENTIFIER, checked to be valid.
    void writeObjectIdentifier(std::string_view encoded);

    /// A primitive or constructed element with these exact contents. `contents` may point into `data`.
    void writeElement(Tag tag, std::string_view contents);

    /// Appends one complete DER element as is, for example the DER of a ticket. Checks that it is exactly one element.
    void writeEncoded(std::string_view element);

    /// Appends bytes that are not DER, such as the inner token of RFC 2743 framing.
    void writeRaw(std::string_view bytes) { output.append(bytes); }

    /// Writes a constructed element whose contents `write_contents(Writer &)` produces.
    template <typename WriteContents>
    void writeConstructed(TagClass tag_class, UInt32 number, WriteContents && write_contents)
    {
        Writer inner;
        write_contents(inner);
        appendConstructed(Tag{tag_class, true, number}, inner);
    }

    template <typename WriteContents>
    void writeSequence(WriteContents && write_contents)
    {
        writeConstructed(TagClass::Universal, UniversalTag::SEQUENCE, std::forward<WriteContents>(write_contents));
    }

    template <typename WriteContents>
    void writeApplication(UInt32 number, WriteContents && write_contents)
    {
        writeConstructed(TagClass::Application, number, std::forward<WriteContents>(write_contents));
    }

    /// Explicit tag `[number]`.
    template <typename WriteContents>
    void writeContext(UInt32 number, WriteContents && write_contents)
    {
        writeConstructed(TagClass::Context, number, std::forward<WriteContents>(write_contents));
    }

    const String & data() const { return output; }
    String release() { return std::move(output); }

private:
    void writeTagAndLength(Tag tag, size_t length);
    /// Appends `inner` as the contents of an element, then wipes it: it may hold keys.
    void appendConstructed(Tag tag, Writer & inner);
    void writeIntegerWithTag(UInt32 number, Int64 value);

    String output;
};

}
