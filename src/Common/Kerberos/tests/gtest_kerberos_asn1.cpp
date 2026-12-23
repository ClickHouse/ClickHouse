#include <gtest/gtest.h>

#include <Common/Exception.h>
#include <Common/Kerberos/ASN1.h>

#include <chrono>
#include <limits>
#include <tuple>

namespace DB::ErrorCodes
{
    extern const int KERBEROS_ERROR;
}

using namespace DB;
using namespace DB::Kerberos::ASN1;

namespace
{

String fromHex(std::string_view hex)
{
    String result;
    int high = -1;
    for (char c : hex)
    {
        int value;
        if (c >= '0' && c <= '9')
            value = c - '0';
        else if (c >= 'a' && c <= 'f')
            value = c - 'a' + 10;
        else if (c >= 'A' && c <= 'F')
            value = c - 'A' + 10;
        else
            continue;
        if (high < 0)
        {
            high = value;
        }
        else
        {
            result.push_back(static_cast<char>(high * 16 + value));
            high = -1;
        }
    }
    EXPECT_EQ(high, -1);
    return result;
}

String toHex(std::string_view bytes)
{
    static constexpr char digits[] = "0123456789ABCDEF";
    String result;
    for (char c : bytes)
    {
        auto byte = static_cast<UInt8>(c);
        result.push_back(digits[byte >> 4]);
        result.push_back(digits[byte & 0xF]);
    }
    return result;
}

template <typename F>
void expectKerberosError(F && f)
{
    try
    {
        f();
        ADD_FAILURE() << "expected an exception";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::KERBEROS_ERROR) << e.message();
    }
}

String encodeInteger(Int64 value)
{
    Writer writer;
    writer.writeInteger(value);
    return toHex(writer.data());
}

Int64 decodeInteger(std::string_view hex)
{
    String bytes = fromHex(hex);
    Reader reader(bytes);
    Int64 value = reader.readInteger("test");
    reader.expectEnd("test");
    return value;
}

}

TEST(KerberosASN1, IntegerEncoding)
{
    EXPECT_EQ(encodeInteger(0), "020100");
    EXPECT_EQ(encodeInteger(5), "020105");
    EXPECT_EQ(encodeInteger(127), "02017F");
    EXPECT_EQ(encodeInteger(128), "02020080");
    EXPECT_EQ(encodeInteger(256), "02020100");
    EXPECT_EQ(encodeInteger(123456), "020301E240");
    EXPECT_EQ(encodeInteger(-1), "0201FF");
    EXPECT_EQ(encodeInteger(-5), "0201FB");
    EXPECT_EQ(encodeInteger(-128), "020180");
    EXPECT_EQ(encodeInteger(-129), "0202FF7F");
    EXPECT_EQ(encodeInteger(0xFFFFFFFFLL), "020500FFFFFFFF");
    EXPECT_EQ(encodeInteger(std::numeric_limits<Int64>::max()), "02087FFFFFFFFFFFFFFF");
    EXPECT_EQ(encodeInteger(std::numeric_limits<Int64>::min()), "02088000000000000000");
}

TEST(KerberosASN1, IntegerRoundTrip)
{
    for (Int64 value : {Int64(0), Int64(1), Int64(-1), Int64(127), Int64(128), Int64(-128), Int64(-129), Int64(32767),
             Int64(32768), Int64(-32768), Int64(-32769), Int64(0x7FFFFFFF), Int64(0x80000000), Int64(-0x80000000LL),
             std::numeric_limits<Int64>::max(), std::numeric_limits<Int64>::min()})
        EXPECT_EQ(decodeInteger(encodeInteger(value)), value) << value;
    for (int shift = 0; shift < 63; ++shift)
    {
        Int64 value = Int64(1) << shift;
        EXPECT_EQ(decodeInteger(encodeInteger(value)), value);
        EXPECT_EQ(decodeInteger(encodeInteger(-value)), -value);
        EXPECT_EQ(decodeInteger(encodeInteger(value - 1)), value - 1);
    }
}

TEST(KerberosASN1, IntegerMalformed)
{
    expectKerberosError([] { decodeInteger("0200"); });
    expectKerberosError([] { decodeInteger("02020001"); });
    expectKerberosError([] { decodeInteger("02020000"); });
    expectKerberosError([] { decodeInteger("0202FFFF"); });
    expectKerberosError([] { decodeInteger("0202FF80"); });
    expectKerberosError([] { decodeInteger("0209008000000000000000"); });
    expectKerberosError([] { decodeInteger("0209010000000000000000"); });
    /// Constructed INTEGER.
    expectKerberosError([] { decodeInteger("2203020101"); });
    /// Wrong tag.
    expectKerberosError([] { decodeInteger("0A0101"); });
    expectKerberosError([] { decodeInteger("02"); });
    expectKerberosError([] { decodeInteger(""); });
}

TEST(KerberosASN1, IntegerRanges)
{
    auto read = [](std::string_view hex, auto method)
    {
        String bytes = fromHex(hex);
        Reader reader(bytes);
        auto value = (reader.*method)("test");
        reader.expectEnd("test");
        return value;
    };

    EXPECT_EQ(read("02047FFFFFFF", &Reader::readInt32), std::numeric_limits<Int32>::max());
    EXPECT_EQ(read("020480000000", &Reader::readInt32), std::numeric_limits<Int32>::min());
    expectKerberosError([&] { read("02050080000000", &Reader::readInt32); });
    expectKerberosError([&] { read("0205FF7FFFFFFF", &Reader::readInt32); });

    EXPECT_EQ(read("020500FFFFFFFF", &Reader::readUInt32), 0xFFFFFFFFU);
    EXPECT_EQ(read("020100", &Reader::readUInt32), 0U);
    expectKerberosError([&] { read("0201FF", &Reader::readUInt32); });
    expectKerberosError([&] { read("02050100000000", &Reader::readUInt32); });

    /// Sequence numbers and nonces of some implementations are negative.
    EXPECT_EQ(read("0201FF", &Reader::readUInt32AllowingNegative), 0xFFFFFFFFU);
    EXPECT_EQ(read("0204FF000000", &Reader::readUInt32AllowingNegative), 0xFF000000U);
    EXPECT_EQ(read("020500FF000000", &Reader::readUInt32AllowingNegative), 0xFF000000U);
    EXPECT_EQ(read("020480000000", &Reader::readUInt32AllowingNegative), 0x80000000U);
    expectKerberosError([&] { read("0205FF7FFFFFFF", &Reader::readUInt32AllowingNegative); });
    expectKerberosError([&] { read("02050100000000", &Reader::readUInt32AllowingNegative); });

    EXPECT_EQ(read("0A0103", &Reader::readEnumerated), 3);
    expectKerberosError([&] { read("020103", &Reader::readEnumerated); });
    Writer writer;
    writer.writeEnumerated(2);
    EXPECT_EQ(toHex(writer.data()), "0A0102");
}

TEST(KerberosASN1, Lengths)
{
    for (size_t size : {size_t(0), size_t(1), size_t(127), size_t(128), size_t(255), size_t(256), size_t(300), size_t(65535), size_t(65536)})
    {
        String value(size, 'x');
        Writer writer;
        writer.writeOctetString(value);
        const String & encoded = writer.data();
        String expected_header;
        if (size < 128)
            expected_header = fmt::format("04{:02X}", size);
        else if (size < 256)
            expected_header = fmt::format("0481{:02X}", size);
        else if (size < 65536)
            expected_header = fmt::format("0482{:04X}", size);
        else
            expected_header = fmt::format("0483{:06X}", size);
        EXPECT_EQ(toHex(encoded.substr(0, encoded.size() - size)), expected_header);

        Reader reader(encoded);
        EXPECT_EQ(reader.readOctetString("test"), value);
        EXPECT_TRUE(reader.empty());
    }

    auto read = [](std::string_view hex)
    {
        String bytes = fromHex(hex);
        Reader reader(bytes);
        reader.readOctetString("test");
        reader.expectEnd("test");
    };
    read("0400");
    read("048180" + String(256, 'A'));
    /// Indefinite length.
    expectKerberosError([&] { read("0480000000"); });
    expectKerberosError([&] { read("3080020101 0000"); });
    /// Non-minimal lengths.
    expectKerberosError([&] { read("04810141"); });
    expectKerberosError([&] { read("0481" "7F" + String(254, 'A')); });
    expectKerberosError([&] { read("0482000141"); });
    expectKerberosError([&] { read("048200" "80" + String(256, 'A')); });
    /// Length beyond the input, including huge lengths.
    expectKerberosError([&] { read("040241"); });
    expectKerberosError([&] { read("0484FFFFFFFF41"); });
    expectKerberosError([&] { read("04847FFFFFFF41"); });
    expectKerberosError([&] { read("0485010000000041"); });
    expectKerberosError([&] { read("0488FFFFFFFFFFFFFFFF41"); });
    /// The reserved length octet.
    expectKerberosError([&] { read("04FF"); });
    /// Truncated length.
    expectKerberosError([&] { read("0482"); });
    expectKerberosError([&] { read("0482 01"); });
    expectKerberosError([&] { read("04"); });
    /// Trailing bytes.
    expectKerberosError([&] { read("040141 00"); });
}

TEST(KerberosASN1, Tags)
{
    Writer writer;
    writer.writeConstructed(TagClass::Context, 31, [](Writer & inner) { inner.writeInteger(1); });
    writer.writeConstructed(TagClass::Application, 200, [](Writer & inner) { inner.writeInteger(2); });
    writer.writeConstructed(TagClass::Private, 30, [](Writer &) {});
    writer.writeConstructed(TagClass::Context, MAX_TAG_NUMBER, [](Writer &) {});
    EXPECT_EQ(toHex(writer.data()), "BF1F03020101" "7F814803020102" "FE00" "BFFFFF7F00");

    Reader reader(writer.data());
    Reader first = reader.readContext(31, "first");
    EXPECT_EQ(first.readInteger("first"), 1);
    first.expectEnd("first");
    EXPECT_TRUE(reader.nextIs(TagClass::Application, 200, "second"));
    Reader second = reader.readApplication(200, "second");
    EXPECT_EQ(second.readInteger("second"), 2);
    EXPECT_TRUE(reader.readConstructed(TagClass::Private, 30, "third").empty());
    EXPECT_TRUE(reader.readContext(MAX_TAG_NUMBER, "fourth").empty());
    EXPECT_TRUE(reader.empty());
    EXPECT_FALSE(reader.peekTag("end").has_value());

    auto read = [](std::string_view hex)
    {
        String bytes = fromHex(hex);
        Reader element_reader(bytes);
        element_reader.readElement("test");
        element_reader.expectEnd("test");
    };
    read("BF1F00");
    /// Non-minimal high tag numbers.
    expectKerberosError([&] { read("BF1E00"); });
    expectKerberosError([&] { read("BF801F00"); });
    expectKerberosError([&] { read("BF0000"); });
    /// Truncated and too large tag numbers.
    expectKerberosError([&] { read("BF"); });
    expectKerberosError([&] { read("BF81"); });
    expectKerberosError([&] { read("BF8080808001 00"); });
    expectKerberosError([&] { read("BFFFFFFF7F00"); });

    /// The tag must match exactly, including the constructed bit.
    String bytes = fromHex("A0 03 020101");
    Reader context(bytes);
    expectKerberosError([&] { Reader copy = context; copy.readContext(1, "test"); });
    expectKerberosError([&] { Reader copy = context; copy.readApplication(0, "test"); });
    expectKerberosError([&] { Reader copy = context; copy.readElement(Tag{TagClass::Context, false, 0}, "test"); });
    String primitive = fromHex("80 01 00");
    expectKerberosError([&] { Reader copy(primitive); copy.readContext(0, "test"); });
}

TEST(KerberosASN1, Flags)
{
    Writer writer;
    writer.writeFlags(0xFEDCBA98);
    writer.writeFlags(0);
    EXPECT_EQ(toHex(writer.data()), "030500FEDCBA98" "03050000000000");
    Reader reader(writer.data());
    EXPECT_EQ(reader.readFlags("test"), 0xFEDCBA98U);
    EXPECT_EQ(reader.readFlags("test"), 0U);

    auto read = [](std::string_view hex)
    {
        String bytes = fromHex(hex);
        Reader flags_reader(bytes);
        UInt32 value = flags_reader.readFlags("test");
        flags_reader.expectEnd("test");
        return value;
    };
    /// Shorter and longer bit strings, as MIT accepts them.
    EXPECT_EQ(read("030100"), 0U);
    EXPECT_EQ(read("03020080"), 0x80000000U);
    EXPECT_EQ(read("03020780"), 0x80000000U);
    EXPECT_EQ(read("0303065040"), 0x50400000U);
    EXPECT_EQ(read("030600FEDCBA98FF"), 0xFEDCBA98U);
    EXPECT_EQ(read("030601FEDCBA98FE"), 0xFEDCBA98U);
    expectKerberosError([&] { read("0300"); });
    expectKerberosError([&] { read("030101"); });
    expectKerberosError([&] { read("03020881"); });
    /// Unused bits must be zero in DER.
    expectKerberosError([&] { read("03020181"); });
    expectKerberosError([&] { read("030507FEDCBA98"); });
    expectKerberosError([&] { read("2307030500FEDCBA98"); });
}

TEST(KerberosASN1, Strings)
{
    Writer writer;
    writer.writeGeneralString("ATHENA.MIT.EDU");
    writer.writeOctetString(std::string_view("a\0b", 3));
    writer.writeGeneralString("");
    EXPECT_EQ(toHex(writer.data()), "1B0E415448454E412E4D49542E454455" "0403610062" "1B00");

    Reader reader(writer.data());
    EXPECT_EQ(reader.readGeneralString("test"), "ATHENA.MIT.EDU");
    EXPECT_EQ(reader.readOctetString("test"), String("a\0b", 3));
    EXPECT_EQ(reader.readGeneralString("test"), "");
    reader.expectEnd("test");

    /// Non-ASCII bytes are kept, NUL bytes are refused.
    String utf8 = fromHex("1B04C3A9C3A9");
    EXPECT_EQ(Reader(utf8).readGeneralString("test"), "\xC3\xA9\xC3\xA9");
    String with_nul = fromHex("1B03610062");
    expectKerberosError([&] { Reader(with_nul).readGeneralString("test"); });
    expectKerberosError([] { Writer().writeGeneralString(std::string_view("a\0b", 3)); });
    /// Other string types and constructed strings are refused.
    String utf8_string = fromHex("0C0161");
    expectKerberosError([&] { Reader(utf8_string).readGeneralString("test"); });
    String constructed = fromHex("2403040161");
    expectKerberosError([&] { Reader(constructed).readOctetString("test"); });
}

TEST(KerberosASN1, GeneralizedTime)
{
    EXPECT_EQ(formatGeneralizedTime(771228197), "19940610060317Z");
    EXPECT_EQ(parseGeneralizedTime("19940610060317Z", "test"), 771228197);
    EXPECT_EQ(formatGeneralizedTime(0), "19700101000000Z");
    EXPECT_EQ(parseGeneralizedTime("19700101000000Z", "test"), 0);
    EXPECT_EQ(formatGeneralizedTime(-1), "19691231235959Z");
    EXPECT_EQ(formatGeneralizedTime(951782400), "20000229000000Z");
    EXPECT_EQ(formatGeneralizedTime(2147483647), "20380119031407Z");
    EXPECT_EQ(formatGeneralizedTime(2147483648), "20380119031408Z");
    EXPECT_EQ(formatGeneralizedTime(4102444800), "21000101000000Z");
    EXPECT_EQ(formatGeneralizedTime(253402300799), "99991231235959Z");
    EXPECT_EQ(formatGeneralizedTime(-62167219200), "00000101000000Z");
    EXPECT_EQ(parseGeneralizedTime("99991231235959Z", "test"), 253402300799);
    EXPECT_EQ(parseGeneralizedTime("00000101000000Z", "test"), -62167219200);
    EXPECT_EQ(parseGeneralizedTime("20240229120000Z", "test"), 1709208000);
    expectKerberosError([] { formatGeneralizedTime(253402300800); });
    expectKerberosError([] { formatGeneralizedTime(-62167219201); });
    expectKerberosError([] { formatGeneralizedTime(std::numeric_limits<Int64>::min()); });

    /// Cross check against `std::chrono` calendar arithmetic.
    for (Int64 seconds = -62167219200; seconds < 253402300799; seconds += 987654321 + seconds % 7777)
    {
        String text = formatGeneralizedTime(seconds);
        EXPECT_EQ(parseGeneralizedTime(text, "test"), seconds) << text;
        auto time_point = std::chrono::sys_seconds(std::chrono::seconds(seconds));
        auto days = std::chrono::floor<std::chrono::days>(time_point);
        std::chrono::year_month_day date(days);
        std::chrono::hh_mm_ss time_of_day(time_point - days);
        String expected = fmt::format("{:04}{:02}{:02}{:02}{:02}{:02}Z", static_cast<int>(date.year()),
            static_cast<unsigned>(date.month()), static_cast<unsigned>(date.day()), time_of_day.hours().count(),
            time_of_day.minutes().count(), time_of_day.seconds().count());
        EXPECT_EQ(text, expected);
    }

    for (std::string_view bad : {"19940610060317", "19940610060317z", "1994061006031Z", "199406100603170Z",
             "19940610060317.5Z", "19940610060317+0000", "19941310060317Z", "19940010060317Z", "19940600060317Z",
             "19940631060317Z", "19940610240000Z", "19940610236000Z", "19940610235960Z", "20230229000000Z",
             "21000229000000Z", "1994061006031 Z", "-1940610060317Z", "1994O610060317Z", ""})
        expectKerberosError([&] { parseGeneralizedTime(bad, "test"); });
    EXPECT_EQ(parseGeneralizedTime("20000229000000Z", "test"), 951782400);

    Writer writer;
    writer.writeGeneralizedTime(771228197);
    EXPECT_EQ(toHex(writer.data()), "180F31393934303631303036303331375A");
    Reader reader(writer.data());
    EXPECT_EQ(reader.readGeneralizedTime("test"), 771228197);
    String constructed = fromHex("380F31393934303631303036303331375A");
    expectKerberosError([&] { Reader(constructed).readGeneralizedTime("test"); });
}

TEST(KerberosASN1, ObjectIdentifier)
{
    EXPECT_EQ(objectIdentifierToString(ObjectIdentifier::KERBEROS_5), "1.2.840.113554.1.2.2");
    EXPECT_EQ(objectIdentifierToString(ObjectIdentifier::KERBEROS_5_MICROSOFT), "1.2.840.48018.1.2.2");
    EXPECT_EQ(objectIdentifierToString(ObjectIdentifier::SPNEGO), "1.3.6.1.5.5.2");
    EXPECT_EQ(objectIdentifierToString(fromHex("8837")), "2.999");

    Writer writer;
    writer.writeObjectIdentifier(ObjectIdentifier::KERBEROS_5);
    EXPECT_EQ(toHex(writer.data()), "06092A864886F712010202");
    Reader reader(writer.data());
    EXPECT_EQ(reader.readObjectIdentifier("test"), ObjectIdentifier::KERBEROS_5);
    EXPECT_NE(ObjectIdentifier::KERBEROS_5, ObjectIdentifier::KERBEROS_5_MICROSOFT);

    for (std::string_view bad : {"0600", "060186", "06022A86", "06032A8001", "060B2AFFFFFFFFFFFFFFFFFF01"})
    {
        String bytes = fromHex(bad);
        expectKerberosError([&] { Reader(bytes).readObjectIdentifier("test"); });
    }
    expectKerberosError([] { Writer().writeObjectIdentifier("\x86"); });
    expectKerberosError([] { objectIdentifierToString(""); });
}

TEST(KerberosASN1, Remaining)
{
    /// RFC 2743 framing: `[APPLICATION 0]` with the mechanism OID followed by a token that is not DER.
    Writer writer;
    writer.writeApplication(0, [](Writer & token)
    {
        token.writeObjectIdentifier(ObjectIdentifier::KERBEROS_5);
        token.writeRaw(std::string_view("\x01\x00raw", 5));
    });
    EXPECT_EQ(toHex(writer.data()), "601006092A864886F7120102020100726177");
    Reader reader(writer.data());
    Reader token = reader.readApplication(0, "token");
    reader.expectEnd("token");
    EXPECT_EQ(token.readObjectIdentifier("mechanism"), ObjectIdentifier::KERBEROS_5);
    EXPECT_EQ(token.readRemaining(), std::string_view("\x01\x00raw", 5));
    EXPECT_TRUE(token.empty());
}

TEST(KerberosASN1, WriteEncoded)
{
    Writer writer;
    writer.writeEncoded(fromHex("020105"));
    EXPECT_EQ(toHex(writer.data()), "020105");
    expectKerberosError([] { Writer().writeEncoded(fromHex("020105 00")); });
    expectKerberosError([] { Writer().writeEncoded(fromHex("0201")); });
    expectKerberosError([] { Writer().writeEncoded(""); });
}

TEST(KerberosASN1, NestingDepth)
{
    auto nested = [](size_t depth)
    {
        String encoded = fromHex("020101");
        for (size_t i = 0; i < depth; ++i)
        {
            Writer writer;
            writer.writeElement(Tag{TagClass::Universal, true, UniversalTag::SEQUENCE}, encoded);
            encoded = writer.release();
        }
        return encoded;
    };

    auto descend = [](const String & encoded)
    {
        Reader reader(encoded);
        size_t levels = 0;
        while (reader.nextIs(TagClass::Universal, UniversalTag::SEQUENCE, "test"))
        {
            reader = reader.readSequence("test");
            ++levels;
            EXPECT_EQ(reader.depth(), levels);
        }
        EXPECT_EQ(reader.readInteger("test"), 1);
        return levels;
    };

    EXPECT_EQ(descend(nested(MAX_NESTING_DEPTH)), MAX_NESTING_DEPTH);
    expectKerberosError([&] { descend(nested(MAX_NESTING_DEPTH + 1)); });
    expectKerberosError([&] { descend(nested(1000)); });
}

TEST(KerberosASN1, FieldReader)
{
    auto make = [](std::string_view fields_hex)
    {
        Writer writer;
        writer.writeElement(Tag{TagClass::Universal, true, UniversalTag::SEQUENCE}, fromHex(fields_hex));
        return writer.release();
    };
    auto parse = [](const String & encoded)
    {
        Reader reader(encoded);
        FieldReader fields(reader.readSequence("Test"), "Test");
        reader.expectEnd("Test");
        Int32 first = fields.required(0, "Test.first", &Reader::readInt32);
        std::optional<String> second = fields.optional(1, "Test.second", &Reader::readOctetString);
        Int64 third = fields.required(3, "Test.third", [](Reader & field) { return field.readInteger("Test.third"); });
        fields.finish();
        return std::tuple{first, second, third};
    };

    auto [first, second, third] = parse(make("A003020107 A10404026869 A303020109"));
    EXPECT_EQ(first, 7);
    EXPECT_EQ(second, "hi");
    EXPECT_EQ(third, 9);

    auto without_optional = parse(make("A003020107 A303020109"));
    EXPECT_FALSE(std::get<1>(without_optional).has_value());

    /// Unknown trailing fields with higher numbers are skipped, also when they are not DER we understand.
    auto extended = parse(make("A003020107 A303020109 A4020500 BF1F03040100 BF2000"));
    EXPECT_EQ(std::get<2>(extended), 9);

    /// Missing mandatory fields.
    expectKerberosError([&] { parse(make("A10404026869 A303020109")); });
    expectKerberosError([&] { parse(make("A003020107")); });
    expectKerberosError([&] { parse(make("")); });
    /// Unknown field between known ones, out of order, repeated.
    expectKerberosError([&] { parse(make("A003020107 A20100 A303020109")); });
    expectKerberosError([&] { parse(make("A10404026869 A003020107 A303020109")); });
    expectKerberosError([&] { parse(make("A003020107 A003020107 A303020109")); });
    expectKerberosError([&] { parse(make("A003020107 A303020109 A303020109")); });
    expectKerberosError([&] { parse(make("A003020107 A303020109 A5020500 A4020500")); });
    /// Trailing elements that are not context tagged, or primitive.
    expectKerberosError([&] { parse(make("A003020107 A303020109 020101")); });
    expectKerberosError([&] { parse(make("A003020107 A303020109 840100")); });
    expectKerberosError([&] { parse(make("A003020107 A303020109 00")); });
    /// A field with two elements, an empty field, a primitive field.
    expectKerberosError([&] { parse(make("A006020107020107 A303020109")); });
    expectKerberosError([&] { parse(make("A000 A303020109")); });
    expectKerberosError([&] { parse(make("800107 A303020109")); });
    /// Wrong type inside a field.
    expectKerberosError([&] { parse(make("A0030401FF A303020109")); });
}

TEST(KerberosASN1, TruncationAndCorruption)
{
    Writer writer;
    writer.writeApplication(1, [](Writer & application)
    {
        application.writeSequence([](Writer & sequence)
        {
            sequence.writeContext(0, [](Writer & field) { field.writeInteger(5); });
            sequence.writeContext(1, [](Writer & field) { field.writeGeneralString("EXAMPLE.COM"); });
            sequence.writeContext(2, [](Writer & field) { field.writeOctetString(String(200, 'c')); });
            sequence.writeContext(3, [](Writer & field) { field.writeGeneralizedTime(771228197); });
            sequence.writeContext(4, [](Writer & field) { field.writeFlags(0x40000000); });
        });
    });
    const String encoded = writer.release();

    auto parse = [](std::string_view bytes)
    {
        Reader reader(bytes);
        Reader application = reader.readApplication(1, "Test");
        reader.expectEnd("Test");
        FieldReader fields(application.readSequence("Test"), "Test");
        application.expectEnd("Test");
        fields.required(0, "a", &Reader::readInteger);
        fields.required(1, "b", &Reader::readGeneralString);
        fields.required(2, "c", &Reader::readOctetString);
        fields.required(3, "d", &Reader::readGeneralizedTime);
        fields.required(4, "e", &Reader::readFlags);
        fields.finish();
    };
    parse(encoded);

    for (size_t size = 0; size < encoded.size(); ++size)
    {
        /// A copy of exactly this size, so that the sanitizers catch reads past the end.
        String truncated(encoded.data(), size);
        expectKerberosError([&] { parse(truncated); });
    }
    expectKerberosError([&] { parse(encoded + '\0'); });

    /// Flipping a byte must either throw or give a valid parse, never anything else.
    for (size_t position = 0; position < encoded.size(); ++position)
    {
        for (UInt8 value : {UInt8(0x00), UInt8(0x80), UInt8(0xFF), UInt8(0x1F), UInt8(0x30)})
        {
            String corrupted = encoded;
            corrupted[position] = static_cast<char>(value);
            try
            {
                parse(corrupted);
            }
            catch (const Exception & e)
            {
                EXPECT_EQ(e.code(), ErrorCodes::KERBEROS_ERROR);
            }
        }
    }
}

TEST(KerberosASN1, WriteElementFromOwnOutput)
{
    /// The contents point into the output, which grows while the header is written.
    for (size_t size : {1, 15, 22, 23, 127, 128, 1000, 70000})
    {
        Writer writer;
        writer.writeOctetString(String(size, 'k'));
        const String before = writer.data();
        writer.writeElement(Tag{TagClass::Universal, false, UniversalTag::OCTET_STRING}, writer.data());

        Writer expected;
        expected.writeOctetString(String(size, 'k'));
        expected.writeElement(Tag{TagClass::Universal, false, UniversalTag::OCTET_STRING}, before);
        EXPECT_EQ(writer.data(), expected.data());
    }
}
