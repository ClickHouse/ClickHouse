#include <Common/Kerberos/ASN1.h>
#include <Common/Kerberos/fuzzers/KerberosFuzzerHelpers.h>

#include <cstdlib>

/// Reads each primitive element of any DER structure with every typed reader. What a reader accepts must encode back to the same bytes.

using namespace DB;
using namespace DB::Kerberos;
using namespace DB::Kerberos::ASN1;

namespace
{

template <typename Read, typename Write>
void checkPrimitive(const Element & element, Read && read, Write && write)
{
    Fuzzing::runCatchingExpected([&]
    {
        Reader reader(element.encoding);
        auto value = read(reader);
        reader.expectEnd("element");
        Writer writer;
        write(writer, value);
        if (writer.data() != element.encoding)
            abort();
    });
}

void walk(Reader & reader)
{
    while (!reader.empty())
    {
        Element element = reader.readElement("element");
        if (element.tag.constructed)
        {
            Reader inner = reader.enter(element, "element");
            walk(inner);
            continue;
        }

        if (element.tag.tag_class != TagClass::Universal)
            continue;
        switch (element.tag.number)
        {
            case UniversalTag::INTEGER:
                checkPrimitive(element, [](Reader & r) { return r.readInteger("INTEGER"); }, [](Writer & w, Int64 v) { w.writeInteger(v); });
                Fuzzing::runCatchingExpected([&]
                {
                    Reader reader_copy(element.encoding);
                    reader_copy.readInt32("Int32");
                });
                Fuzzing::runCatchingExpected([&]
                {
                    Reader reader_copy(element.encoding);
                    reader_copy.readUInt32("UInt32");
                });
                Fuzzing::runCatchingExpected([&]
                {
                    Reader reader_copy(element.encoding);
                    reader_copy.readUInt32AllowingNegative("UInt32");
                });
                break;
            case UniversalTag::ENUMERATED:
                checkPrimitive(element, [](Reader & r) { return r.readEnumerated("ENUMERATED"); }, [](Writer & w, Int64 v) { w.writeEnumerated(v); });
                break;
            case UniversalTag::OCTET_STRING:
                checkPrimitive(element, [](Reader & r) { return r.readOctetString("OCTET STRING"); },
                    [](Writer & w, const String & v) { w.writeOctetString(v); });
                break;
            case UniversalTag::GENERAL_STRING:
                checkPrimitive(element, [](Reader & r) { return r.readGeneralString("GeneralString"); },
                    [](Writer & w, const String & v) { w.writeGeneralString(v); });
                break;
            case UniversalTag::GENERALIZED_TIME:
                checkPrimitive(element, [](Reader & r) { return r.readGeneralizedTime("GeneralizedTime"); },
                    [](Writer & w, Int64 v) { w.writeGeneralizedTime(v); });
                break;
            case UniversalTag::OBJECT_IDENTIFIER:
                checkPrimitive(element, [](Reader & r) { return String(r.readObjectIdentifier("OBJECT IDENTIFIER")); },
                    [](Writer & w, const String & v)
                    {
                        objectIdentifierToString(v);
                        w.writeObjectIdentifier(v);
                    });
                break;
            case UniversalTag::BIT_STRING:
                Fuzzing::runCatchingExpected([&]
                {
                    Reader flags_reader(element.encoding);
                    UInt32 flags = flags_reader.readFlags("BIT STRING");
                    Writer writer;
                    writer.writeFlags(flags);
                    Reader again(writer.data());
                    if (again.readFlags("BIT STRING") != flags)
                        abort();
                });
                break;
            default:
                break;
        }
    }
}

}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    std::string_view input(reinterpret_cast<const char *>(data), size);
    Fuzzing::runCatchingExpected([&]
    {
        Reader reader(input);
        walk(reader);
    });
    Fuzzing::runCatchingExpected([&]
    {
        Reader reader(input);
        Element element = reader.readElement("element");
        Writer writer;
        writer.writeElement(element.tag, element.contents);
        if (writer.data() != element.encoding)
            abort();
        Writer encoded;
        encoded.writeEncoded(element.encoding);
        if (encoded.data() != element.encoding)
            abort();
    });
    return 0;
}
