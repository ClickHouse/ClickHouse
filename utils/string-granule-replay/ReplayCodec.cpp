#include <ReplayCodec.h>

#include <Compression/PFor/bitpack.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromVector.h>
#include <IO/WriteHelpers.h>

namespace DB::ErrorCodes
{
    extern const int INCORRECT_DATA;
}

namespace DB::StringGranules
{
namespace
{
using Output = WriteBufferFromVector<PaddedPODArray<char>>;
using Codes = PaddedPODArray<UInt32>;

void require(bool ok, std::string_view what)
{
    if (!ok)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Replay mismatch in {}", what);
}

Codes unpack(ReadBuffer & in, size_t count, UInt8 width)
{
    size_t length = PFor::detail::packedBytes(count, width);
    require(width <= 32 && length <= in.available(), "code length");
    Codes codes(count);
    PFor::detail::unpackBits(reinterpret_cast<const uint8_t *>(in.position()), count, width, codes.data());
    in.position() += length;
    return codes;
}

UInt64 readNumber(ReadBuffer & in)
{
    UInt64 value = 0;
    readVarUInt(value, in);
    return value;
}

UInt8 readByte(ReadBuffer & in)
{
    UInt8 value = 0;
    readBinary(value, in);
    return value;
}

UInt64 readLength(ReadBuffer & in, UInt32 width)
{
    require(std::has_single_bit(width) && width <= 8, "length width");
    return withLengthType(static_cast<UInt8>(width), [&]<typename T>() -> UInt64
    {
        T length;
        readBinaryLittleEndian(length, in);
        return length;
    });
}

std::string_view take(ReadBuffer & in, size_t size)
{
    require(size <= in.available(), "string length");
    std::string_view value(in.position(), size);
    in.position() += size;
    return value;
}


}

void Payload::encodeDictionary(const Dictionary & dictionary)
{
    Output lengths(sizes);
    Output strings(data);
    writeDictionary(lengths, strings, dictionary);
    lengths.finalize();
    strings.finalize();
}

VectorWithMemoryTracking<std::string_view> Payload::decodeDictionary() const
{
    ReadBufferFromMemory lengths(sizes.data(), sizes.size());
    ReadBufferFromMemory strings(data.data(), data.size());
    UInt32 descriptor = 0;
    readBinaryLittleEndian(descriptor, lengths);
    UInt32 count = descriptor & 0xffff;
    UInt32 parameter = (descriptor & ~fixed_dictionary) >> 16;
    size_t width = descriptor & fixed_dictionary ? readNumber(lengths) : 0;
    VectorWithMemoryTracking<std::string_view> values;
    for (size_t i = 0; i < count; ++i)
        values.push_back(take(strings, width ? (i + 1 == parameter ? 0 : width) : readLength(lengths, parameter)));
    require(lengths.eof() && strings.eof(), "dictionary boundary");
    return values;
}

void Record::encode(Rows rows, const Granule & granule, const Choice & choice)
{
    Output header(layout);
    PaddedPODArray<UInt32> selected;
    if (choice.sparse())
        selectNonEmpty(rows, selected);
    writeLayout(header, granule, choice, selected);
    header.finalize();
    if (!choice.usesDictionary())
    {
        Output lengths(payload.sizes);
        Output strings(payload.data);
        for (auto value : rows)
        {
            if (choice.sparse() && value.empty())
                continue;
            if (choice.form == Form::Plain)
                withLengthType(choice.length_width, [&]<typename T> { writeBinaryLittleEndian(static_cast<T>(value.size()), lengths); });
            strings.write(value.data(), value.size());
            if (choice.form == Form::Constant)
                break;
        }
        lengths.finalize();
        strings.finalize();
        require(payload.sizes.size() + payload.data.size() == choice.payload_bytes, "direct cost");
    }
    require(layout.size() == choice.layout_bytes, "layout cost");
}

void Record::verify(Rows rows, Rows dictionary) const
{
    ReadBufferFromMemory header(layout.data(), layout.size());
    ReadBufferFromMemory sizes(payload.sizes.data(), payload.sizes.size());
    ReadBufferFromMemory data(payload.data.data(), payload.data.size());
    UInt8 flags = readByte(header);
    auto form = static_cast<Form>(flags & 7);
    auto selection = static_cast<Selection>((flags >> 3) & 3);
    const Layout encoding{form, selection};
    const bool sparse = encoding.sparse();
    const bool indexed = encoding.usesDictionary();
    require(readNumber(header) == rows.size(), "row count");
    size_t empty = readNumber(header);
    require(empty == static_cast<size_t>(std::count(rows.begin(), rows.end(), std::string_view{})), "empty count");
    if (empty < rows.size())
    {
        std::string_view low = *std::max_element(rows.begin(), rows.end());
        auto high = low;
        for (auto value : rows)
            if (!value.empty() && value < low)
                low = value;

        for (auto bound : {low, high})
            require(take(header, readByte(header)) == bound.substr(0, Statistics::prefix), "bounds");
        require(bool(flags & 32) == (low.size() > Statistics::prefix), "lower bound truncation");
        require(bool(flags & 64) == (high.size() > Statistics::prefix), "upper bound truncation");
    }

    size_t count = rows.size() - (sparse ? empty : 0);
    size_t parameter = readNumber(header);
    require(bool(flags & 128) == indexed, "logical byte count flag");
    if (indexed)
    {
        size_t bytes = 0;
        for (auto value : rows)
            bytes += value.size();
        require(readNumber(header) == bytes, "logical byte count");
    }
    UInt8 width = indexed ? readByte(header) : 0;
    UInt8 length_width = form == Form::Plain ? readByte(header) : 0;
    size_t empty_id = indexed && sparse ? readNumber(header) : 0;
    bool constant_id = indexed && parameter == 1;
    size_t base_id = (constant_id && form == Form::Shared) || form == Form::Offset ? readNumber(header) : 0;
    if (constant_id && form == Form::Fresh && sparse)
        base_id = 1 - empty_id;
    Codes positions;
    if (selection == Selection::Bitmap)
        positions = unpack(header, rows.size(), 1);
    else if (selection == Selection::Positions)
        positions = unpack(header, count, static_cast<UInt8>(std::bit_width(rows.size() - 1)));

    Codes translation;
    if (form == Form::Translated)
    {
        require(parameter > 0 && parameter <= count, "translation size");
        translation = unpack(header, parameter, width);
        width = static_cast<UInt8>(std::bit_width(parameter - 1));
    }
    Codes codes;
    if (indexed)
        codes = unpack(header, count, width);
    if (form == Form::Plain)
        require(parameter == payload.data.size(), "payload size");
    auto constant = form == Form::Constant ? take(data, parameter) : std::string_view{};

    size_t encoded = 0;
    for (size_t i = 0; i < rows.size(); ++i)
    {
        bool present = !sparse || (selection == Selection::Bitmap ? positions[i] != 0 : encoded < count && positions[encoded] == i);
        require(!present || encoded < count, "position");
        std::string_view value;
        if (indexed)
        {
            size_t id = !present ? empty_id : constant_id ? base_id : base_id + codes[encoded];
            if (present && form == Form::Translated)
            {
                require(id < translation.size(), "local ID");
                id = translation[id];
            }
            require(id < dictionary.size(), "dictionary ID");
            value = dictionary[id];
        }
        else if (present)
        {
            UInt64 length = parameter;
            if (form == Form::Plain)
                length = readLength(sizes, length_width);
            value = form == Form::Constant ? constant : take(data, length);
        }
        require(value == rows[i], "decoded value");
        encoded += present;
    }
    require(encoded == count && header.eof() && sizes.eof() && data.eof(), "record boundary");
}
}
