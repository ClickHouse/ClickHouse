#include <Formats/MsgPack.h>

#include <Common/Exception.h>

#include <limits>
#include <string_view>


namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int TOO_DEEP_RECURSION;
    extern const int TOO_LARGE_STRING_SIZE;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

namespace MsgPack
{

void throwUnusedFormatByte()
{
    throw Exception(ErrorCodes::INCORRECT_DATA, "Error occurred while parsing msgpack data.");
}

bool ValueScanner::scan(const char * data, size_t size, size_t & offset)
{
    const char * end = data + size;
    while (true)
    {
        const char * begin = data + offset;
        ValueHeader header;
        if (!parseHeader(begin, end, header))
            return false;

        size_t value_size = header.size;
        UInt64 items = 0;
        if (hasPayload(header.kind))
        {
            if (header.length > static_cast<size_t>(end - begin) - header.size)
                return false;
            value_size += header.length;
        }
        else if (header.kind == ValueKind::Array || header.kind == ValueKind::Map)
        {
            /// The same limit as `max_parser_depth` for the nesting of arrays and maps in schema inference.
            if (max_depth && missing_items.size() >= max_depth)
                throw Exception(
                    ErrorCodes::TOO_DEEP_RECURSION,
                    "Too deep recursion while inferring the MsgPack schema: the nesting depth exceeds the limit ({}). "
                    "It can be raised with the setting 'max_parser_depth', but a very deep schema is rarely intentional",
                    max_depth);

            /// At most 2 * (2^32 - 1), no overflow.
            items = header.kind == ValueKind::Map ? header.length * 2 : header.length;
        }
        offset += value_size;

        if (!max_depth)
        {
            /// Without a depth limit, the number of all missing values is enough, and the memory is constant.
            /// Every value needs at least one byte, so this cannot overflow before the data ends, but check it anyway.
            if (items > std::numeric_limits<UInt64>::max() - missing_values)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Too many values in a MsgPack array or map");
            missing_values = missing_values + items - 1;
            if (missing_values == 0)
                return true;
            continue;
        }

        if (items != 0)
        {
            missing_items.push_back(items);
            continue;
        }

        /// A value is complete. It is an item of the innermost open array or map, which can be complete in turn.
        while (!missing_items.empty() && --missing_items.back() == 0)
            missing_items.pop_back();

        if (missing_items.empty())
            return true;
    }
}

void throwTooLarge(size_t length, bool is_array, std::string_view what)
{
    throw Exception(
        is_array ? ErrorCodes::TOO_LARGE_ARRAY_SIZE : ErrorCodes::TOO_LARGE_STRING_SIZE,
        "Too large {} for the MsgPack format: {}, the maximum is {}", what, length, std::numeric_limits<UInt32>::max());
}

}

}
