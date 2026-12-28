#include <Formats/MsgPack.h>

#include <Common/Exception.h>
#include <Formats/MsgPackExtensionTypes.h>

#include <limits>
#include <string_view>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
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

void checkExtensionType(Int8 type)
{
    if (type != Int8(MsgPackExtensionTypes::UUIDType))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported MsgPack extension type: {:x}", type);
}

void checkUUIDExtensionSize(UInt64 length)
{
    if (length != 16)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected size of the MessagePack UUID extension: {}", length);
}

void checkExtension(const ValueHeader & header)
{
    checkExtensionType(header.extension_type);
    checkUUIDExtensionSize(header.length);
}

bool ValueScanner::scan(const char * data, size_t size, size_t & offset)
{
    if (max_depth)
        return scanWithDepthLimit(data, size, offset);
    if (check_extensions)
        return scanWithoutDepthLimit<true>(data, size, offset);
    return scanWithoutDepthLimit<false>(data, size, offset);
}

template <bool check_extensions_in_loop>
bool ValueScanner::scanWithoutDepthLimit(const char * data, size_t size, size_t & offset)
{
    /// Without a depth limit, the number of all missing values is enough, and the memory is constant.
    /// The state is kept in local variables in the loop: the data is `char`, which may alias the members.
    const char * end = data + size;
    size_t position = offset;
    UInt64 missing = missing_values;
    bool complete = false;
    while (true)
    {
        const char * begin = data + position;
        ValueHeader header;
        if (!parseHeader(begin, end, header))
            break;

        size_t value_size = header.size;
        UInt64 items = 0;
        if (hasPayload(header.kind))
        {
            /// The extension is checked by its header, before its payload is waited for.
            if constexpr (check_extensions_in_loop)
            {
                if (header.kind == ValueKind::Extension)
                    checkExtension(header);
            }
            if (header.length > static_cast<size_t>(end - begin) - header.size)
                break;
            value_size += header.length;
        }
        else if (header.kind == ValueKind::Array)
            items = header.length;
        else if (header.kind == ValueKind::Map)
            /// At most 2 * (2^32 - 1), no overflow.
            items = header.length * 2;

        /// Every value needs at least one byte, so this cannot overflow before the data ends, but check it anyway.
        if (items > std::numeric_limits<UInt64>::max() - missing)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Too many values in a MsgPack array or map");

        position += value_size;
        missing = missing + items - 1;
        if (missing == 0)
        {
            complete = true;
            break;
        }
    }

    offset = position;
    missing_values = missing;
    return complete;
}

bool ValueScanner::scanWithDepthLimit(const char * data, size_t size, size_t & offset)
{
    const char * end = data + size;
    while (true)
    {
        const char * begin = data + offset;
        ValueHeader header;
        if (!parseHeader(begin, end, header))
            return false;

        /// The same limit as `max_parser_depth` in schema inference: every value deeper than the limit is refused, by
        /// its header, before its payload or its items are waited for.
        if (missing_items.size() >= max_depth)
            throw Exception(
                ErrorCodes::TOO_DEEP_RECURSION,
                "Too deep recursion while inferring the MsgPack schema: the nesting depth exceeds the limit ({}). "
                "It can be raised with the setting 'max_parser_depth', but a very deep schema is rarely intentional",
                max_depth);

        size_t value_size = header.size;
        UInt64 items = 0;
        if (hasPayload(header.kind))
        {
            /// The extension is checked by its header, before its payload is waited for.
            if (check_extensions && header.kind == ValueKind::Extension)
                checkExtension(header);
            if (header.length > static_cast<size_t>(end - begin) - header.size)
                return false;
            value_size += header.length;
        }
        else if (header.kind == ValueKind::Array || header.kind == ValueKind::Map)
        {
            /// At most 2 * (2^32 - 1), no overflow.
            items = header.kind == ValueKind::Map ? header.length * 2 : header.length;

            /// The items of a non-empty array or map at the limit are deeper than the limit: refused now, before the
            /// next buffer is waited for.
            if (items != 0 && missing_items.size() + 1 >= max_depth)
                throw Exception(
                    ErrorCodes::TOO_DEEP_RECURSION,
                    "Too deep recursion while inferring the MsgPack schema: the nesting depth exceeds the limit ({}). "
                    "It can be raised with the setting 'max_parser_depth', but a very deep schema is rarely intentional",
                    max_depth);
        }
        offset += value_size;

        if (items != 0)
        {
            missing_items.push_back(items);
            continue;
        }

        /// A value is complete. It is an item of the innermost open array or map, which can be complete in turn.
        while (!missing_items.empty())
        {
            --missing_items.back();
            if (missing_items.back() != 0)
                break;
            missing_items.pop_back();
        }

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
