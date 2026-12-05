#pragma once

#include <base/types.h>

#include <string_view>

namespace DB::Geo
{

/// The beginning of the text of an argument, to quote it in the message of an error. An argument is a string
/// of any length, and a message that quotes all of it is as long: it is built, logged and sent for seconds.
inline String excerptForMessage(std::string_view text)
{
    constexpr size_t max_size = 100;
    if (text.size() <= max_size)
        return String(text);

    /// Not in the middle of a character of UTF-8.
    size_t size = max_size;
    while (size > 0 && (static_cast<UInt8>(text[size]) & 0xC0) == 0x80)
        --size;
    return String(text.substr(0, size)) + "...";
}

}
