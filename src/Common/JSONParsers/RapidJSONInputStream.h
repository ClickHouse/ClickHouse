#pragma once

#include <cstddef>
#include <string_view>

namespace DB
{

/// RapidJSON keeps an optimized local copy of MemoryStream while parsing strings and numbers,
/// so a SAX handler cannot observe its live cursor. This custom stream uses RapidJSON's default
/// reference semantics and remembers the start of each string token, letting the handler read
/// raw strings and numbers directly from the original JSON.
class JSONInputStream
{
public:
    using Ch = char;

    explicit JSONInputStream(std::string_view data_)
        : data(data_)
    {
    }

    void reset(std::string_view data_)
    {
        data = data_;
        position = 0;
        last_string_start = 0;
        in_string = false;
        escaped = false;
        in_exponent = false;
    }

    /// Even with kParseNumbersAsStringsFlag, RapidJSON rejects valid exponents above
    /// the double range. Give its parser zero exponent digits, while retaining the
    /// original bytes and offsets for the handler.
    [[nodiscard]] Ch Peek() const
    {
        if (position == data.size())
            return '\0';

        const Ch value = data[position];
        return maskExponentDigit(value);
    }

    Ch Take()
    {
        if (position == data.size())
            return '\0';

        const size_t offset = position;
        const Ch value = data[position];
        ++position;
        const Ch masked_value = maskExponentDigit(value);
        if (in_string)
        {
            if (escaped)
                escaped = false;
            else if (value == '\\')
                escaped = true;
            else if (value == '"')
                in_string = false;
        }
        else if (value == '"')
        {
            in_string = true;
            in_exponent = false;
            last_string_start = offset;
        }
        else if (in_exponent)
        {
            if (!isDigit(value) && value != '+' && value != '-')
                in_exponent = false;
        }
        else if (value == 'e' || value == 'E')
        {
            in_exponent = true;
        }

        return masked_value;
    }

    [[nodiscard]] size_t Tell() const { return position; }
    [[nodiscard]] size_t getLastStringStart() const { return last_string_start; }

    Ch * PutBegin() { return nullptr; }
    void Put(Ch) { }
    size_t PutEnd(Ch *) { return 0; }

private:
    static bool isDigit(Ch value) { return value >= '0' && value <= '9'; }
    [[nodiscard]] Ch maskExponentDigit(Ch value) const { return in_exponent && isDigit(value) ? '0' : value; }

    std::string_view data;
    size_t position = 0;
    size_t last_string_start = 0;
    bool in_string = false;
    bool escaped = false;
    bool in_exponent = false;
};

}
