#pragma once

#include <base/find_symbols.h>
#include <Functions/StringHelpers.h>


namespace DB
{

template <bool without_leading_char>
struct ExtractQueryStringAndFragment
{
    static size_t getReserveLengthForElement() { return 20; }

    static void execute(Pos data, size_t size, Pos & res_data, size_t & res_size)
    {
        res_data = data;
        res_size = 0;

        Pos end = data + size;
        Pos pos = find_first_symbols<'?', '#'>(data, end);
        if (pos != end)
        {
            /// Only the question mark is dropped: a fragment without a query keeps its `#`.
            res_data = pos + ((without_leading_char && *pos == '?') ? 1 : 0);
            res_size = end - res_data;
        }
    }
};

}
