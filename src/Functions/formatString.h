#pragma once

#include <Columns/ColumnString.h>
#include <Common/format.h>
#include <Common/memcpySmall.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>

#include <algorithm>
#include <optional>
#include <string>
#include <vector>

namespace DB
{

struct FormatStringImpl
{
    static constexpr size_t right_padding = 15;

    template <typename... Args>
    static void formatExecute(bool possibly_has_column_string, bool possibly_has_column_fixed_string, Args &&... args)
    {
        if (possibly_has_column_string && possibly_has_column_fixed_string)
            format<true, true>(std::forward<Args>(args)...);
        else if (!possibly_has_column_string && possibly_has_column_fixed_string)
            format<false, true>(std::forward<Args>(args)...);
        else if (possibly_has_column_string && !possibly_has_column_fixed_string)
            format<true, false>(std::forward<Args>(args)...);
        else
            format<false, false>(std::forward<Args>(args)...);
    }

    /// data for ColumnString and ColumnFixed. No value means no data, it is const string.
    /// offsets for ColumnString, no value is an indicator that there is a fixed string rather than ColumnString.
    /// fixed_string_N for savings N to fixed strings.
    /// constant_strings for constant strings. If data[i] has no value, it is constant string.
    /// res_data is result_data, res_offsets is offset result.
    /// input_rows_count is the number of rows processed.
    /// Precondition: data.size() == offsets.size() == fixed_string_N.size() == constant_strings.size().
    template <bool has_column_string, bool has_column_fixed_string>
    static void format(
        const String & pattern,
        const VectorWithMemoryTracking<std::optional<ColumnString::CharsView>> & data,
        const VectorWithMemoryTracking<std::optional<ColumnString::OffsetsView>> & offsets,
        [[maybe_unused]] /* Because sometimes !has_column_fixed_string */ const VectorWithMemoryTracking<size_t> & fixed_string_N,
        const VectorWithMemoryTracking<std::optional<String>> & constant_strings,
        ColumnString::Chars & res_data,
        ColumnString::Offsets & res_offsets,
        size_t input_rows_count)
    {
        const size_t argument_number = offsets.size();

        /// The subsequent indexes of strings we should use. e.g `Hello world {1} {3} {1} {0}` this
        /// array will be filled with [1, 3, 1, 0] but without constant string indices.
        Format::IndexPositions index_positions;

        /// Vector of substrings of pattern that will be copied to the answer, not string view because of escaping and iterators invalidation.
        /// These are exactly what is between {} tokens, for `Hello {} world {}` we will have [`Hello `, ` world `, ``].
        VectorWithMemoryTracking<String> substrings;

        Format::init(pattern, argument_number, constant_strings, index_positions, substrings);

        UInt64 final_size = 0;

        for (String & str : substrings)
        {
            /// To use memcpySmallAllowReadWriteOverflow15 for substrings we should allocate a bit more to each string.
            /// That was chosen due to performance reasons.
            if (!str.empty())
                str.reserve(str.size() + right_padding);
            final_size += str.size();
        }

        /// The substring number is repeated input_rows_times.
        final_size *= input_rows_count;

        for (size_t i = 1; i < substrings.size(); ++i)
            final_size += data[index_positions[i - 1]]->size();

        res_data.resize(final_size);
        res_offsets.resize(input_rows_count);

        /// The bytes and the offsets of the arguments as plain pointers, null where `data` or `offsets` has no value.
        /// The loop below reads them for every row and every argument and writes bytes in between, so the compiler
        /// cannot keep what it has read from an optional, and `libc++` checks that an optional has a value at every
        /// access, in the release build as well: three accesses per argument per row.
        VectorWithMemoryTracking<const UInt8 *> data_begins(argument_number);
        VectorWithMemoryTracking<const UInt64 *> offsets_begins(argument_number);
        for (size_t arg = 0; arg < argument_number; ++arg)
        {
            if (data[arg])
                data_begins[arg] = data[arg]->data();
            if (offsets[arg])
                offsets_begins[arg] = offsets[arg]->data();
        }

        UInt64 offset = 0;
        for (UInt64 i = 0; i < input_rows_count; ++i)
        {
            memcpySmallAllowReadWriteOverflow15(res_data.data() + offset, substrings[0].data(), substrings[0].size());
            offset += substrings[0].size();
            /// All strings are constant, we should have substrings.size() == 1.
            if constexpr (has_column_string || has_column_fixed_string)
            {
                for (size_t j = 1; j < substrings.size(); ++j)
                {
                    UInt64 arg = index_positions[j - 1];
                    const UInt64 * arg_offsets = offsets_begins[arg];
                    UInt64 arg_offset = 0;
                    UInt64 size = 0;

                    if constexpr (has_column_string)
                    {
                        if (!has_column_fixed_string || arg_offsets)
                        {
                            /// For the first row it is the element before the first offset, which is zero.
                            arg_offset = arg_offsets[static_cast<ssize_t>(i) - 1];
                            size = arg_offsets[i] - arg_offset;
                        }
                    }

                    if constexpr (has_column_fixed_string)
                    {
                        if (!has_column_string || !arg_offsets)
                        {
                            arg_offset = fixed_string_N[arg] * i;
                            size = fixed_string_N[arg];
                        }
                    }

                    memcpySmallAllowReadWriteOverflow15(res_data.data() + offset, data_begins[arg] + arg_offset, size);
                    offset += size;
                    memcpySmallAllowReadWriteOverflow15(res_data.data() + offset, substrings[j].data(), substrings[j].size());
                    offset += substrings[j].size();
                }
            }
            res_offsets[i] = offset;
        }

        chassert(offset == final_size);
    }
};

}
