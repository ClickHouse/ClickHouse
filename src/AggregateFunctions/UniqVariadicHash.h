#pragma once

#include <algorithm>
#include <bit>

#include <city.h>
#include <Core/Defines.h>
#include <Core/TypeId.h>
#include <Common/SipHash.h>
#include <Common/assert_cast.h>
#include <Columns/ColumnTuple.h>
#include <DataTypes/IDataType.h>


namespace DB
{
struct Settings;

/** Hashes a set of arguments to the aggregate function
  *  to calculate the number of unique values
  *  and adds them to the set.
  *
  * Four options (2 x 2)
  *
  * - for approximate calculation, uses a non-cryptographic 64-bit hash function;
  * - for an accurate calculation, uses a cryptographic 128-bit hash function;
  *
  * - for several arguments passed in the usual way;
  * - for one argument-tuple.
  */

template <bool exact, bool for_tuple>
struct UniqVariadicHash;


/// If some arguments are not contiguous, we cannot use simple hash function,
///  because it requires method IColumn::getDataAt to work.
/// Note that we treat single tuple argument in the same way as multiple arguments.
bool isAllArgumentsContiguousInMemory(const DataTypes & argument_types);


/// The hash of one value for the approximate calculation. The hashes are in the states of aggregate functions,
/// and a state is the same on every platform, so a number is hashed as its little-endian bytes,
/// whatever the byte order of the platform is.
inline UInt64 uniqVariadicHashOfValue(const IColumn & column, size_t row_num)
{
    auto value = column.getDataAt(row_num);

    if constexpr (std::endian::native != std::endian::little)
    {
        /// The widest number has 64 bytes. `FixedString` and `IPv6` are bytes in the same order on every platform.
        constexpr size_t max_number_size = 64;
        if (value.size() > 1 && value.size() <= max_number_size && column.isFixedAndContiguous()
            && column.getDataType() != TypeIndex::FixedString && column.getDataType() != TypeIndex::IPv6)
        {
            char little_endian[max_number_size];
            std::reverse_copy(value.data(), value.data() + value.size(), little_endian);
            return CityHash_v1_0_2::CityHash64(little_endian, value.size());
        }
    }

    return CityHash_v1_0_2::CityHash64(value.data(), value.size());
}


template <>
struct UniqVariadicHash<false, false>
{
    static UInt64 apply(size_t num_args, const IColumn ** columns, size_t row_num)
    {
        UInt64 hash = 0;

        const IColumn ** column = columns;
        const IColumn ** columns_end = column + num_args;

        {
            hash = uniqVariadicHashOfValue(**column, row_num);
            ++column;
        }

        while (column < columns_end)
        {
            hash = CityHash_v1_0_2::Hash128to64(CityHash_v1_0_2::uint128(uniqVariadicHashOfValue(**column, row_num), hash));
            ++column;
        }

        return hash;
    }
};

template <>
struct UniqVariadicHash<false, true>
{
    static UInt64 apply(size_t num_args, const IColumn ** columns, size_t row_num)
    {
        if (!num_args)
            return 0;

        UInt64 hash = 0;

        const auto & tuple_columns = assert_cast<const ColumnTuple *>(columns[0])->getColumns();

        const auto * column = tuple_columns.data();
        const auto * columns_end = column + num_args;

        {
            hash = uniqVariadicHashOfValue(**column, row_num);
            ++column;
        }

        while (column < columns_end)
        {
            hash = CityHash_v1_0_2::Hash128to64(CityHash_v1_0_2::uint128(uniqVariadicHashOfValue(**column, row_num), hash));
            ++column;
        }

        return hash;
    }
};

template <>
struct UniqVariadicHash<true, false>
{
    static UInt128 apply(size_t num_args, const IColumn ** columns, size_t row_num)
    {
        const IColumn ** column = columns;
        const IColumn ** columns_end = column + num_args;

        SipHash hash;

        while (column < columns_end)
        {
            (*column)->updateHashWithValue(row_num, hash);
            ++column;
        }

        return hash.get128();
    }
};

template <>
struct UniqVariadicHash<true, true>
{
    static UInt128 apply(size_t num_args, const IColumn ** columns, size_t row_num)
    {
        const auto & tuple_columns = assert_cast<const ColumnTuple *>(columns[0])->getColumns();

        const auto * column = tuple_columns.data();
        const auto * columns_end = column + num_args;

        SipHash hash;

        while (column < columns_end)
        {
            (*column)->updateHashWithValue(row_num, hash);
            ++column;
        }

        return hash.get128();
    }
};

}
