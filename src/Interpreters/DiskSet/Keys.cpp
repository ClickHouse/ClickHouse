#include <Interpreters/DiskSet/Keys.h>

#include <Columns/ColumnFixedSizeHelper.h>
#include <Columns/ColumnsCommon.h>
#include <Common/ColumnsHashing/Hash128ManyRows.h>
#include <Common/RadixSort.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <base/arithmeticOverflow.h>
#include <base/unaligned.h>

#include <algorithm>
#include <bit>
#include <cstring>
#include <optional>
#include <span>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

/// The order-preserving transform of a number of type `T`: the bits of its radix sort key (see
/// `RadixSort.h`). `encodeValue` gives them in the width of the number.
template <typename Key, typename T, template <typename> typename Transform>
struct OrderedNumberBits
{
    using Value = T;
    static T encodeValue(const char * value) { return Transform<T>::forward(unalignedLoad<T>(value)); }
    static Key encode(const char * value) { return static_cast<Key>(encodeValue(value)); }
    static void decode(Key bits, char * value) { unalignedStore<T>(value, Transform<T>::backward(static_cast<T>(bits))); }
};

/// The order-preserving transform of `size` bytes that compare as bytes: their big-endian value.
template <typename Key>
struct OrderedBytesBits
{
    size_t size;

    Key encode(const char * value) const
    {
        /// Whole 64-bit words, as `FixedString(16)` and `IPv6` have, take one byte swap per word: the
        /// big-endian load of a wide integer swaps its bytes one at a time.
        if constexpr (sizeof(Key) > sizeof(UInt64))
        {
            if (size % sizeof(UInt64) == 0)
            {
                Key bits{};
                const size_t words = size / sizeof(UInt64);
                for (size_t word = 0; word < words; ++word)
                {
                    const auto index = static_cast<unsigned>(words - 1 - word);
                    bits.items[Key::_impl::little(index)] = unalignedLoadBigEndian<UInt64>(value + word * sizeof(UInt64));
                }
                return bits;
            }
        }
        return unalignedLoadBigEndian<Key>(value, size);
    }

    void decode(Key bits, char * value) const { unalignedStoreBigEndian<Key>(value, bits, size); }
};

/// Adds the low `bits` bits of `part` to `key` from the bit `shift` on, where the bits of `key` are zero. A
/// wide integer takes them word by word: a shift of a wide integer per row costs several times as much.
template <typename Key>
ALWAYS_INLINE void addBits(Key & key, const Key & part, size_t bits, size_t shift)
{
    if constexpr (sizeof(Key) <= sizeof(UInt64))
    {
        key |= static_cast<Key>(part << shift);
    }
    else
    {
        constexpr size_t key_words = sizeof(Key) / sizeof(UInt64);
        for (unsigned word = 0; word * 64 < bits; ++word)
        {
            const UInt64 value = part.items[Key::_impl::little(word)];
            const size_t bit = shift + word * 64;
            const auto index = static_cast<unsigned>(bit / 64);
            const size_t offset = bit % 64;
            key.items[Key::_impl::little(index)] |= value << offset;
            if (offset && index + 1 < key_words)
                key.items[Key::_impl::little(index + 1)] |= value >> (64 - offset);
        }
    }
}

/// Calls `f` with the transform that maps a value of a fixed-size key column, at a pointer to its `size`
/// bytes, to an unsigned integer in a way that keeps the order, so that a smaller value gets a smaller
/// integer. The transform has `Key encode(const char * value)` and its reverse
/// `void decode(Key bits, char * value)`, which writes the `size` bytes of the value. The transform of a
/// number also has `Value`, the type of the number, and `Value encodeValue(const char * value)`, which gives
/// the same bits in that type. `encodeFixedSizeKeys` builds disk keys from these integers, and
/// `decodeFixedSizeKeys` turns them back into values.
template <typename Key, typename F>
void callWithOrderedBits(const IColumn & column, size_t size, F && f)
{
    auto call_with_number_bits = [&]<template <typename> typename Transform>()
    {
        auto call = [&]<typename T>()
        {
            f(OrderedNumberBits<Key, T, Transform>{});
        };

        switch (size)
        {
            case 1: return call.template operator()<UInt8>();
            case 2: return call.template operator()<UInt16>();
            case 4: return call.template operator()<UInt32>();
            case 8: return call.template operator()<UInt64>();
            case 16: return call.template operator()<UInt128>();
            case 32: return call.template operator()<UInt256>();
            default:
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected size {} of a number in a key of a set on disk", size);
        }
    };

    const TypeIndex type = column.getDataType();
    /// `IPv6` sorts by the bytes of the address, as `FixedString` does, not by its integer value.
    if (isFixedString(type) || isIPv6(type))
        f(OrderedBytesBits<Key>{size});
    else if (isFloat(type))
        call_with_number_bits.template operator()<RadixSortFloatTransform>();
    /// Signed integers, and decimals, whose values are signed integers.
    else if (isInt(type) || isColumnedAsDecimal(type))
        call_with_number_bits.template operator()<RadixSortSignedTransform>();
    /// Unsigned integers, such as `UInt32`, `DateTime` and `UUID`.
    else
        call_with_number_bits.template operator()<RadixSortIdentityTransform>();
}

/// Builds the keys of `columns`, which have no `NULL`, on a little-endian machine. Every part then takes
/// whole bytes: the key holds the bits of a part from the bit `shift` on (see `addBits`) in its bytes from
/// `shift / 8` on. So each column takes one pass that stores its values there in their own width.
template <typename Key>
typename ColumnVector<Key>::MutablePtr
encodeFixedSizeKeysByBytes(const ColumnRawPtrs & columns, const Sizes & key_sizes, size_t rows, size_t key_bits)
{
    static_assert(std::endian::native == std::endian::little);

    /// The bytes above the parts stay zero.
    auto keys = key_bits < 8 * sizeof(Key) ? ColumnVector<Key>::create(rows, Key(0)) : ColumnVector<Key>::create(rows);
    char * key_bytes = reinterpret_cast<char *>(keys->getData().data());
    size_t shift = key_bits;
    for (size_t i = 0; i < columns.size(); ++i)
    {
        const char * column_data = columns[i]->getRawData().data();
        const size_t size = key_sizes[i];
        shift -= 8 * size;
        char * part_bytes = key_bytes + shift / 8;
        callWithOrderedBits<Key>(*columns[i], size, [&](const auto & bits)
        {
            using Bits = std::decay_t<decltype(bits)>;
            if constexpr (requires { typename Bits::Value; })
            {
                using Value = typename Bits::Value;
                for (size_t row = 0; row < rows; ++row)
                    unalignedStore<Value>(part_bytes + row * sizeof(Key), Bits::encodeValue(column_data + row * sizeof(Value)));
            }
            else
            {
                /// The bytes of a `FixedString` or an `IPv6`, in the low bytes of their big-endian value.
                for (size_t row = 0; row < rows; ++row)
                {
                    const Key part = bits.encode(column_data + row * size);
                    memcpy(part_bytes + row * sizeof(Key), &part, size);
                }
            }
        });
    }
    return keys;
}

/// ORs `part(row)`, a part of `bits` bits, at most 64, into `keys[row]` from the bit `shift` on, for every row,
/// on a little-endian machine. The word and the offset that the part takes are the same for every row, so a
/// row takes one or two word stores instead of a shift of a wide integer (see `addBits`). The caller
/// guarantees that these bits of every key are zero.
template <typename Key, typename Part>
void orPart(Key * __restrict keys, size_t rows, size_t bits, size_t shift, Part && part)
{
    static_assert(std::endian::native == std::endian::little);
    if constexpr (sizeof(Key) <= sizeof(UInt64))
    {
        for (size_t row = 0; row < rows; ++row)
            keys[row] |= static_cast<Key>(static_cast<Key>(part(row)) << shift);
    }
    else
    {
        /// The words of a wide integer, the least significant first.
        constexpr size_t key_words = sizeof(Key) / sizeof(UInt64);
        UInt64 * __restrict words = reinterpret_cast<UInt64 *>(keys);
        const size_t word = shift / 64;
        const size_t offset = shift % 64;
        if (offset + bits <= 64)
        {
            for (size_t row = 0; row < rows; ++row)
                words[row * key_words + word] |= static_cast<UInt64>(part(row)) << offset;
        }
        else
        {
            for (size_t row = 0; row < rows; ++row)
            {
                const UInt64 value = part(row);
                words[row * key_words + word] |= value << offset;
                words[row * key_words + word + 1] |= value >> (64 - offset);
            }
        }
    }
}

/// Builds the keys of `columns`, some of them the nested columns of `Nullable` ones with the null maps
/// `null_maps`, on a little-endian machine. The caller guarantees that every value fits a 64-bit word. The
/// flag bit of a nullable column above its value moves the parts below it off whole bytes, so each part takes
/// a typed pass that ORs it in at its offset (see `orPart`). The value bits of a `NULL` stay zero, as
/// `encodeFixedSizeKeys` describes.
template <typename Key>
typename ColumnVector<Key>::MutablePtr encodeFixedSizeKeysByParts(
    const ColumnRawPtrs & columns, std::span<const UInt8 * const> null_maps, const Sizes & key_sizes, size_t rows, size_t key_bits)
{
    auto keys = ColumnVector<Key>::create(rows, Key(0));
    Key * data = keys->getData().data();
    size_t shift = key_bits;
    for (size_t i = 0; i < columns.size(); ++i)
    {
        const char * column_data = columns[i]->getRawData().data();
        const size_t size = key_sizes[i];
        const UInt8 * nulls = null_maps[i];
        if (nulls)
        {
            shift -= 1;

            /// Any nonzero flag of the null map means `NULL`.
            orPart(data, rows, 1, shift, [&](size_t row) { return UInt64(nulls[row] != 0); });
        }
        shift -= 8 * size;

        /// Adds the values that `value_of(row)` gives, with the value bits of a `NULL` zero.
        auto add_values = [&](auto && value_of)
        {
            if (nulls)
                orPart(data, rows, 8 * size, shift, [&](size_t row) { return value_of(row) & common::negateIgnoreOverflow(UInt64(nulls[row] == 0)); });
            else
                orPart(data, rows, 8 * size, shift, value_of);
        };
        callWithOrderedBits<Key>(*columns[i], size, [&](const auto & bits)
        {
            using Bits = std::decay_t<decltype(bits)>;
            if constexpr (requires { typename Bits::Value; })
            {
                using Value = typename Bits::Value;

                /// Wider numbers do not come here (see above).
                if constexpr (sizeof(Value) <= sizeof(UInt64))
                    add_values([&](size_t row) { return static_cast<UInt64>(Bits::encodeValue(column_data + row * sizeof(Value))); });
            }
            else
                add_values([&](size_t row) { return static_cast<UInt64>(bits.encode(column_data + row * size)); });
        });
    }
    return keys;
}

/// Keeps the keys of the rows that `skip` does not mark, in row order. `keys` has a key for every row.
template <typename Key>
void removeKeysOfSkippedRows(PaddedPODArray<Key> & keys, NullMapView skip)
{
    const UInt8 * __restrict skipped = skip.data();
    Key * __restrict data = keys.data();
    const size_t rows = keys.size();
    size_t kept = 0;
    for (size_t row = 0; row < rows; ++row)
    {
        data[kept] = data[row];
        kept += !skipped[row];
    }
    keys.resize(kept);
}

}

template <typename Key>
ColumnPtr encodeFixedSizeKeys(const ColumnRawPtrs & key_columns, const Sizes & key_sizes, size_t rows, std::optional<NullMapView> null_map)
{
    ColumnRawPtrs value_columns(key_columns.size());
    std::vector<const UInt8 *> null_maps(key_columns.size());
    size_t key_bits = 0;
    for (size_t i = 0; i < key_columns.size(); ++i)
    {
        value_columns[i] = key_columns[i];
        if (const auto * nullable = checkAndGetColumn<ColumnNullable>(key_columns[i]))
        {
            value_columns[i] = &nullable->getNestedColumn();
            null_maps[i] = nullable->getNullMapRawDataOrZeros();
            ++key_bits;
        }
        key_bits += 8 * key_sizes[i];
    }
    /// The disk keys fit `Key`, because the method of the set packs the same values into it, and a nullable
    /// method also a bitmap with a bit for each column.
    chassert(key_bits <= 8 * sizeof(Key));

    /// A set built with `transform_null_in = 0` gives a null map with every chunk of a `Nullable` key, most
    /// often without a `NULL` in it.
    const bool skips_rows = null_map && !memoryIsZero(null_map->data(), 0, rows);

    if (key_columns.size() == 1 && !skips_rows)
    {
        /// The disk key of an unsigned integer as wide as `Key` is the integer itself, so such a column is
        /// its own keys.
        if (const auto * column = typeid_cast<const ColumnVector<Key> *>(key_columns[0]))
            return column->getPtr();

        /// The disk key of a signed integer as wide as `Key` is the integer with its sign bit flipped, so
        /// such a column takes one typed pass that the compiler vectorizes, on either byte order.
        if constexpr (sizeof(Key) <= sizeof(UInt64))
        {
            if (const auto * column = typeid_cast<const ColumnVector<std::make_signed_t<Key>> *>(key_columns[0]))
            {
                auto keys = ColumnVector<Key>::create(rows);
                const auto * __restrict values = column->getData().data();
                Key * __restrict data = keys->getData().data();
                for (size_t row = 0; row < rows; ++row)
                    data[row] = RadixSortSignedTransform<Key>::forward(static_cast<Key>(values[row]));
                return keys;
            }
        }
    }

    /// On a little-endian machine, typed passes replace the loop below, which adds each part to a zeroed key
    /// at a shift known only at run time:
    /// - When no column holds `NULL` as a value, every part takes whole bytes, so a pass per column stores
    ///   its values there (see `encodeFixedSizeKeysByBytes`).
    /// - Otherwise the flag of a nullable column moves the parts below it off whole bytes, so a pass per part
    ///   ORs it in at its offset, when every value fits 8 bytes (see `encodeFixedSizeKeysByParts`).
    /// The rows that `null_map` marks get keys of whatever their columns hold, which are removed after the
    /// passes, so that the passes have no branch per row.
    if constexpr (std::endian::native == std::endian::little)
    {
        typename ColumnVector<Key>::MutablePtr keys;
        if (std::ranges::all_of(null_maps, [](const UInt8 * map) { return !map; }))
            keys = encodeFixedSizeKeysByBytes<Key>(value_columns, key_sizes, rows, key_bits);
        else if (std::ranges::all_of(key_sizes, [](size_t size) { return size <= sizeof(UInt64); }))
            keys = encodeFixedSizeKeysByParts<Key>(value_columns, null_maps, key_sizes, rows, key_bits);
        if (keys)
        {
            if (skips_rows)
                removeKeysOfSkippedRows(keys->getData(), *null_map);
            return keys;
        }
    }

    const size_t num_keys = null_map ? rows - countBytesInFilter(*null_map) : rows;
    auto keys = ColumnVector<Key>::create(num_keys, Key(0));
    auto & data = keys->getData();

    /// Adds `get_part(row)`, which takes `bits` bits, to each key below the parts added before.
    size_t shift = key_bits;
    auto add_part = [&](size_t bits, auto && get_part)
    {
        shift -= bits;
        size_t key = 0;
        for (size_t row = 0; row < rows; ++row)
        {
            if (null_map && (*null_map)[row])
                continue;
            addBits(data[key], get_part(row), bits, shift);
            ++key;
        }
    };

    for (size_t i = 0; i < value_columns.size(); ++i)
    {
        const char * column_data = value_columns[i]->getRawData().data();
        const size_t size = key_sizes[i];
        const UInt8 * column_null_map = null_maps[i];

        /// With `transform_null_in`, `NULL` is a value that sorts after the other values of its column, as in
        /// `ORDER BY`: a nullable column starts with a bit that is set for `NULL`, whose value bits are zero.
        /// Any nonzero flag of the null map means `NULL`, so the bit takes its test, not its byte.
        if (column_null_map)
            add_part(1, [&](size_t row) { return Key(column_null_map[row] != 0); });

        callWithOrderedBits<Key>(*value_columns[i], size, [&](const auto & bits)
        {
            add_part(8 * size, [&](size_t row)
            {
                if (column_null_map && column_null_map[row])
                    return Key(0);
                return bits.encode(column_data + row * size);
            });
        });
    }

    return keys;
}

template ColumnPtr encodeFixedSizeKeys<UInt8>(const ColumnRawPtrs &, const Sizes &, size_t, std::optional<NullMapView>);
template ColumnPtr encodeFixedSizeKeys<UInt16>(const ColumnRawPtrs &, const Sizes &, size_t, std::optional<NullMapView>);
template ColumnPtr encodeFixedSizeKeys<UInt32>(const ColumnRawPtrs &, const Sizes &, size_t, std::optional<NullMapView>);
template ColumnPtr encodeFixedSizeKeys<UInt64>(const ColumnRawPtrs &, const Sizes &, size_t, std::optional<NullMapView>);
template ColumnPtr encodeFixedSizeKeys<UInt128>(const ColumnRawPtrs &, const Sizes &, size_t, std::optional<NullMapView>);
template ColumnPtr encodeFixedSizeKeys<UInt256>(const ColumnRawPtrs &, const Sizes &, size_t, std::optional<NullMapView>);

template <typename Key>
void decodeFixedSizeKeys(const IColumn & disk_keys, const Sizes & key_sizes, MutableColumns & key_columns)
{
    const auto & data = assert_cast<const ColumnVector<Key> &>(disk_keys).getData();

    size_t key_bits = 0;
    for (size_t i = 0; i < key_columns.size(); ++i)
        key_bits += 8 * key_sizes[i] + (typeid_cast<const ColumnNullable *>(key_columns[i].get()) ? 1 : 0);
    chassert(key_bits <= 8 * sizeof(Key));

    /// Takes the parts in the order in which `encodeFixedSizeKeys` adds them, from the most significant bits.
    size_t shift = key_bits;
    for (size_t i = 0; i < key_columns.size(); ++i)
    {
        IColumn * value_column = key_columns[i].get();
        NullMap * null_map = nullptr;
        if (auto * nullable = typeid_cast<ColumnNullable *>(value_column))
        {
            value_column = &nullable->getNestedColumn();
            null_map = &nullable->getNullMapData();
            --shift;
        }

        const size_t size = key_sizes[i];
        shift -= 8 * size;
        const Key value_mask = size == sizeof(Key) ? ~Key(0) : static_cast<Key>((Key(1) << (8 * size)) - 1);

        callWithOrderedBits<Key>(*value_column, size, [&](const auto & bits)
        {
            using Bits = std::decay_t<decltype(bits)>;
            if constexpr (requires { typename Bits::Value; })
            {
                /// A column of numbers without `NULL` takes its values in one pass that stores them in their
                /// own width, as `encodeFixedSizeKeysByBytes` reads them, without a virtual call per value.
                if (!null_map)
                {
                    using Value = typename Bits::Value;
                    const size_t old_rows = value_column->size();

                    /// A column of numbers is a `ColumnVector` or a `ColumnDecimal`, so its fixed-size values
                    /// are a `ColumnFixedSizeHelper` (see `callWithOrderedBits`).
                    auto * fixed_size_column = static_cast<ColumnFixedSizeHelper *>(value_column);
                    char * values
                        = fixed_size_column->template resizeRawData<sizeof(Value)>(old_rows + data.size()) + old_rows * sizeof(Value);
                    for (size_t row = 0; row < data.size(); ++row)
                        Bits::decode(static_cast<Key>((data[row] >> shift) & value_mask), values + row * sizeof(Value));
                    return;
                }
            }

            /// The widest value: the transforms of every width are instantiated, whatever the width of `Key`.
            char value[sizeof(UInt256)];
            for (const Key disk_key : data)
            {
                /// A `NULL` has zero value bits, and its nested value is the default, as everywhere else.
                if (null_map && ((disk_key >> (shift + 8 * size)) & Key(1)))
                {
                    null_map->push_back(UInt8(1));
                    value_column->insertDefault();
                    continue;
                }
                if (null_map)
                    null_map->push_back(UInt8(0));
                bits.decode(static_cast<Key>((disk_key >> shift) & value_mask), value);
                value_column->insertData(value, size);
            }
        });
    }
}

template void decodeFixedSizeKeys<UInt8>(const IColumn &, const Sizes &, MutableColumns &);
template void decodeFixedSizeKeys<UInt16>(const IColumn &, const Sizes &, MutableColumns &);
template void decodeFixedSizeKeys<UInt32>(const IColumn &, const Sizes &, MutableColumns &);
template void decodeFixedSizeKeys<UInt64>(const IColumn &, const Sizes &, MutableColumns &);
template void decodeFixedSizeKeys<UInt128>(const IColumn &, const Sizes &, MutableColumns &);
template void decodeFixedSizeKeys<UInt256>(const IColumn &, const Sizes &, MutableColumns &);

ColumnPtr computePrefixedHashes(const IColumn & column, size_t rows, std::optional<NullMapView> null_map)
{
    auto keys = ColumnVector<UInt128>::create();
    keys->reserve(rows);
    for (size_t row = 0; row < rows; ++row)
    {
        if (null_map && (*null_map)[row])
            continue;
        keys->getData().push_back(getPrefixedHash(column.getDataAt(row)));
    }
    return keys;
}

ColumnPtr computeHashedKeys(const ColumnRawPtrs & key_columns, const Sizes & key_sizes, size_t rows, std::optional<NullMapView> null_map)
{
    using HashedMethod = decltype(SetVariants::hashed)::element_type;
    HashedMethod::State state(key_columns, key_sizes, nullptr, {.skips_rows = null_map.has_value()});
    Arena pool;
    auto keys = ColumnVector<HashedMethod::Key>::create();
    keys->reserve(rows);
    for (size_t row = 0; row < rows; ++row)
    {
        if (null_map && (*null_map)[row])
            continue;
        auto key_holder = state.getKeyHolder(row, pool);
        keys->getData().push_back(keyHolderGetKey(key_holder));
    }
    return keys;
}

}
