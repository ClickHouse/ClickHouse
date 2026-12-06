#include <Interpreters/AggregatedData.h>
#include <Interpreters/AggregationCommon.h>
#include <Interpreters/AggregationMethod.h>
#include <Columns/ColumnFixedSizeHelper.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnNullable.h>
#include <IO/ReadBufferFromString.h>

namespace DB
{
template <typename FieldType, typename TData, bool consecutive_keys_optimization, bool nullable>
void AggregationMethodOneNumber<FieldType, TData, consecutive_keys_optimization, nullable>::insertKeyIntoColumns(
    const AggregationMethodOneNumber::Key & key,
    std::vector<IColumn *> & key_columns,
    const Sizes & /*key_sizes*/,
    const IColumn::SerializationSettings *)
{
    ColumnFixedSizeHelper * column = nullptr;
    if constexpr (nullable)
    {
        ColumnNullable & nullable_col = assert_cast<ColumnNullable &>(*key_columns[0]);
        ColumnUInt8 * null_map = assert_cast<ColumnUInt8 *>(&nullable_col.getNullMapColumn());
        null_map->insertDefault();
        column = static_cast<ColumnFixedSizeHelper *>(&nullable_col.getNestedColumn());
    }
    else
    {
        column = static_cast<ColumnFixedSizeHelper *>(key_columns[0]);
    }
    static_assert(sizeof(FieldType) <= sizeof(Key));
    const auto * key_holder = reinterpret_cast<const char *>(&key);
    if constexpr (sizeof(FieldType) < sizeof(Key) && std::endian::native == std::endian::big)
        column->insertRawData<sizeof(FieldType)>(key_holder + (sizeof(Key) - sizeof(FieldType)));
    else
        column->insertRawData<sizeof(FieldType)>(key_holder);
}

template struct AggregationMethodOneNumber<UInt8, AggregatedDataWithUInt8Key, false>;
template struct AggregationMethodOneNumber<UInt16, AggregatedDataWithUInt16Key, false>;
template struct AggregationMethodOneNumber<UInt32, AggregatedDataWithUInt64Key>;
template struct AggregationMethodOneNumber<UInt64, AggregatedDataWithUInt64Key>;
template struct AggregationMethodOneNumber<UInt32, AggregatedDataWithUInt64KeyVoid, false>;
template struct AggregationMethodOneNumber<UInt64, AggregatedDataWithUInt64KeyVoid, false>;
template struct AggregationMethodOneNumber<UInt32, AggregatedDataWithUInt64KeyVoidTwoLevel, false>;
template struct AggregationMethodOneNumber<UInt64, AggregatedDataWithUInt64KeyVoidTwoLevel, false>;
template struct AggregationMethodOneNumber<UInt32, AggregatedDataWithUInt64KeyTwoLevel>;
template struct AggregationMethodOneNumber<UInt64, AggregatedDataWithUInt64KeyTwoLevel>;
template struct AggregationMethodOneNumber<UInt64, AggregatedDataWithUInt64KeyHash64>;
template struct AggregationMethodOneNumber<UInt64, AggregatedDataWithUInt64KeyVoidHash64, false>;
template struct AggregationMethodOneNumber<UInt8, AggregatedDataWithNullableUInt8Key, false, true>;
template struct AggregationMethodOneNumber<UInt16, AggregatedDataWithNullableUInt16Key, false, true>;
template struct AggregationMethodOneNumber<UInt32, AggregatedDataWithNullableUInt32Key, true, true>;
template struct AggregationMethodOneNumber<UInt64, AggregatedDataWithNullableUInt64Key, true, true>;
template struct AggregationMethodOneNumber<UInt64, AggregatedDataWithNullableUInt64KeyHash64, true, true>;
template struct AggregationMethodOneNumber<UInt32, AggregatedDataWithNullableUInt32KeyTwoLevel, true, true>;
template struct AggregationMethodOneNumber<UInt64, AggregatedDataWithNullableUInt64KeyTwoLevel, true, true>;
template struct AggregationMethodOneNumber<UInt32, AggregatedDataWithNullableUInt32KeyVoid, false, true>;
template struct AggregationMethodOneNumber<UInt64, AggregatedDataWithNullableUInt64KeyVoid, false, true>;
template struct AggregationMethodOneNumber<UInt64, AggregatedDataWithNullableUInt64KeyVoidHash64, false, true>;
template struct AggregationMethodOneNumber<UInt32, AggregatedDataWithNullableUInt32KeyVoidTwoLevel, false, true>;
template struct AggregationMethodOneNumber<UInt64, AggregatedDataWithNullableUInt64KeyVoidTwoLevel, false, true>;
template struct AggregationMethodOneNumber<UInt8, AggregatedDataWithNullableUInt8Key, false>;
template struct AggregationMethodOneNumber<UInt16, AggregatedDataWithNullableUInt16Key, false>;
template struct AggregationMethodOneNumber<UInt32, AggregatedDataWithNullableUInt64Key>;
template struct AggregationMethodOneNumber<UInt64, AggregatedDataWithNullableUInt64Key>;
template struct AggregationMethodOneNumber<UInt32, AggregatedDataWithNullableUInt64KeyTwoLevel>;
template struct AggregationMethodOneNumber<UInt64, AggregatedDataWithNullableUInt64KeyTwoLevel>;

template <typename TData, bool nullable>
void AggregationMethodStringNoCache<TData, nullable>::insertKeyIntoColumns(
    std::string_view key, std::vector<IColumn *> & key_columns, const Sizes &, const IColumn::SerializationSettings *)
{
    if constexpr (nullable)
    {
        ColumnNullable & column_nullable = assert_cast<ColumnNullable &>(*key_columns[0]);
        assert_cast<ColumnString &>(column_nullable.getNestedColumn()).insertData(key.data(), key.size());
        column_nullable.getNullMapData().push_back(false);
    }
    else
    {
        assert_cast<ColumnString &>(*key_columns[0]).insertData(key.data(), key.size());
    }
}
template struct AggregationMethodStringNoCache<AggregatedDataWithShortStringKey>;
template struct AggregationMethodStringNoCache<AggregatedDataWithShortStringKeyTwoLevel>;
template struct AggregationMethodStringNoCache<AggregatedDataWithNullableShortStringKey, true>;
template struct AggregationMethodStringNoCache<AggregatedDataWithNullableShortStringKeyTwoLevel, true>;

template <typename TData>
void AggregationMethodFixedString<TData>::insertKeyIntoColumns(
    std::string_view key, std::vector<IColumn *> & key_columns, const Sizes &, const IColumn::SerializationSettings *)
{
    assert_cast<ColumnFixedString &>(*key_columns[0]).insertData(key.data(), key.size());
}
template struct AggregationMethodFixedString<AggregatedDataWithStringKeyHash64>;
template struct AggregationMethodFixedString<AggregatedDataWithNullableStringKey>;
template struct AggregationMethodFixedString<AggregatedDataWithNullableStringKeyTwoLevel>;


template <typename TData, bool nullable>
void AggregationMethodFixedStringNoCache<TData, nullable>::insertKeyIntoColumns(std::string_view key, std::vector<IColumn *> & key_columns, const Sizes &, const IColumn::SerializationSettings *)
{
    if constexpr (nullable)
        assert_cast<ColumnNullable &>(*key_columns[0]).insertData(key.data(), key.size());
    else
        assert_cast<ColumnFixedString &>(*key_columns[0]).insertData(key.data(), key.size());
}
template struct AggregationMethodFixedStringNoCache<AggregatedDataWithShortStringKey>;
template struct AggregationMethodFixedStringNoCache<AggregatedDataWithShortStringKeyTwoLevel>;
template struct AggregationMethodFixedStringNoCache<AggregatedDataWithNullableShortStringKey, true>;
template struct AggregationMethodFixedStringNoCache<AggregatedDataWithNullableShortStringKeyTwoLevel, true>;


template <typename SingleColumnMethod>
void AggregationMethodSingleLowCardinalityColumn<SingleColumnMethod>::insertKeyIntoColumns(
    const Key & key,
    std::vector<IColumn *> & key_columns_low_cardinality,
    const Sizes & /*key_sizes*/,
    const IColumn::SerializationSettings *)
{
    auto * col = assert_cast<ColumnLowCardinality *>(key_columns_low_cardinality[0]);

    if constexpr (std::is_same_v<Key, std::string_view>)
        col->insertData(key.data(), key.size());
    else
        col->insertData(reinterpret_cast<const char *>(&key), sizeof(key));
}
template struct AggregationMethodSingleLowCardinalityColumn<AggregationMethodOneNumber<UInt8, AggregatedDataWithNullableUInt8Key, false>>;
template struct AggregationMethodSingleLowCardinalityColumn<AggregationMethodOneNumber<UInt16, AggregatedDataWithNullableUInt16Key, false>>;
template struct AggregationMethodSingleLowCardinalityColumn<AggregationMethodOneNumber<UInt32, AggregatedDataWithNullableUInt64Key>>;
template struct AggregationMethodSingleLowCardinalityColumn<AggregationMethodOneNumber<UInt64, AggregatedDataWithNullableUInt64Key>>;
template struct AggregationMethodSingleLowCardinalityColumn<AggregationMethodString<AggregatedDataWithNullableStringKey>>;
template struct AggregationMethodSingleLowCardinalityColumn<AggregationMethodFixedString<AggregatedDataWithNullableStringKey>>;
template struct AggregationMethodSingleLowCardinalityColumn<AggregationMethodOneNumber<UInt32, AggregatedDataWithNullableUInt64KeyTwoLevel>>;
template struct AggregationMethodSingleLowCardinalityColumn<AggregationMethodOneNumber<UInt64, AggregatedDataWithNullableUInt64KeyTwoLevel>>;
template struct AggregationMethodSingleLowCardinalityColumn<AggregationMethodString<AggregatedDataWithNullableStringKeyTwoLevel>>;
template struct AggregationMethodSingleLowCardinalityColumn<AggregationMethodFixedString<AggregatedDataWithNullableStringKeyTwoLevel>>;


template <typename TData, bool has_nullable_keys, bool has_low_cardinality, bool consecutive_keys_optimization>
void AggregationMethodKeysFixed<TData, has_nullable_keys, has_low_cardinality, consecutive_keys_optimization>::insertKeyIntoColumns(
    const Key & key, std::vector<IColumn *> & key_columns, const Sizes & key_sizes, const IColumn::SerializationSettings *)
{
    /// The caller has already shuffled the columns into the packing order (see `shuffleKeyColumns`), so the
    /// key bytes map onto the columns sequentially and no unpack order is needed.
    unpackFixedKeyIntoColumns<has_nullable_keys>(key, /*unpack_order=*/ nullptr, key_columns, key_sizes);
}

template <typename TData>
void AggregationMethodNullableFixedKeys<TData>::insertKeyIntoColumns(
    const Key & key, std::vector<IColumn *> & key_columns, const Sizes & key_sizes, const IColumn::SerializationSettings *)
{
    /// The values of the keys follow each other from the first byte of the narrow form, but for the keys that are
    /// NULL, whose bits the last byte holds (see `NullableFixedKey`).
    const char * bytes = reinterpret_cast<const char *>(&key.narrow);
    const UInt8 bitmap = key.has_null ? static_cast<UInt8>(bytes[sizeof(key.narrow) - 1]) : 0;
    size_t pos = 0;
    for (size_t i = 0; i < key_columns.size(); ++i)
    {
        IColumn * column = key_columns[i];
        if (auto * nullable_column = typeid_cast<ColumnNullable *>(column))
        {
            const bool is_null = (bitmap >> i) & 1;
            nullable_column->getNullMapData().push_back(is_null);
            column = &nullable_column->getNestedColumn();
            if (is_null)
            {
                column->insertDefault();
                continue;
            }
        }
        column->insertData(bytes + pos, key_sizes[i]);
        pos += key_sizes[i];
    }
}

namespace
{

/// The values of key `key_index` of `num_keys` keys (see `NullableFixedKey`) written to `out`, `value_size` bytes each,
/// zero bytes for a NULL, and its null flags to `null_map` if it is not `nullptr`. `offset_without_null` is the offset of
/// its value in a key without a NULL.
template <size_t value_size, typename Key>
void unpackNullableFixedKeyColumn(
    const Key * keys, size_t num_keys, size_t key_index, size_t offset_without_null, const Sizes & key_sizes, char * __restrict out, UInt8 * __restrict null_map)
{
    for (size_t row = 0; row < num_keys; ++row)
    {
        const char * bytes = reinterpret_cast<const char *>(&keys[row].narrow);
        char * dst = out + row * value_size;
        if (likely(!keys[row].has_null))
        {
            memcpy(dst, bytes + offset_without_null, value_size);
            if (null_map)
                null_map[row] = 0;
            continue;
        }

        /// The values of the keys that are not NULL follow each other, and the last byte holds the null bitmap.
        const UInt8 bitmap = static_cast<UInt8>(bytes[sizeof(keys[row].narrow) - 1]);
        const bool is_null = (bitmap >> key_index) & 1;
        if (null_map)
            null_map[row] = is_null;
        if (is_null)
        {
            memset(dst, 0, value_size);
            continue;
        }
        size_t offset = 0;
        for (size_t i = 0; i < key_index; ++i)
            if (!((bitmap >> i) & 1))
                offset += key_sizes[i];
        memcpy(dst, bytes + offset, value_size);
    }
}

}

/// Inserts `num_keys` keys of the split nullable fixed-key method (see `NullableFixedKey`) as its `insertKeyIntoColumns`
/// does, but column by column: each key column is looked at once for all of them, and its values are written into its
/// buffer rather than inserted one by one.
template <typename Key>
void insertNullableFixedKeysIntoColumns(const Key * keys, size_t num_keys, std::vector<IColumn *> & key_columns, const Sizes & key_sizes)
{
    if (num_keys == 0)
        return;

    size_t offset_without_null = 0;
    for (size_t i = 0; i < key_columns.size(); ++i)
    {
        IColumn * column = key_columns[i];
        UInt8 * null_map = nullptr;
        if (auto * nullable_column = typeid_cast<ColumnNullable *>(column))
        {
            auto & null_map_data = nullable_column->getNullMapData();
            const size_t old_size = null_map_data.size();
            null_map_data.resize(old_size + num_keys);
            null_map = null_map_data.data() + old_size;
            column = &nullable_column->getNestedColumn();
        }

        const size_t value_size = key_sizes[i];
        /// The values of a `FixedString` are in a buffer of bytes; any other fixed-width key column holds them in a buffer
        /// of elements of their width (see `ColumnFixedSizeHelper`).
        const auto write = [&]<size_t size>()
        {
            auto * helper = static_cast<ColumnFixedSizeHelper *>(column);
            const size_t old_size = column->size();
            char * out = helper->template resizeRawData<size>(old_size + num_keys) + old_size * size;
            unpackNullableFixedKeyColumn<size>(keys, num_keys, i, offset_without_null, key_sizes, out, null_map);
        };

        const bool is_fixed_string = typeid_cast<ColumnFixedString *>(column) != nullptr;
        if (!is_fixed_string && value_size == 1)
            write.template operator()<1>();
        else if (!is_fixed_string && value_size == 2)
            write.template operator()<2>();
        else if (!is_fixed_string && value_size == 4)
            write.template operator()<4>();
        else if (!is_fixed_string && value_size == 8)
            write.template operator()<8>();
        else if (!is_fixed_string && value_size == 16)
            write.template operator()<16>();
        else
        {
            /// Inserted one by one, as `insertKeyIntoColumns` does.
            [[maybe_unused]] const size_t old_size = column->size();
            for (size_t row = 0; row < num_keys; ++row)
            {
                const char * bytes = reinterpret_cast<const char *>(&keys[row].narrow);
                const UInt8 bitmap = keys[row].has_null ? static_cast<UInt8>(bytes[sizeof(keys[row].narrow) - 1]) : 0;
                const bool is_null = (bitmap >> i) & 1;
                if (null_map)
                    null_map[row] = is_null;
                if (is_null)
                {
                    column->insertDefault();
                    continue;
                }
                size_t offset = 0;
                for (size_t k = 0; k < i; ++k)
                    if (!((bitmap >> k) & 1))
                        offset += key_sizes[k];
                column->insertData(bytes + offset, value_size);
            }
            chassert(column->size() == old_size + num_keys);
        }
        offset_without_null += value_size;
    }
}

template void insertNullableFixedKeysIntoColumns<NullableFixedKey<UInt128>>(
    const NullableFixedKey<UInt128> *, size_t, std::vector<IColumn *> &, const Sizes &);

template struct AggregationMethodNullableFixedKeys<AggregatedDataWithNullableKeys128Split>;
template struct AggregationMethodNullableFixedKeys<AggregatedDataWithNullableKeys128SplitTwoLevel>;
template struct AggregationMethodNullableFixedKeys<AggregatedDataWithNullableKeys128SplitVoid>;
template struct AggregationMethodNullableFixedKeys<AggregatedDataWithNullableKeys128SplitVoidTwoLevel>;

template struct AggregationMethodKeysFixed<AggregatedDataWithUInt16Key, false, false, false>;
template struct AggregationMethodKeysFixed<AggregatedDataWithUInt32Key>;
template struct AggregationMethodKeysFixed<AggregatedDataWithUInt64Key>;
template struct AggregationMethodKeysFixed<AggregatedDataWithKeys128>;
template struct AggregationMethodKeysFixed<AggregatedDataWithKeys256>;
/// Void-mapped variants for `GROUP BY` without aggregate functions.
template struct AggregationMethodKeysFixed<AggregatedDataWithUInt32KeyVoid>;
template struct AggregationMethodKeysFixed<AggregatedDataWithUInt64KeyVoid>;
template struct AggregationMethodKeysFixed<AggregatedDataWithKeys128Void>;
template struct AggregationMethodKeysFixed<AggregatedDataWithKeys256Void>;
template struct AggregationMethodKeysFixed<AggregatedDataWithUInt32KeyVoidTwoLevel>;
template struct AggregationMethodKeysFixed<AggregatedDataWithUInt64KeyVoidTwoLevel>;
template struct AggregationMethodKeysFixed<AggregatedDataWithKeys128VoidTwoLevel>;
template struct AggregationMethodKeysFixed<AggregatedDataWithKeys256VoidTwoLevel>;
template struct AggregationMethodKeysFixed<AggregatedDataWithUInt32KeyTwoLevel>;
template struct AggregationMethodKeysFixed<AggregatedDataWithUInt64KeyTwoLevel>;
template struct AggregationMethodKeysFixed<AggregatedDataWithKeys128TwoLevel>;
template struct AggregationMethodKeysFixed<AggregatedDataWithKeys256TwoLevel>;
template struct AggregationMethodKeysFixed<AggregatedDataWithKeys128Hash64>;
template struct AggregationMethodKeysFixed<AggregatedDataWithKeys256Hash64>;
template struct AggregationMethodKeysFixed<AggregatedDataWithKeys128VoidHash64>;
template struct AggregationMethodKeysFixed<AggregatedDataWithKeys256VoidHash64>;
template struct AggregationMethodKeysFixed<AggregatedDataWithKeys128, true>;
template struct AggregationMethodKeysFixed<AggregatedDataWithKeys256, true>;
template struct AggregationMethodKeysFixed<AggregatedDataWithKeys128Hash64, true>;
template struct AggregationMethodKeysFixed<AggregatedDataWithKeys256Hash64, true>;
template struct AggregationMethodKeysFixed<AggregatedDataWithKeys128TwoLevel, true>;
template struct AggregationMethodKeysFixed<AggregatedDataWithKeys256TwoLevel, true>;
template struct AggregationMethodKeysFixed<AggregatedDataWithKeys128Void, true>;
template struct AggregationMethodKeysFixed<AggregatedDataWithKeys256Void, true>;
template struct AggregationMethodKeysFixed<AggregatedDataWithKeys128VoidHash64, true>;
template struct AggregationMethodKeysFixed<AggregatedDataWithKeys256VoidHash64, true>;
template struct AggregationMethodKeysFixed<AggregatedDataWithKeys128VoidTwoLevel, true>;
template struct AggregationMethodKeysFixed<AggregatedDataWithKeys256VoidTwoLevel, true>;
template struct AggregationMethodKeysFixed<AggregatedDataWithKeys128, false, true>;
template struct AggregationMethodKeysFixed<AggregatedDataWithKeys256, false, true>;
template struct AggregationMethodKeysFixed<AggregatedDataWithKeys128TwoLevel, false, true>;
template struct AggregationMethodKeysFixed<AggregatedDataWithKeys256TwoLevel, false, true>;


template <typename TData>
void AggregationMethodKeysAndPackedString<TData>::insertKeyIntoColumns(
    const Key & key, std::vector<IColumn *> & key_columns, const Sizes & key_sizes, const IColumn::SerializationSettings *)
{
    /// The caller has already shuffled the columns into the order of the key's bytes (see
    /// `shuffleKeyColumns`), so the fixed-width values map onto the columns sequentially; the `String` column
    /// has no value size.
    const char * fixed_values = reinterpret_cast<const char *>(&key.keys);
    for (size_t i = 0; i < key_columns.size(); ++i)
    {
        if (key_sizes[i] == 0)
        {
            /// The column of a `LowCardinality(String)` key is a `ColumnLowCardinality`, which inserts the
            /// string into its dictionary.
            const auto str = static_cast<std::string_view>(key.str);
            key_columns[i]->insertData(str.data(), str.size());
        }
        else
        {
            key_columns[i]->insertData(fixed_values, key_sizes[i]);
            fixed_values += key_sizes[i];
        }
    }
}

template struct AggregationMethodKeysAndPackedString<AggregatedDataWithKeys32AndPackedString>;
template struct AggregationMethodKeysAndPackedString<AggregatedDataWithKeys64AndPackedString>;
template struct AggregationMethodKeysAndPackedString<AggregatedDataWithKeys128AndPackedString>;
template struct AggregationMethodKeysAndPackedString<AggregatedDataWithKeys32AndPackedStringTwoLevel>;
template struct AggregationMethodKeysAndPackedString<AggregatedDataWithKeys64AndPackedStringTwoLevel>;
template struct AggregationMethodKeysAndPackedString<AggregatedDataWithKeys128AndPackedStringTwoLevel>;
template struct AggregationMethodKeysAndPackedString<AggregatedDataWithKeys32AndPackedStringVoid>;
template struct AggregationMethodKeysAndPackedString<AggregatedDataWithKeys64AndPackedStringVoid>;
template struct AggregationMethodKeysAndPackedString<AggregatedDataWithKeys128AndPackedStringVoid>;
template struct AggregationMethodKeysAndPackedString<AggregatedDataWithKeys32AndPackedStringVoidTwoLevel>;
template struct AggregationMethodKeysAndPackedString<AggregatedDataWithKeys64AndPackedStringVoidTwoLevel>;
template struct AggregationMethodKeysAndPackedString<AggregatedDataWithKeys128AndPackedStringVoidTwoLevel>;


template <typename TData, bool nullable, bool prealloc>
void AggregationMethodSerialized<TData, nullable, prealloc>::insertKeyIntoColumns(
    std::string_view key, std::vector<IColumn *> & key_columns, const Sizes &, const IColumn::SerializationSettings * settings)
{
    ReadBufferFromString buf(key);
    for (auto & column : key_columns)
        column->deserializeAndInsertFromArena(buf, settings);
}

template struct AggregationMethodSerialized<AggregatedDataWithStringKey>;
template struct AggregationMethodSerialized<AggregatedDataWithStringKeyTwoLevel>;
template struct AggregationMethodSerialized<AggregatedDataWithStringKeyHash64>;
// AggregationMethodNullableSerialized
template struct AggregationMethodSerialized<AggregatedDataWithStringKey, true, false>;
template struct AggregationMethodSerialized<AggregatedDataWithStringKeyTwoLevel, true, false>;
template struct AggregationMethodSerialized<AggregatedDataWithStringKeyHash64, true, false>;
// AggregationMethodPreallocSerialized
template struct AggregationMethodSerialized<AggregatedDataWithStringKey, false, true>;
template struct AggregationMethodSerialized<AggregatedDataWithStringKeyTwoLevel, false, true>;
template struct AggregationMethodSerialized<AggregatedDataWithStringKeyHash64, false, true>;
// AggregationMethodNullablePreallocSerialized
template struct AggregationMethodSerialized<AggregatedDataWithStringKey, true, true>;
template struct AggregationMethodSerialized<AggregatedDataWithStringKeyTwoLevel, true, true>;
template struct AggregationMethodSerialized<AggregatedDataWithStringKeyHash64, true, true>;

// Void-mapped serialized variants (GROUP BY without aggregate functions).
template struct AggregationMethodSerialized<AggregatedDataWithStringKeyVoid>;
template struct AggregationMethodSerialized<AggregatedDataWithStringKeyVoidTwoLevel>;
template struct AggregationMethodSerialized<AggregatedDataWithStringKeyVoidHash64>;
template struct AggregationMethodSerialized<AggregatedDataWithStringKeyVoid, true, false>;
template struct AggregationMethodSerialized<AggregatedDataWithStringKeyVoidTwoLevel, true, false>;
template struct AggregationMethodSerialized<AggregatedDataWithStringKeyVoidHash64, true, false>;
template struct AggregationMethodSerialized<AggregatedDataWithStringKeyVoid, false, true>;
template struct AggregationMethodSerialized<AggregatedDataWithStringKeyVoidTwoLevel, false, true>;
template struct AggregationMethodSerialized<AggregatedDataWithStringKeyVoidHash64, false, true>;
template struct AggregationMethodSerialized<AggregatedDataWithStringKeyVoid, true, true>;
template struct AggregationMethodSerialized<AggregatedDataWithStringKeyVoidTwoLevel, true, true>;
template struct AggregationMethodSerialized<AggregatedDataWithStringKeyVoidHash64, true, true>;

}
