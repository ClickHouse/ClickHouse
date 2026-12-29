#include <Interpreters/HashJoin/HashJoinTable.h>

#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/ColumnsNumber.h>
#include <Interpreters/HashJoin/JoinKeySketch.h>
#include <Common/ColumnsHashing/Hash128ManyRows.h>
#include <Common/Exception.h>
#include <Common/HashTable/Hash.h>
#include <Common/iota.h>
#include <base/sanitizer_defs.h>
#include <Functions/castTypeToEither.h>
#include <Interpreters/RuntimeBloomFilterHash.h>
#include <Interpreters/joinDispatch.h>
#include <Processors/QueryPlan/RuntimeFilterLookup.h>

#include <algorithm>
#include <bit>
#include <limits>
#include <span>

#include <xxhash.h>

namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
extern const int UNSUPPORTED_JOIN_KEYS;
}

namespace
{

HashJoin::Type toTwoLevelType(HashJoin::Type type)
{
    using Type = HashJoin::Type;

    switch (type)
    {
        case Type::key8: return Type::two_level_key8;
        case Type::key16: return Type::two_level_key16;
        case Type::key32: return Type::two_level_key32;
        case Type::key64: return Type::two_level_key64;
        case Type::key_string: return Type::two_level_key_string;
        case Type::key_fixed_string: return Type::two_level_key_fixed_string;
        case Type::keys32: return Type::two_level_keys32;
        case Type::keys64: return Type::two_level_keys64;
        case Type::keys128: return Type::two_level_keys128;
        case Type::keys256: return Type::two_level_keys256;
        case Type::hashed: return Type::two_level_hashed;
        case Type::key_packed_string: return Type::two_level_key_packed_string;
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Hash join map type {} has no two-level variant", type);
    }
}

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wused-but-marked-unused"
/// The 64-bit hash of a map key that `JoinKeySketch` takes.
template <typename Key>
ALWAYS_INLINE UInt64 sketchHash(const Key & key)
{
    if constexpr (std::unsigned_integral<Key>)
        /// Spread small integers across the high register bits independently of the join map.
        return intHash64(static_cast<UInt64>(key) ^ 0x9e3779b97f4a7c15ULL);
    else
    {
        const std::string_view bytes = detail::keyBytes(key);
        return XXH_INLINE_XXH3_64bits(bytes.data(), bytes.size());
    }
}

/// The sketch can hash the same column bytes directly without building the packed or hashed key.
ALWAYS_INLINE UInt64 hashParts(const ColumnsHashing::Hash128ManyRows::Parts & parts, size_t row)
{
    UInt64 hash = 0;
    for (const auto & part : parts)
    {
        if (part.null_map && part.null_map[row])
            hash = XXH_INLINE_XXH3_64bits_withSeed(nullptr, 0, ~hash);
        else if (part.offsets)
        {
            const size_t start = part.offsets[ssize_t(row) - 1];
            hash = XXH_INLINE_XXH3_64bits_withSeed(part.data + start, part.offsets[row] - start, hash);
        }
        else
            hash = XXH_INLINE_XXH3_64bits_withSeed(part.data + row * part.size, part.size, hash);
    }
    return hash;
}
#pragma clang diagnostic pop

}

HashJoinTable::HashJoinTable(
    Type key_class,
    Sizes key_sizes_,
    JoinKind kind,
    JoinStrictness strictness,
    JoinMapsKind maps_kind,
    const HashJoinBuildLayout & layout,
    RobinHoodMode robin_hood_mode,
    JoinGrowthBudget & growth_budget)
    : key_type(layout.two_level ? toTwoLevelType(key_class) : key_class)
    , key_sizes(std::move(key_sizes_))
    , table_budget(growth_budget)
    , slots(layout.num_slots)
    /// The two-level maps have the Robin Hood grower, except the direct-addressed ones, whose buckets a round never sizes.
    , robin_hood_buckets(layout.two_level ? robin_hood_mode : RobinHoodMode::Never)
{
    joinDispatchInit(kind, strictness, maps, maps_kind);
    std::visit([&](auto & maps_) { maps_.create(key_type, robin_hood_mode, &table_budget); }, maps);
}

void HashJoinTable::usePackedIntegerKeys(PackedIntegerJoinKeys packing)
{
    if (keys())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot pack the integer keys of a join table that holds {} keys", keys());

    const Type packed_type = roundBuckets() > 1 ? Type::two_level_key64 : Type::key64;
    std::visit(
        [&](auto & maps_)
        {
            maps_.create(packed_type, robin_hood_buckets, &table_budget);
            maps_.visit(key_type, [](auto & map) { map.reset(); });
        },
        maps);
    key_type = packed_type;
    key_sizes = {sizeof(UInt64)};
    packed_integer_keys = std::move(packing);
}

void HashJoinTable::throwKeysNotRecoverable(Type type)
{
    throw Exception(
        ErrorCodes::UNSUPPORTED_JOIN_KEYS,
        "Cannot read a Join table whose keys are stored as {}: the key values are not recoverable "
        "from the map. Read it with a JOIN or joinGet instead",
        type);
}

namespace detail
{

std::vector<size_t> packedKeyOrder(const Sizes & clause_sizes, const std::optional<Sizes> & packed_sizes)
{
    std::vector<size_t> order(clause_sizes.size());
    if (!packed_sizes)
    {
        iota(order.data(), order.size(), size_t{0});
        return order;
    }

    if (packed_sizes->size() != clause_sizes.size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "StorageJoin packed key has {} components but the join has {} keys",
            packed_sizes->size(),
            clause_sizes.size());

    std::vector<bool> taken(clause_sizes.size(), false);
    for (size_t position = 0; position < packed_sizes->size(); ++position)
    {
        auto slot = clause_sizes.size();
        for (size_t i = 0; i < clause_sizes.size(); ++i)
        {
            if (!taken[i] && clause_sizes[i] == (*packed_sizes)[position])
            {
                slot = i;
                break;
            }
        }
        if (slot == clause_sizes.size())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "StorageJoin has no key of size {} left to pack", (*packed_sizes)[position]);
        taken[slot] = true;
        order[position] = slot;
    }
    return order;
}

void insertKey(MutableColumns & columns, const KeyLayout & layout, std::string_view key, size_t times)
{
    for (size_t i = 0; i < times; ++i)
    {
        if (layout.whole_key_pos)
            columns[*layout.whole_key_pos]->insertData(key.data(), key.size());
        else
            for (const auto & column : layout.packed)
                columns[column.output_pos]->insertData(key.data() + column.offset, column.width);
    }
}

namespace
{

size_t
countJoinedRows(std::optional<NullMapView> null_map, const JoinCommon::JoinMask & join_mask, const ScatteredBlock::Selector & selector)
{
    if (join_mask.getKind() == JoinCommon::JoinMask::Kind::AllFalse)
        return 0;
    if (join_mask.getKind() == JoinCommon::JoinMask::Kind::AllTrue)
    {
        if (!null_map)
            return selector.size();
        if (selector.isContinuousRange())
        {
            const auto [first, second] = selector.getRange();
            return second - first - countBytesInFilter(null_map->data(), first, second);
        }
    }

    size_t joined_rows = 0;
    if (selector.isContinuousRange())
    {
        const auto [first, second] = selector.getRange();
        for (size_t row = first; row < second; ++row)
            joined_rows += !(null_map && (*null_map)[row]) && !join_mask.isRowFiltered(row);
    }
    else
    {
        for (const UInt64 row : selector.getIndexes().getData())
            joined_rows += !(null_map && (*null_map)[row]) && !join_mask.isRowFiltered(row);
    }
    return joined_rows;
}

}

ColumnsHashing::RowRange joinKeyRows(
    std::optional<NullMapView> null_map,
    const JoinCommon::JoinMask & join_mask,
    const ScatteredBlock::Selector & selector,
    bool count_asked_rows)
{
    if (selector.size() == 0)
        return {.begin = 0, .end = 0};

    const size_t begin = selector[0];
    const size_t end = selector[selector.size() - 1] + 1;
    const bool skips_rows = !selector.isContinuousRange() || join_mask.getKind() != JoinCommon::JoinMask::Kind::AllTrue
        || (null_map && !memoryIsZero(null_map->data(), begin, end));
    return {
        .begin = begin,
        .end = end,
        .skips_rows = skips_rows,
        .asks_few_rows
        = skips_rows && count_asked_rows && ColumnsHashing::asksAboutFewRows(countJoinedRows(null_map, join_mask, selector), end - begin),
    };
}
}

void HashJoinTable::freezeForProbing()
{
    amac_support = AmacSupport::Unsupported;
    auto finish_fill = [&]<typename Table>(const std::shared_ptr<Table> & table)
    {
        if (!table)
            return;
        table->computeBucketPrefix();
        if constexpr (is_partitioned_fixed_table<Table>)
            table->restoreMinMaxOptimization();
        else
        {
            static_assert(Table::NUM_BUCKETS <= NUM_HASH_TABLE_BUCKETS);
            for (size_t i = 0; i < Table::NUM_BUCKETS; ++i)
                bucket_is_robin_hood[i] = table->isRobinHood(i);
            has_robin_hood_buckets = std::ranges::contains(bucket_is_robin_hood, true);
            /// AMAC does its own prefetching, so `auto` uses the ordinary prefetch threshold.
            amac_support
                = table->getBufferSizeInBytes() > getMinBytesForPrefetchInJoin() ? AmacSupport::LargeTable : AmacSupport::SmallTable;
        }
    };
    std::visit([&](auto & maps_) { maps_.visit(key_type, finish_fill); }, maps);
}

void HashJoinTable::computeBucketPrefixes()
{
    auto compute = []<typename Table>(const std::shared_ptr<Table> & table)
    {
        if (table)
            table->computeBucketPrefix();
    };
    std::visit([&](auto & maps_) { maps_.visit(key_type, compute); }, maps);
}

size_t HashJoinTable::bufferBytes() const
{
    return std::visit([&](const auto & m) { return m.visit(key_type, [](const auto & map) { return map ? map->getBufferSizeInBytes() : 0; }); }, maps);
}

size_t HashJoinTable::bufferSizeInCells() const
{
    return std::visit([&](const auto & m) { return m.visit(key_type, [](const auto & map) { return map ? map->getBufferSizeInCells() : 0; }); }, maps);
}

HashJoinTable::BucketGrowth HashJoinTable::bucketGrowth(size_t target) const
{
    auto project = [target]<typename Table>(const std::shared_ptr<Table> & map) -> BucketGrowth
    {
        BucketGrowth growth;
        if (!map)
            return growth;
        if constexpr (is_partitioned_fixed_table<Table>)
            growth.cells = map->getBufferSizeInCells();
        else
        {
            size_t extra = 0;
            size_t largest_old = 0;
            for (size_t i = 0; i < Table::NUM_BUCKETS; ++i)
            {
                const size_t current = map->impls[i].getBufferSizeInCells();
                growth.cells += std::max(current, target);
                if (current < target)
                {
                    extra += target - current;
                    /// A bucket without keys has only its small initial buffer.
                    if (!map->impls[i].empty())
                        largest_old = std::max(largest_old, current);
                }
            }
            growth.extra_bytes = extra * sizeof(typename Table::cell_type);
            growth.old_buffer_bytes = largest_old * sizeof(typename Table::cell_type);
        }
        return growth;
    };
    return std::visit([&](const auto & m) { return m.visit(key_type, project); }, maps);
}

size_t HashJoinTable::cellSize() const
{
    return std::visit(
        [&](const auto & maps_)
        { return maps_.visit(key_type, []<typename Table>(const std::shared_ptr<Table> &) { return sizeof(typename Table::cell_type); }); },
        maps);
}

size_t HashJoinTable::roundBuckets() const
{
    return dispatchType([]<Type TYPE>() -> size_t
    {
        using Table = JoinMapOf<TYPE, HashJoin::MapsSet>;
        return is_partitioned_fixed_table<Table> ? 0 : Table::NUM_BUCKETS;
    });
}

size_t HashJoinTable::insertScratchBytes(const JoinOnKeyColumns & keys) const
{
    const size_t rows = keys.join_mask_column.getSize();
    if (!rows)
        return 0;
    return dispatchType([&]<Type TYPE>() -> size_t
    {
        using Map = JoinMapOf<TYPE, HashJoin::MapsSet>;
        using Getter = typename KeyGetterForType<TYPE, Map>::Type;
        /// A parallel insert routes the block by slot, then reads the same keys in each slot.
        const size_t count = slots.size();
        size_t bytes = count == 1 ? 0 : rows * (sizeof(UInt8) + sizeof(UInt32))
            + (count + 1) * sizeof(size_t) + count * sizeof(std::span<const UInt32>);
        /// Without an `ON` filter a null map can serve as the skip mask. A serial insert reads the filter in place, unless it prepares keys.
        const bool filters = keys.join_mask_column.getKind() != JoinCommon::JoinMask::Kind::AllTrue;
        if (PreparedKeyGetter<Getter> ? filters || !keys.null_map : filters && count > 1)
            bytes += rows + IColumn::Filter::pad_left + IColumn::Filter::pad_right;
        if constexpr (PreparedKeyGetter<Getter>)
        {
            using Keys = PaddedPODArray<UInt128>;
            if (count > 1)
                bytes += rows * sizeof(UInt128) + Keys::pad_left + Keys::pad_right;
            else
            {
                constexpr size_t window = Getter::max_chunk_rows + PrefetchingHelper::getMaxLookAheadValue();
                bytes += std::bit_ceil(std::min(window, rows) * sizeof(UInt128) + Keys::pad_left + Keys::pad_right);
            }
            if constexpr (TYPE == Type::hashed || TYPE == Type::two_level_hashed)
                bytes += std::bit_ceil(
                    ColumnsHashing::Hash128ManyRows::max_chunk_bytes + PaddedPODArray<UInt8>::pad_left + PaddedPODArray<UInt8>::pad_right);
        }
        else if constexpr (requires { Getter::estimatePreparedKeysMemory(rows, key_sizes); })
            bytes += Getter::estimatePreparedKeysMemory(rows, key_sizes);
        if (packed_integer_keys)
            bytes += rows * sizeof(UInt64) + PaddedPODArray<UInt64>::pad_left + PaddedPODArray<UInt64>::pad_right;
        return bytes;
    });
}

size_t HashJoinTable::grownBucketCells(size_t keys) const
{
    if (roundBuckets() == 1)
    {
        HashJoin::JoinHashTableGrowerSingleLevel grower;
        grower.set(BuildSlots::min_keys_per_bucket);
        while (grower.overflow(keys))
            grower.increaseSize();
        return grower.bufSize();
    }

    HashJoin::JoinTwoLevelHashTableGrower grower;
    /// With `OnMemoryPressure` a bucket switches to the Robin Hood mode only when the budget says so, which a plan cannot know.
    grower.setRobinHoodMode(robin_hood_buckets == RobinHoodMode::Always ? RobinHoodMode::Always : RobinHoodMode::Never, nullptr);
    grower.set(BuildSlots::min_keys_per_bucket);
    while (grower.overflow(keys))
        grower.increaseSize();
    return grower.isRobinHood() ? 0 : grower.bufSize();
}

/// The sketch only reads keys. Use the set's getter for every mapped type. A chunked getter packs 16-byte keys without a
/// second block-sized buffer before admission.
template <HashJoin::Type TYPE>
void HashJoinTable::sketchKeysTyped(const JoinOnKeyColumns & keys, JoinKeySketch & sketch) const
{
    using Map = JoinMapOf<TYPE, HashJoin::MapsSet>;
    using KeyGetter = ColumnsHashing::ChunkedState<typename KeyGetterForType<TYPE, Map>::Type>;

    const size_t num_rows = keys.join_mask_column.getSize();
    const size_t eligible = detail::countJoinedRows(keys.null_map, keys.join_mask_column, ScatteredBlock::Selector(num_rows));
    sketch.eligible_rows += eligible;
    if (!eligible)
        return;

    /// Read the null map and the `ON` filter in place: merged skip bytes take a byte per row.
    const bool skips = eligible != num_rows;
    const UInt8 * const nulls = skips && keys.null_map ? keys.null_map->data() : nullptr;
    const UInt8 * const filter = skips ? keys.join_mask_column.getRawDataOrNull() : nullptr;

    using Hasher = ColumnsHashing::Hash128ManyRows;
    auto columns = keys.key_columns;
    /// The last `ASOF` key is the inequality, outside the hash.
    if (holds<HashJoin::MapsAsof>())
        columns.pop_back();
#if defined(__x86_64__)
    constexpr bool prefetch = true;
#else
    constexpr bool prefetch = false;
#endif
    Hasher::Parts parts;
    auto scan_rows = [&](auto hash_row, auto is_skipped)
    {
        /// On x86 prefetch the first read of a cache line. ARM's hardware prefetcher keeps up.
        size_t step = num_rows;
        if (prefetch && !parts.empty())
        {
            size_t width = 1;
            for (const auto & part : parts)
                width = std::max<size_t>(width, part.offsets ? part.offsets[num_rows - 1] / num_rows : part.size);
            step = std::bit_floor(std::max<size_t>(1, 64 / width));
        }
        for (size_t line = 0; line < num_rows; line += step)
        {
            const size_t ahead = line + 256;
            if (prefetch && ahead < num_rows)
                for (const auto & part : parts)
                    __builtin_prefetch(part.data + (part.offsets ? part.offsets[ahead - 1] : ahead * part.size));
            const size_t end = std::min(num_rows, line + step);
            for (size_t row = line; row < end; ++row)
                if (!is_skipped(row))
                    sketch.insert(hash_row(row));
        }
    };
    auto scan = [&](auto hash_row)
    {
        if (filter)
            scan_rows(hash_row, [=](size_t row) { return !filter[row] || (nulls && nulls[row]); });
        else
            scan_rows(hash_row, [=](size_t row) { return nulls && nulls[row]; });
    };

    if constexpr (PreparedKeyGetter<KeyGetter>)
    {
        parts = Hasher::keyParts(columns);
        if (!parts.empty())
            return scan([&](size_t row) { return hashParts(parts, row); });
    }
    KeyGetter key_getter = createJoinKeyGetter<KeyGetter, false>(columns, key_sizes);
    IColumn::Filter skip_buffer;
    if constexpr (PreparedKeyGetter<KeyGetter>)
        key_getter.prepareRange({0, num_rows}, key_getter.skipOrAllSelected(skips ? keys.buildRowSkipData(skip_buffer) : nullptr));
    else if constexpr (prefetch && !detail::PacksKeysIntoBlob<KeyGetter>)
        parts = Hasher::keyParts(columns);
    Arena scratch_pool;
    scan([&](size_t row)
    {
        auto key_holder = key_getter.getKeyHolder(row, scratch_pool);
        return sketchHash(keyHolderGetKey(key_holder));
    });
}

void HashJoinTable::sketchKeys(const JoinOnKeyColumns & keys, JoinKeySketch & sketch) const
{
    dispatchType([&]<Type TYPE>() { sketchKeysTyped<TYPE>(keys, sketch); });
}

size_t HashJoinTable::mapKeySize() const
{
    return std::visit(
        [&](const auto & maps_)
        { return maps_.visit(key_type, []<typename Table>(const std::shared_ptr<Table> &) { return sizeof(typename Table::key_type); }); },
        maps);
}

/// The keys are reinterpreted signed values, so the range is computed in wrapping unsigned arithmetic.
template <bool is_signed, typename Key, typename Maps>
NO_SANITIZE_UNSIGNED_OVERFLOW
bool HashJoinTable::tryConvertToFixedHashMapImpl(Maps & maps_, size_t max_buffer_bytes)
{
    using SignedKey = std::make_signed_t<Key>;

    static constexpr size_t MAX_RANGE = (1ULL << 18);
    /// Limits conversion to cases where FixedHashMaps larger than 2^16 have at least 25% fill factor,
    /// ensuring they use at most around twice the memory of the source HashMap.
    static constexpr size_t MAX_RANGE_SPARSITY_FACTOR = 4;

    constexpr bool is_32 = std::is_same_v<Key, UInt32>;
    constexpr Type source_type = is_32 ? Type::key32 : Type::key64;
    auto & source_map = *maps_.template mapOf<source_type>();

    if (source_map.empty() || source_map.size() > MAX_RANGE)
        return false;

    size_t key_count = source_map.size();
    auto it = source_map.begin();
    Key min_key = it->getKey();
    Key max_key = it->getKey();
    ++it;

    /// Keys are stored as unsigned (UInt32/UInt64) in the hash map, but the original column
    /// may be signed (Int32/Int64). We must compare using signed arithmetic to find the true
    /// min/max
    for (; it != source_map.end(); ++it)
    {
        Key k = it->getKey();
        if constexpr (is_signed)
        {
            SignedKey signed_key = static_cast<SignedKey>(k);
            if (signed_key < static_cast<SignedKey>(min_key))
                min_key = k;
            if (signed_key > static_cast<SignedKey>(max_key))
                max_key = k;
        }
        else
        {
            if (k < min_key)
                min_key = k;
            if (k > max_key)
                max_key = k;
        }

        if (static_cast<size_t>(max_key - min_key) >= MAX_RANGE)
            return false;
    }

    size_t range = static_cast<size_t>(max_key - min_key) + 1;

    using Mapped = typename Maps::MappedType;
    auto convert_to_fixed_hash_map = [&]<size_t size_bits, Type range_type>() NO_SANITIZE_UNSIGNED_OVERFLOW
    {
        using RangeMap = HashJoin::JoinFixedHashMapWithSizeBits<Key, Mapped, size_bits>;
        if ((size_t{1} << size_bits) * sizeof(typename RangeMap::cell_type) > max_buffer_bytes)
            return false;
        auto range_map = std::make_shared<RangeMap>();
        for (auto source_map_it = source_map.begin(); source_map_it != source_map.end(); ++source_map_it)
        {
            typename RangeMap::LookupResult res;
            bool inserted = false;
            range_map->emplace(source_map_it->getKey() - min_key, res, inserted);
            if constexpr (Maps::has_mapped)
            {
                if (inserted)
                    res->getMapped() = source_map_it->getMapped();
            }
        }
        maps_.template mapOf<range_type>() = std::move(range_map);
        key_type = range_type;
        key_range = {min_key, range};
        maps_.template mapOf<source_type>().reset();
        amac_support = AmacSupport::Unsupported;
        return true;
    };

    if (range <= (1ULL << 8))
        return convert_to_fixed_hash_map.template operator()<8, is_32 ? Type::range8_key32 : Type::range8_key64>();
    if (range <= (1ULL << 16))
        return convert_to_fixed_hash_map.template operator()<16, is_32 ? Type::range16_key32 : Type::range16_key64>();
    if (range <= (1ULL << 17))
        return (1ULL << 17) <= key_count * MAX_RANGE_SPARSITY_FACTOR
            && convert_to_fixed_hash_map.template operator()<17, is_32 ? Type::range17_key32 : Type::range17_key64>();
    return (1ULL << 18) <= key_count * MAX_RANGE_SPARSITY_FACTOR
        && convert_to_fixed_hash_map.template operator()<18, is_32 ? Type::range18_key32 : Type::range18_key64>();
}

bool HashJoinTable::tryConvertToFixedHashMap(bool is_signed, size_t max_buffer_bytes)
{
    return std::visit(
        [&](auto & maps_)
        {
            using Maps = std::decay_t<decltype(maps_)>;
            if constexpr (std::is_same_v<Maps, HashJoin::MapsAsof>)
                return false;
            else if (key_type == Type::key32)
                return is_signed ? tryConvertToFixedHashMapImpl<true, UInt32>(maps_, max_buffer_bytes)
                                 : tryConvertToFixedHashMapImpl<false, UInt32>(maps_, max_buffer_bytes);
            else
            {
                /// `HashJoin::canConvertToFixedHashMap` lets only `key32` and `key64` through.
                chassert(key_type == Type::key64);
                return is_signed ? tryConvertToFixedHashMapImpl<true, UInt64>(maps_, max_buffer_bytes)
                                 : tryConvertToFixedHashMapImpl<false, UInt64>(maps_, max_buffer_bytes);
            }
        },
        maps);
}

namespace
{

/// Defensive check that T (= common_type) can hold every value of BuildKey.
/// `getLeastSupertype` guarantees this in normal flow; this catches contract violations
/// from future code changes and falls through to pass-all instead of misfiring bounds checks.
template <typename BuildKey, typename T>
constexpr bool canLosslesslyHold()
{
    if constexpr (std::is_unsigned_v<T> && std::is_signed_v<BuildKey>)
        return false;
    else if constexpr (std::is_signed_v<T> == std::is_signed_v<BuildKey>)
        return sizeof(T) >= sizeof(BuildKey);
    else /* T signed, BuildKey unsigned */
        return sizeof(T) > sizeof(BuildKey);
}

/// For each probe value of the column, returns 1 if it is a key of `ht`, else 0. A value outside the range of `BuildKey` is not a key.
/// Any other value is narrowed to `BuildKey`, reinterpreted as the unsigned key of the `FixedHashMap`, and looked up.
/// The loop is written twice, with and without the null mask, so that each copy stays branchless and vectorizable.
/// Probe types that cannot hold the range of `BuildKey` are filtered out at compile time. At runtime, a column of such a type
/// or a column that is not a `ColumnVector` is conservatively passed through (all 1).
template <typename BuildKey, typename HashMapT>
ColumnPtr probeFixedHashMap(
    const HashMapT & ht,
    std::make_unsigned_t<BuildKey> min_key,
    size_t range_size,
    const ColumnWithTypeAndName & values)
{
    using UnsignedBK = std::make_unsigned_t<BuildKey>;

    const IColumn * col = values.column.get();
    const ColumnUInt8 * nm_col = nullptr;
    if (const auto * nullable = checkAndGetColumn<ColumnNullable>(col))
    {
        col = &nullable->getNestedColumn();
        /// nullptr if the column has no null map, which means it has no NULLs.
        nm_col = nullable->tryGetNullMapColumn();
    }

    const size_t n = col->size();
    auto result_col = ColumnUInt8::create(n);
    UInt8 * result = result_col->getData().data();
    const UInt8 * null_map = nm_col ? nm_col->getData().data() : nullptr;

    const bool dispatched = castTypeToEither<
        ColumnVector<UInt8>, ColumnVector<UInt16>, ColumnVector<UInt32>, ColumnVector<UInt64>,
        ColumnVector<Int8>, ColumnVector<Int16>, ColumnVector<Int32>, ColumnVector<Int64>>(
        col,
        [&](const auto & typed_col) -> bool
        {
            using T = typename std::decay_t<decltype(typed_col)>::ValueType;
            if constexpr (canLosslesslyHold<BuildKey, T>())
            {
                constexpr T t_lo = static_cast<T>(std::numeric_limits<BuildKey>::min());
                constexpr T t_hi = static_cast<T>(std::numeric_limits<BuildKey>::max());
                const T * src = typed_col.getData().data();

                auto probe_one = [&](size_t i) NO_SANITIZE_UNSIGNED_OVERFLOW -> UInt8
                {
                    const T v = src[i];
                    if (v < t_lo || v > t_hi)
                        return 0;
                    const UnsignedBK idx = static_cast<UnsignedBK>(static_cast<BuildKey>(v)) - min_key;
                    return (idx < range_size && ht.has(idx)) ? 1 : 0;
                };

                if (null_map)
                {
                    for (size_t i = 0; i < n; ++i)
                        result[i] = probe_one(i) & static_cast<UInt8>(!null_map[i]);
                }
                else
                {
                    for (size_t i = 0; i < n; ++i)
                        result[i] = probe_one(i);
                }
                return true;
            }
            else
            {
                return false;
            }
        });

    if (!dispatched)
        std::fill_n(result, n, UInt8(1));

    return result_col;
}

}

SharedFixedHashTableRuntimeFilter::ProbeFn HashJoinTable::makeSharedRuntimeFilter(bool build_signed) const
{
    SharedFixedHashTableRuntimeFilter::ProbeFn probe_fn;
    std::visit(
        [&](const auto & map)
        {
            using MapType = std::decay_t<decltype(map)>;
            if constexpr (
                std::is_same_v<MapType, HashJoin::MapsOne> || std::is_same_v<MapType, HashJoin::MapsAll>
                || std::is_same_v<MapType, HashJoin::MapsSet>)
            {
                /// The probe reads the map, so it owns a reference to it.
                auto dispatch = [&]<typename Signed, typename Unsigned>(const auto & range_ptr, UInt64 min_key, size_t range_size)
                {
                    if (!range_ptr)
                        return;
                    auto make_probe_fn = [&]<typename BuildKey>()
                    {
                        probe_fn = [range_map = range_ptr, min = static_cast<Unsigned>(min_key), range_size](
                                       const ColumnWithTypeAndName & values) -> ColumnPtr
                        { return probeFixedHashMap<BuildKey>(*range_map, min, range_size, values); };
                    };
                    if (build_signed)
                        make_probe_fn.template operator()<Signed>();
                    else
                        make_probe_fn.template operator()<Unsigned>();
                };

                /// For range_*_key_* the min/range come from `tryConvertToFixedHashMap`'s
                /// computed key_range; for key8/key16 the whole key space is the table so
                /// min=0 and range = 2^(Key bits).
                switch (key_type)
                {
                    case Type::key8:
                        dispatch.template operator()<Int8, UInt8>(map.key8, 0, 1ULL << 8);
                        break;
                    case Type::key16:
                        dispatch.template operator()<Int16, UInt16>(map.key16, 0, 1ULL << 16);
                        break;
                    case Type::range8_key32:
                        dispatch.template operator()<Int32, UInt32>(map.range8_key32, key_range.min_key, key_range.size);
                        break;
                    case Type::range16_key32:
                        dispatch.template operator()<Int32, UInt32>(map.range16_key32, key_range.min_key, key_range.size);
                        break;
                    case Type::range17_key32:
                        dispatch.template operator()<Int32, UInt32>(map.range17_key32, key_range.min_key, key_range.size);
                        break;
                    case Type::range18_key32:
                        dispatch.template operator()<Int32, UInt32>(map.range18_key32, key_range.min_key, key_range.size);
                        break;
                    case Type::range8_key64:
                        dispatch.template operator()<Int64, UInt64>(map.range8_key64, key_range.min_key, key_range.size);
                        break;
                    case Type::range16_key64:
                        dispatch.template operator()<Int64, UInt64>(map.range16_key64, key_range.min_key, key_range.size);
                        break;
                    case Type::range17_key64:
                        dispatch.template operator()<Int64, UInt64>(map.range17_key64, key_range.min_key, key_range.size);
                        break;
                    case Type::range18_key64:
                        dispatch.template operator()<Int64, UInt64>(map.range18_key64, key_range.min_key, key_range.size);
                        break;
                    default: break;
                }
            }
        },
        maps);
    return probe_fn;
}

namespace
{

/// Calls `f(map)` on the `ASOF` map of type `type` if its buckets have buffers of their own. That leaves out a
/// `PartitionedFixedHashTable`, which has one buffer for all its buckets, and a map with one bucket, which has nothing to split.
template <typename F>
void visitAsofMapWithBucketBuffers(const HashJoin::MapsVariant & maps, HashJoin::Type type, F && f)
{
    if (const auto * asof_maps = std::get_if<HashJoin::MapsAsof>(&maps))
        asof_maps->visit(type, [&]<typename Table>(const std::shared_ptr<Table> & map)
        {
            if constexpr (!is_partitioned_fixed_table<Table> && Table::NUM_BUCKETS > 1)
                if (map)
                    f(*map);
        });
}

}

HashJoinTable::ParallelClearWork HashJoinTable::parallelClearWork() const
{
    ParallelClearWork work;
    visitAsofMapWithBucketBuffers(maps, key_type, [&]<typename Table>(const Table & map)
    {
        work.buckets += Table::NUM_BUCKETS;
        work.keys += map.size();
    });
    return work;
}

void HashJoinTable::clearInParallel(size_t num_jobs, absl::FunctionRef<void(std::function<void()>)> schedule)
{
    visitAsofMapWithBucketBuffers(maps, key_type, [&]<typename Table>(Table & table)
    {
        for (size_t first_bucket = 0; first_bucket < num_jobs; ++first_bucket)
            schedule([&table, first_bucket, num_jobs]
            {
                for (size_t bucket = first_bucket; bucket < Table::NUM_BUCKETS; bucket += num_jobs)
                    table.impls[bucket].clearAndShrink();
            });
    });
}

void HashJoinTable::releaseMaps()
{
    std::visit([](auto & maps_) { maps_ = std::decay_t<decltype(maps_)>(); }, maps);
}

VectorWithMemoryTracking<std::pair<size_t, size_t>> HashJoinTable::getCellRanges(size_t keys_per_range) const
{
    chassert(keys_per_range);
    VectorWithMemoryTracking<std::pair<size_t, size_t>> ranges;
    size_t begin = 0;
    size_t bucket_begin = 0;
    size_t keys_until_split = keys_per_range;
    auto split_bucket = [&](size_t offsets, size_t bucket_keys)
    {
        for (; keys_until_split < bucket_keys; keys_until_split += keys_per_range)
        {
            const size_t end = bucket_begin + static_cast<size_t>(UInt128(offsets) * keys_until_split / bucket_keys);
            ranges.emplace_back(begin, end);
            begin = end;
        }
        keys_until_split -= bucket_keys;
        bucket_begin += offsets;
    };

    std::visit(
        [&](const auto & maps_)
        {
            maps_.visit(
                key_type,
                [&]<typename Table>(const std::shared_ptr<Table> & map)
                {
                    if constexpr (is_partitioned_fixed_table<Table>)
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "A direct-addressed map of type {} has no bucket tables", key_type);
                    else if (map)
                        for (const auto & impl : map->impls)
                            split_bucket(impl.getBufferSizeInCells() + 1, impl.size());
                });
        },
        maps);

    ranges.emplace_back(begin, bucket_begin);
    return ranges;
}

HashJoinTable::KeyHashesWritten
HashJoinTable::writeRuntimeBloomFilterHashes(size_t begin, size_t end, size_t key_position, std::span<UInt64> hashes) const
{
    return std::visit(
        [&](const auto & typed_maps)
        {
            return dispatchType([&]<Type TYPE>()
                                { return writeRuntimeBloomFilterHashesTyped<TYPE>(typed_maps, begin, end, key_position, hashes); });
        },
        maps);
}

template <HashJoinTable::Type TYPE, typename Maps>
HashJoinTable::KeyHashesWritten HashJoinTable::writeRuntimeBloomFilterHashesTyped(
    const Maps & typed_maps, size_t begin, size_t end, size_t key_position, std::span<UInt64> hashes) const
{
    using Map = JoinMapOf<TYPE, Maps>;
    if constexpr (!canWriteRuntimeBloomFilterHashes(TYPE))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot write runtime Bloom filter hashes of a join map of type {}", TYPE);
    else
    {
        using KeyGetter = typename KeyGetterForType<TYPE, Map>::Type;
        const auto & map_ptr = typed_maps.template mapOf<TYPE>();
        if (!map_ptr)
            return {.count = 0, .resume_offset = end};
        const Map & map = *map_ptr;

        auto walk = [&](auto && hash_of_key) ALWAYS_INLINE
        {
            size_t count = 0;
            auto write_cell = [&](const auto & cell) ALWAYS_INLINE
            {
                hashes[count] = hash_of_key(cell.getKey());
                ++count;
            };

            size_t bucket_begin = 0;
            for (const auto & impl : map.impls)
            {
                const size_t bucket_end = bucket_begin + impl.getBufferSizeInCells() + 1;
                const size_t local_end = std::min(end, bucket_end) - bucket_begin;
                size_t offset = std::max(begin, bucket_begin) - bucket_begin;
                /// An offset holds at most one cell, so a window of at most `hashes.size() - count` offsets cannot overflow `hashes`.
                while (offset < local_end && count < hashes.size())
                {
                    const size_t window_end = std::min(local_end, offset + (hashes.size() - count));
                    impl.forEachCellInOffsetRange(offset, window_end, write_cell);
                    offset = window_end;
                }
                /// Skip unoccupied offsets so that `resume_offset` is `end` when every key fit.
                for (; offset < local_end; ++offset)
                {
                    bool occupied = false;
                    impl.forEachCellInOffsetRange(offset, offset + 1, [&](const auto &) { occupied = true; });
                    if (occupied)
                        return KeyHashesWritten{.count = count, .resume_offset = bucket_begin + offset};
                }
                if (end <= bucket_end)
                    break;
                bucket_begin = bucket_end;
            }
            return KeyHashesWritten{.count = count, .resume_offset = end};
        };

        if constexpr (detail::PacksKeysIntoBlob<KeyGetter>)
        {
            const auto order = KeyGetter::packedKeysOrder(key_sizes);
            const size_t column_width = key_sizes[key_position];
            size_t column_offset = 0;
            size_t packed_size = 0;
            for (size_t i = 0; i < key_sizes.size(); ++i)
            {
                const size_t slot = order ? (*order)[i] : i;
                if (slot == key_position)
                    column_offset = packed_size;
                packed_size += key_sizes[slot];
            }
            if (packed_size > sizeof(typename Map::key_type))
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "The join keys occupy {} bytes but the map key holds {}",
                    packed_size,
                    sizeof(typename Map::key_type));

            return walk([&](const auto & key) ALWAYS_INLINE
            {
                const char * value = reinterpret_cast<const char *>(&key) + column_offset;
                /// Common packed fields can skip the width switch in `RuntimeBloomFilterHash::ofBytes`.
                if (column_width == sizeof(UInt64))
                    return RuntimeBloomFilterHash::ofInteger<UInt64>(value);
                if (column_width == sizeof(UInt32))
                    return RuntimeBloomFilterHash::ofInteger<UInt32>(value);
                return RuntimeBloomFilterHash::ofBytes(value, column_width);
            });
        }
        else
        {
            if constexpr (TYPE == Type::key64 || TYPE == Type::two_level_key64)
                if (packed_integer_keys)
                    return walk([&](UInt64 key) ALWAYS_INLINE
                    {
                        const UInt64 value = packed_integer_keys->unpack(key, key_position);
                        return RuntimeBloomFilterHash::ofInteger<UInt64>(reinterpret_cast<const char *>(&value));
                    });

            chassert(key_sizes.size() == 1 && key_position == 0);

            return walk([](const auto & key) ALWAYS_INLINE
            {
                using Key = std::remove_cvref_t<decltype(key)>;
                if constexpr (isPackedStringType(TYPE))
                    return RuntimeBloomFilterHash::ofPackedString(key);
                else
                {
                    static_assert(std::is_same_v<Key, std::string_view> || (std::is_integral_v<Key> && sizeof(Key) <= sizeof(UInt64)));
                    const std::string_view bytes = detail::keyBytes(key);
                    return RuntimeBloomFilterHash::ofBytes(bytes.data(), bytes.size());
                }
            });
        }
    }
}

}
