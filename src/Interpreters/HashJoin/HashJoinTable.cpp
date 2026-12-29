#include <Interpreters/HashJoin/HashJoinTable.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/ColumnsNumber.h>
#include <Interpreters/HashJoin/JoinKeySketch.h>
#include <Common/Exception.h>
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
#include <absl/container/inlined_vector.h>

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
        return joinKeySketchHash(key);
    else if constexpr (std::is_same_v<Key, std::string_view>)
        return XXH_INLINE_XXH3_64bits(key.data(), key.size());
    else
    {
        static_assert(std::is_same_v<Key, UInt128> || std::is_same_v<Key, UInt256>);
        return XXH_INLINE_XXH3_64bits(&key, sizeof(key));
    }
}

/// The bytes that a key getter reads for the key of a row: the values of each key column of fixed-size values and the chars of
/// each `String` key column, also inside a `Tuple` or a `Nullable`, as a null-safe key has them.
class RawKeyColumns
{
public:
    explicit RawKeyColumns(std::span<const IColumn * const> key_columns)
    {
        for (const IColumn * column : key_columns)
            add(*column, nullptr, /*in_nullable=*/false);
        line_rows = std::bit_floor(std::max<size_t>(1, line_bytes / row_bytes));
    }

    /// Whether every key column has bytes here, so that `hash` is a hash of the whole key.
    [[nodiscard]] bool coversAllColumns() const { return covers_all_columns; }

    /// The rows of the widest of these columns that fit in a cache line.
    [[nodiscard]] size_t lineRows() const { return line_rows; }

    ALWAYS_INLINE void prefetch(size_t row) const
    {
        for (const auto & column : columns)
            __builtin_prefetch(column.offsets ? column.data + column.offsets[ssize_t(row) - 1] : column.data + row * column.width);
    }

    /// The hash of the key of `row` for `JoinKeySketch`, if `coversAllColumns`: XXH3 of the bytes of each column in turn, seeded
    /// with the hash of the columns before it. A `NULL` takes the hash of no bytes under the inverted seed.
    [[nodiscard]] ALWAYS_INLINE UInt64 hash(size_t row) const
    {
        UInt64 res = 0;
        for (const auto & column : columns)
        {
            if (column.null_map && column.null_map[row])
                res = XXH_INLINE_XXH3_64bits_withSeed(nullptr, 0, ~res);
            else if (column.offsets)
                res = XXH_INLINE_XXH3_64bits_withSeed(
                    column.data + column.offsets[ssize_t(row) - 1], column.offsets[row] - column.offsets[ssize_t(row) - 1], res);
            else
                res = XXH_INLINE_XXH3_64bits_withSeed(column.data + row * column.width, column.width, res);
        }
        return res;
    }

private:
    static constexpr size_t line_bytes = 64;

    struct Column
    {
        const char * data;
        size_t width;
        const IColumn::Offset * offsets;
        const UInt8 * null_map;
    };

    /// Whether a column is covered must not depend on whether its `Nullable` has a null map: all blocks of a join hash a key the
    /// same way.
    void add(const IColumn & column, const UInt8 * null_map, bool in_nullable)
    {
        if (const auto * tuple = typeid_cast<const ColumnTuple *>(&column); tuple && !in_nullable)
        {
            for (const auto & element : tuple->getColumns())
                add(*element, nullptr, /*in_nullable=*/false);
        }
        else if (const auto * nullable = typeid_cast<const ColumnNullable *>(&column); nullable && !in_nullable)
        {
            const auto * nullable_map = nullable->tryGetNullMapColumn();
            add(nullable->getNestedColumn(), nullable_map ? nullable_map->getData().data() : nullptr, /*in_nullable=*/true);
        }
        else if (const auto * string_column = typeid_cast<const ColumnString *>(&column))
        {
            columns.push_back(
                {reinterpret_cast<const char *>(string_column->getChars().data()), 0, string_column->getOffsets().data(), null_map});
            row_bytes = std::max(row_bytes, string_column->getChars().size() / std::max<size_t>(1, string_column->size()));
        }
        else if (column.isFixedAndContiguous() && !isColumnConst(column))
        {
            const size_t width = column.sizeOfValueIfFixed();
            const char * values = column.getRawData().data();
            columns.push_back({values, width, nullptr, null_map});
            row_bytes = std::max(row_bytes, width);
        }
        else
            covers_all_columns = false;
    }

    absl::InlinedVector<Column, 4> columns;
    bool covers_all_columns = true;
    size_t row_bytes = 1;
    size_t line_rows = 0;
};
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
    HashTableGrowthBudget * growth_budget_)
    : key_type(layout.two_level ? toTwoLevelType(key_class) : key_class)
    , key_sizes(std::move(key_sizes_))
    , growth_budget(growth_budget_)
    , slots(layout.num_slots)
    /// The two-level maps have the Robin Hood grower, except the direct-addressed ones, whose buckets a round never sizes.
    , robin_hood_buckets(layout.two_level ? robin_hood_mode : RobinHoodMode::Never)
{
    joinDispatchInit(kind, strictness, maps, maps_kind);
    std::visit([&](auto & maps_) { maps_.create(key_type, robin_hood_mode, growth_budget); }, maps);

    arenas.reserve(layout.num_build_streams);
    for (size_t stream = 0; stream < layout.num_build_streams; ++stream)
        arenas.push_back(std::make_unique<Arena>());
}

void HashJoinTable::usePackedIntegerKeys(PackedIntegerJoinKeys packing)
{
    if (keys())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot pack the integer keys of a join table that holds {} keys", keys());

    const Type packed_type = roundBuckets() > 1 ? Type::two_level_key64 : Type::key64;
    std::visit(
        [&](auto & maps_)
        {
            maps_.create(packed_type, robin_hood_buckets, growth_budget);
            maps_.visit(key_type, [](auto & map) { map.reset(); });
        },
        maps);
    key_type = packed_type;
    key_sizes = {sizeof(UInt64)};
    packed_integer_keys = std::move(packing);
}

void HashJoinTable::setArenaChunkBytes(size_t bytes)
{
    arena_chunk_bytes = std::clamp(std::bit_floor(bytes), min_arena_chunk_bytes, max_arena_chunk_bytes);
    for (auto & arena : arenas)
    {
        if (arena && arena->allocatedBytes())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot change the chunk size of a join arena that holds memory");
        arena = std::make_unique<Arena>(initial_arena_chunk_bytes, /*growth_factor_=*/2, arena_chunk_bytes);
    }
}

size_t HashJoinTable::arenaGrowthBound(const Arena & arena, size_t bytes) const
{
    const size_t remaining = arena.remainingSpaceInCurrentMemoryChunk();
    if (bytes <= remaining)
        return 0;
    /// The chunks before the last hold the rest of the bytes. Each is used up to a tail smaller than one allocation, plus its
    /// padding, so they take at most 1/16 more than the bytes. The last is at most the chunk size, and while the chunks double it
    /// is at most twice all the chunks before it. Chunks are whole pages.
    const size_t more = bytes - remaining;
    const size_t before_last = more + more / 16;
    const size_t last = std::min(arena_chunk_bytes, std::max(initial_arena_chunk_bytes, 2 * (arena.allocatedBytes() + before_last)));
    return before_last + last + static_cast<size_t>(getPageSize());
}

size_t HashJoinTable::arenaBytes() const
{
    size_t res = 0;
    for (const auto & arena : arenas)
        if (arena)
            res += arena->allocatedBytes();
    return res;
}

std::vector<std::unique_ptr<Arena>> HashJoinTable::releaseArenas()
{
    /// An arena allocates its first chunk on its first use, so the arena of a stream that inserted nothing holds nothing.
    std::vector<std::unique_ptr<Arena>> res;
    for (auto & arena : arenas)
        if (arena && arena->allocatedBytes() != 0)
            res.push_back(std::move(arena));
    return res;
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
    return std::visit([&](const auto & maps_) { return maps_.getTotalByteCountImpl(key_type); }, maps);
}

size_t HashJoinTable::bufferSizeInCells() const
{
    return std::visit([&](const auto & maps_) { return maps_.getBufferSizeInCells(key_type); }, maps);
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
    return std::visit(
        [&](const auto & maps_)
        {
            return maps_.visit(
                key_type,
                []<typename Table>(const std::shared_ptr<Table> &) -> size_t
                {
                    if constexpr (is_partitioned_fixed_table<Table>)
                        return 0;
                    else
                        return Table::NUM_BUCKETS;
                });
        },
        maps);
}

size_t HashJoinTable::scatterBytes(size_t rows, size_t block_rows) const
{
    if (slots.size() <= 1 || !rows)
        return 0;
    return std::visit(
        [&](const auto & maps_)
        {
            using Maps = std::remove_cvref_t<decltype(maps_)>;
            return dispatchType(
                [&]<Type TYPE>() -> size_t
                {
                    using Map = JoinMapOf<TYPE, Maps>;
                    /// The slot of each row and the selectors of the slots, see `scatterBySlot`.
                    size_t bytes = rows * (sizeof(UInt32) + sizeof(UInt64));
                    /// Count the key and both skip masks that `buildAllKeys` holds for an indexed selector.
                    if constexpr (PreparedKeyGetter<typename KeyGetterForType<TYPE, Map>::Type>)
                        bytes += block_rows * (sizeof(UInt128) + 2 * sizeof(UInt8));
                    if (packed_integer_keys)
                        bytes += block_rows * sizeof(UInt64);
                    return bytes;
                });
        },
        maps);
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

size_t HashJoinTable::bucketCellsBeforeGrowingTo(size_t cells) const
{
    const size_t buckets = roundBuckets();
    /// The buckets of a two-level map have their own sizes, so any of them can grow from half of `cells`.
    if (buckets != 1)
        return buckets ? cells / 2 : 0;
    HashJoin::JoinHashTableGrowerSingleLevel grower;
    grower.setBufSize(std::max<size_t>(bufferSizeInCells(), 2));
    size_t before = 0;
    while (grower.bufSize() < cells)
    {
        before = grower.bufSize();
        grower.increaseSize();
    }
    return before;
}

template <HashJoin::Type TYPE, typename Maps>
void HashJoinTable::sketchKeysTyped(const InsertRows & rows, JoinKeySketch & sketch) const
{
    using Map = JoinMapOf<TYPE, Maps>;
    using KeyGetter = typename KeyGetterForType<TYPE, Map>::Type;
    constexpr bool is_asof_join = std::is_same_v<Maps, HashJoin::MapsAsof>;

    const auto & selector = rows.selector;
    const size_t num_rows = selector.size();
    if (!num_rows)
        return;

    KeyGetter key_getter = createJoinKeyGetter<KeyGetter, is_asof_join>(rows.key_columns, key_sizes);
    IColumn::Filter skip_buffer;
    const UInt8 * skip = buildRowSkipData(rows.null_map, rows.join_mask, skip_buffer);
    /// A `Nullable` key or an `ON` filter gives skip bytes even when they skip no row.
    if (skip && selector.isContinuousRange())
    {
        const auto [first, last] = selector.getRange();
        if (memoryIsZero(skip, first, last))
            skip = nullptr;
    }

    /// With `ASOF`, the last key column is not part of the key.
    const RawKeyColumns raw_key_columns(std::span(rows.key_columns.data(), rows.key_columns.size() - is_asof_join));
    /// The sketch needs only some hash of each key, and hashing the bytes of the key columns costs less than building the keys
    /// of the `hashed` and packed `String` maps. So it does that when every key column has such bytes.
    const bool hash_columns = PreparedKeyGetter<KeyGetter> && raw_key_columns.coversAllColumns();
    if constexpr (PreparedKeyGetter<KeyGetter>)
    {
        /// Within its range, `selector` leaves out only the rows with a `NULL` in the `ASOF` column, whose keys are built but not
        /// read.
        if (!hash_columns)
            key_getter.prepareRange({selector[0], selector[num_rows - 1] + 1}, key_getter.skipOrAllSelected(skip));
    }

    /// This pass is the first to read the key columns of a block, so on x86 it prefetches them `ahead_rows` rows ahead, once
    /// per cache line. A key getter that packed the keys before this pass reads its own array, not the columns. The hardware
    /// prefetcher of ARM keeps up with the columns.
    static constexpr size_t ahead_rows = 256;
    const bool prefetch = [&]
    {
#if defined(__x86_64__)
        if constexpr (PreparedKeyGetter<KeyGetter>)
            return hash_columns;
        else if constexpr (requires { key_getter.prepared_keys; })
            return key_getter.prepared_keys.empty();
        else
            return true;
#else
        return false;
#endif
    }();
    Arena scratch_pool;
    const auto sketch_row = [&](size_t row) ALWAYS_INLINE
    {
        if constexpr (PreparedKeyGetter<KeyGetter>)
        {
            if (hash_columns)
            {
                sketch.insert(raw_key_columns.hash(row));
                return;
            }
        }
        auto key_holder = key_getter.getKeyHolder(row, scratch_pool);
        sketch.insert(sketchHash(keyHolderGetKey(key_holder)));
    };

    /// Without the prefetch, the outer loops run once.
    const size_t step = prefetch ? raw_key_columns.lineRows() : num_rows;
    if (selector.isContinuousRange() && !skip)
    {
        const auto [first, last] = selector.getRange();
        for (size_t line = first; line < last; line += step)
        {
            if (prefetch && line + ahead_rows < last)
                raw_key_columns.prefetch(line + ahead_rows);
            const size_t line_end = std::min(last, line + step);
            for (size_t row = line; row < line_end; ++row)
                sketch_row(row);
        }
    }
    else
    {
        for (size_t line = 0; line < num_rows; line += step)
        {
            if (prefetch && line + ahead_rows < num_rows)
                raw_key_columns.prefetch(selector[line + ahead_rows]);
            const size_t line_end = std::min(num_rows, line + step);
            for (size_t i = line; i < line_end; ++i)
            {
                const size_t row = selector[i];
                if (skip && skip[row])
                    continue;
                sketch_row(row);
            }
        }
    }
    sketch.markChanged();
}

void HashJoinTable::sketchKeys(const InsertRows & rows, JoinKeySketch & sketch) const
{
    std::visit(
        [&](const auto & maps_)
        {
            using Maps = std::decay_t<decltype(maps_)>;
            dispatchType([&]<Type TYPE>() { sketchKeysTyped<TYPE, Maps>(rows, sketch); });
        },
        maps);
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
bool HashJoinTable::tryConvertToFixedHashMapImpl(Maps & maps_)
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

bool HashJoinTable::tryConvertToFixedHashMap(bool is_signed)
{
    return std::visit(
        [&](auto & maps_)
        {
            using Maps = std::decay_t<decltype(maps_)>;
            if constexpr (std::is_same_v<Maps, HashJoin::MapsAsof>)
                return false;
            else if (key_type == Type::key32)
                return is_signed ? tryConvertToFixedHashMapImpl<true, UInt32>(maps_) : tryConvertToFixedHashMapImpl<false, UInt32>(maps_);
            else
            {
                /// `HashJoin::canConvertToFixedHashMap` lets only `key32` and `key64` through.
                chassert(key_type == Type::key64);
                return is_signed ? tryConvertToFixedHashMapImpl<true, UInt64>(maps_) : tryConvertToFixedHashMapImpl<false, UInt64>(maps_);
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
