#include <IO/LZMA/MatchFinder.h>

#include <algorithm>
#include <array>
#include <cstring>


namespace DB::LZMA
{

namespace
{

constexpr UInt32 EMPTY_HASH_VALUE = 0;

constexpr UInt32 HASH_2_SIZE = 1U << 10;
constexpr UInt32 HASH_3_SIZE = 1U << 16;
constexpr UInt32 HASH_2_MASK = HASH_2_SIZE - 1;
constexpr UInt32 HASH_3_MASK = HASH_3_SIZE - 1;
constexpr UInt32 FIX_3_HASH_SIZE = HASH_2_SIZE;
constexpr UInt32 FIX_4_HASH_SIZE = HASH_2_SIZE + HASH_3_SIZE;

/// The bytes are mixed with the table of CRC32: it has to be the same hash function as in liblzma
/// to find exactly the same matches.
constexpr std::array<UInt32, 256> makeHashTable()
{
    std::array<UInt32, 256> table{};
    for (UInt32 i = 0; i < 256; ++i)
    {
        UInt32 value = i;
        for (size_t bit = 0; bit < 8; ++bit)
            value = (value & 1) ? (value >> 1) ^ 0xEDB88320U : value >> 1;
        table[i] = value;
    }
    return table;
}

constexpr std::array<UInt32, 256> hash_table = makeHashTable();

ALWAYS_INLINE inline UInt32 hash2(const UInt8 * cur)
{
    return static_cast<UInt32>(cur[0]) | (static_cast<UInt32>(cur[1]) << 8);
}

struct Hash3
{
    UInt32 hash_2_value;
    UInt32 hash_value;

    ALWAYS_INLINE Hash3(const UInt8 * cur, UInt32 hash_mask)
    {
        const UInt32 temp = hash_table[cur[0]] ^ cur[1];
        hash_2_value = temp & HASH_2_MASK;
        hash_value = (temp ^ (static_cast<UInt32>(cur[2]) << 8)) & hash_mask;
    }
};

struct Hash4
{
    UInt32 hash_2_value;
    UInt32 hash_3_value;
    UInt32 hash_value;

    ALWAYS_INLINE Hash4(const UInt8 * cur, UInt32 hash_mask)
    {
        const UInt32 temp = hash_table[cur[0]] ^ cur[1];
        hash_2_value = temp & HASH_2_MASK;
        hash_3_value = (temp ^ (static_cast<UInt32>(cur[2]) << 8)) & HASH_3_MASK;
        hash_value = (temp ^ (static_cast<UInt32>(cur[2]) << 8) ^ (hash_table[cur[3]] << 5)) & hash_mask;
    }
};

/** Walks the chain of the previous positions with the same hash.
  * Every found match is longer than the previous one.
  */
ALWAYS_INLINE inline Match * findInHashChain(
    const UInt32 len_limit, const UInt32 pos, const UInt8 * const cur, UInt32 cur_match, UInt32 & depth_left,
    UInt32 * const son, const UInt32 cyclic_pos, const UInt32 cyclic_size, Match * matches, UInt32 len_best)
{
    son[cyclic_pos] = cur_match;

    /// The number of the remaining steps is returned to the caller.
    UInt32 depth = depth_left;
    while (true)
    {
        const UInt32 delta = pos - cur_match;
        if (depth == 0 || delta >= cyclic_size)
        {
            depth_left = depth;
            return matches;
        }
        --depth;

        const UInt8 * const pb = cur - delta;
        cur_match = son[cyclic_pos - delta + (delta > cyclic_pos ? cyclic_size : 0)];

        if (pb[len_best] == cur[len_best] && pb[0] == cur[0])
        {
            const UInt32 len = commonPrefixLength(pb, cur, 1, len_limit);
            if (len_best < len)
            {
                len_best = len;
                matches->len = len;
                matches->dist = delta - 1;
                ++matches;

                if (len == len_limit)
                {
                    depth_left = depth;
                    return matches;
                }
            }
        }
    }
}

/** Descends the binary tree of the previous positions with the same hash, ordered by the data that follows them,
  * and at the same time rebuilds it so the current position becomes the root.
  */
ALWAYS_INLINE inline Match * findInBinaryTree(
    const UInt32 len_limit, const UInt32 pos, const UInt8 * const cur, UInt32 cur_match, UInt32 depth,
    UInt32 * const son, const UInt32 cyclic_pos, const UInt32 cyclic_size, Match * matches, UInt32 len_best)
{
    UInt32 * ptr0 = son + (cyclic_pos << 1) + 1;
    UInt32 * ptr1 = son + (cyclic_pos << 1);

    UInt32 len0 = 0;
    UInt32 len1 = 0;

    while (true)
    {
        const UInt32 delta = pos - cur_match;
        if (depth == 0 || delta >= cyclic_size)
        {
            *ptr0 = EMPTY_HASH_VALUE;
            *ptr1 = EMPTY_HASH_VALUE;
            return matches;
        }
        --depth;

        UInt32 * const pair = son + ((cyclic_pos - delta + (delta > cyclic_pos ? cyclic_size : 0)) << 1);

        const UInt8 * const pb = cur - delta;
        UInt32 len = std::min(len0, len1);

        if (pb[len] == cur[len])
        {
            len = commonPrefixLength(pb, cur, len + 1, len_limit);

            if (len_best < len)
            {
                len_best = len;
                matches->len = len;
                matches->dist = delta - 1;
                ++matches;

                if (len == len_limit)
                {
                    *ptr1 = pair[0];
                    *ptr0 = pair[1];
                    return matches;
                }
            }
        }

        if (pb[len] < cur[len])
        {
            *ptr1 = cur_match;
            ptr1 = pair + 1;
            cur_match = *ptr1;
            len1 = len;
        }
        else
        {
            *ptr0 = cur_match;
            ptr0 = pair;
            cur_match = *ptr0;
            len0 = len;
        }
    }
}

/// The same as the search, but without collecting the matches.
ALWAYS_INLINE inline void skipInBinaryTree(
    const UInt32 len_limit, const UInt32 pos, const UInt8 * const cur, UInt32 cur_match, UInt32 depth,
    UInt32 * const son, const UInt32 cyclic_pos, const UInt32 cyclic_size)
{
    UInt32 * ptr0 = son + (cyclic_pos << 1) + 1;
    UInt32 * ptr1 = son + (cyclic_pos << 1);

    UInt32 len0 = 0;
    UInt32 len1 = 0;

    while (true)
    {
        const UInt32 delta = pos - cur_match;
        if (depth == 0 || delta >= cyclic_size)
        {
            *ptr0 = EMPTY_HASH_VALUE;
            *ptr1 = EMPTY_HASH_VALUE;
            return;
        }
        --depth;

        UInt32 * pair = son + ((cyclic_pos - delta + (delta > cyclic_pos ? cyclic_size : 0)) << 1);
        const UInt8 * pb = cur - delta;
        UInt32 len = std::min(len0, len1);

        if (pb[len] == cur[len])
        {
            len = commonPrefixLength(pb, cur, len + 1, len_limit);

            if (len == len_limit)
            {
                *ptr1 = pair[0];
                *ptr0 = pair[1];
                return;
            }
        }

        if (pb[len] < cur[len])
        {
            *ptr1 = cur_match;
            ptr1 = pair + 1;
            cur_match = *ptr1;
            len1 = len;
        }
        else
        {
            *ptr0 = cur_match;
            ptr0 = pair;
            cur_match = *ptr0;
            len0 = len;
        }
    }
}

/** The search in a hash chain or in a binary tree is a chain of dependent memory accesses, and with a large dictionary
  * almost every one of them is a cache miss. But the first accesses of the searches for the next positions
  * do not depend on the search for the current position, so they are started in advance:
  * the bucket of the hash table for the position after the next one, and, as the bucket for the next position
  * was requested one position earlier, the head of its chain (or the root of its tree) and the data at that position.
  * These are only hints: the results of the searches do not change.
  * An element of a hash chain is one number, and a node of a binary tree is two: `son_shift` is 0 or 1.
  */
template <typename Hash, UInt32 fixed_hash_size, UInt32 son_shift>
ALWAYS_INLINE inline void prefetchForNextPositions(
    const UInt8 * cur, UInt32 pos, const UInt32 * hash, UInt32 hash_mask, const UInt32 * son, UInt32 cyclic_pos, UInt32 cyclic_size)
{
    /// If the data ends earlier, there are zero bytes after it, see `MATCH_FINDER_PADDING`.
    const Hash after_next(cur + 2, hash_mask);
    __builtin_prefetch(hash + fixed_hash_size + after_next.hash_value);

    const Hash next(cur + 1, hash_mask);
    const UInt32 delta = pos + 1 - hash[fixed_hash_size + next.hash_value];
    if (delta < cyclic_size)
    {
        const UInt32 next_cyclic_pos = cyclic_pos + 1 == cyclic_size ? 0 : cyclic_pos + 1;
        __builtin_prefetch(son + ((next_cyclic_pos - delta + (delta > next_cyclic_pos ? cyclic_size : 0)) << son_shift));
        __builtin_prefetch(cur + 1 - delta);
    }
}

bool isBinaryTree(MatchFinderType type)
{
    return (static_cast<UInt32>(type) & 0x10) != 0;
}

UInt32 hashBytes(MatchFinderType type)
{
    return static_cast<UInt32>(type) & 0x0F;
}

bool isSupported(MatchFinderType type)
{
    switch (type)
    {
        case MatchFinderType::HC3:
        case MatchFinderType::HC4:
        case MatchFinderType::BT2:
        case MatchFinderType::BT3:
        case MatchFinderType::BT4:
            return true;
    }
    return false;
}

struct Sizes
{
    UInt32 keep_size_before = 0;
    UInt32 keep_size_after = 0;
    UInt32 size = 0;
    UInt32 cyclic_size = 0;
    UInt32 hash_mask = 0;
    UInt32 hash_count = 0;
    UInt32 sons_count = 0;
    UInt32 depth = 0;
};

bool calculateSizes(const MatchFinder::Options & options, Sizes & sizes)
{
    /// The dictionary can be up to 1.5 GiB.
    if (options.dict_size < DICT_SIZE_MIN || options.dict_size > (1ULL << 30) + (1ULL << 29) || options.nice_len > options.match_len_max
        || !isSupported(options.type))
        return false;

    sizes.keep_size_before = static_cast<UInt32>(options.before_size + options.dict_size);
    sizes.keep_size_after = static_cast<UInt32>(options.after_size + options.match_len_max);

    /// Extra space in the window, so the data does not have to be moved too often.
    UInt32 reserve = static_cast<UInt32>(options.dict_size / 2);
    if (reserve > (1U << 30))
        reserve /= 2;
    reserve += static_cast<UInt32>((options.before_size + options.match_len_max + options.after_size) / 2 + (1U << 19));

    sizes.size = sizes.keep_size_before + reserve + sizes.keep_size_after;
    sizes.cyclic_size = static_cast<UInt32>(options.dict_size) + 1;

    const UInt32 hash_bytes = hashBytes(options.type);
    const bool is_bt = isBinaryTree(options.type);

    UInt32 hs = 0;
    if (hash_bytes == 2)
    {
        hs = 0xFFFF;
    }
    else
    {
        /// Round the dictionary size up to 2^n - 1 and use half of it, but at least 64 Ki elements.
        hs = static_cast<UInt32>(options.dict_size) - 1;
        hs |= hs >> 1;
        hs |= hs >> 2;
        hs |= hs >> 4;
        hs |= hs >> 8;
        hs >>= 1;
        hs |= 0xFFFF;

        if (hs > (1U << 24))
        {
            if (hash_bytes == 3)
                hs = (1U << 24) - 1;
            else
                hs >>= 1;
        }
    }

    sizes.hash_mask = hs;

    ++hs;
    if (hash_bytes > 2)
        hs += HASH_2_SIZE;
    if (hash_bytes > 3)
        hs += HASH_3_SIZE;

    sizes.hash_count = hs;
    sizes.sons_count = sizes.cyclic_size;
    if (is_bt)
        sizes.sons_count *= 2;

    sizes.depth = options.depth;
    if (sizes.depth == 0)
    {
        if (is_bt)
            sizes.depth = 16 + static_cast<UInt32>(options.nice_len) / 2;
        else
            sizes.depth = 4 + static_cast<UInt32>(options.nice_len) / 4;
    }

    return true;
}

}


UInt64 MatchFinder::memoryUsage(const Options & options)
{
    Sizes sizes;
    if (!calculateSizes(options, sizes))
        return UNKNOWN_SIZE;
    return (static_cast<UInt64>(sizes.hash_count) + sizes.sons_count) * sizeof(UInt32) + sizes.size + MATCH_FINDER_PADDING;
}

bool MatchFinder::init(const Options & options, const CodecMemory & memory)
{
    Sizes sizes;
    if (!calculateSizes(options, sizes))
        return false;

    type = options.type;
    keep_size_before = sizes.keep_size_before;
    keep_size_after = sizes.keep_size_after;
    match_len_max = static_cast<UInt32>(options.match_len_max);
    nice_len = static_cast<UInt32>(options.nice_len);
    cyclic_size = sizes.cyclic_size;
    hash_mask = sizes.hash_mask;
    depth = sizes.depth;

    if (!buffer_holder || size != sizes.size)
    {
        buffer_holder.reset();
        buffer_holder = allocateCodecArray<UInt8>(memory, static_cast<size_t>(sizes.size) + MATCH_FINDER_PADDING);
    }
    size = sizes.size;
    buffer = buffer_holder.get();
    memset(buffer + size, 0, MATCH_FINDER_PADDING);

    if (!hash || hash_count != sizes.hash_count || sons_count != sizes.sons_count)
    {
        hash.reset();
        son.reset();
        /// If an allocation throws, the next call must not take the tables as valid.
        hash_count = 0;
        sons_count = 0;
        /// The hash table is zeroed, the other table does not have to be: its elements are written before they are read.
        hash = allocateCodecArray<UInt32>(memory, sizes.hash_count, /* zeroed= */ true);
        son = allocateCodecArray<UInt32>(memory, sizes.sons_count);
    }
    else
    {
        memset(hash.get(), 0, static_cast<size_t>(sizes.hash_count) * sizeof(UInt32));
    }
    hash_count = sizes.hash_count;
    sons_count = sizes.sons_count;

    offset = cyclic_size;
    read_pos = 0;
    read_ahead = 0;
    read_limit = 0;
    write_pos = 0;
    pending = 0;
    cyclic_pos = 0;
    finishing = false;

    batch_search_possible = !isBinaryTree(type) && options.dict_size >= BATCH_MIN_DICT_SIZE && depth >= BATCH_MIN_DEPTH;
    if (batch_search_possible)
    {
        if (!saved_searches)
            saved_searches = std::make_unique_for_overwrite<SavedSearch[]>(BATCH_SIZE_MAX);
        for (UInt32 i = 0; i < BATCH_SIZE_MAX; ++i)
            saved_searches[i].pos = 0;
        average_steps = depth * 16;
        third_position_score = 0;
        batches_without_third = 0;
        third_position_saved = false;
        third_position_used = false;
        third_position = 0;
    }

    return true;
}

void MatchFinder::moveWindow()
{
    /// The offset is aligned, so the alignment of the data relative to the buffer does not change.
    const UInt32 move_offset = (read_pos - keep_size_before) & ~15U;
    const size_t move_size = write_pos - move_offset;

    memmove(buffer, buffer + move_offset, move_size);

    offset += move_offset;
    read_pos -= move_offset;
    read_limit -= move_offset;
    write_pos -= move_offset;
}

void MatchFinder::normalize()
{
    /// The positions in the tables are about to overflow: subtract a constant from all of them.
    const UInt32 subvalue = 0xFFFFFFFF - cyclic_size;

    for (UInt32 i = 0; i < hash_count; ++i)
    {
        if (hash[i] <= subvalue)
            hash[i] = EMPTY_HASH_VALUE;
        else
            hash[i] -= subvalue;
    }

    for (UInt32 i = 0; i < sons_count; ++i)
    {
        if (son[i] <= subvalue)
            son[i] = EMPTY_HASH_VALUE;
        else
            son[i] -= subvalue;
    }

    offset -= subvalue;

    /// The positions have changed.
    if (saved_searches)
        for (UInt32 i = 0; i < BATCH_SIZE_MAX; ++i)
            saved_searches[i].pos = 0;
}

void MatchFinder::movePos()
{
    ++cyclic_pos;
    if (cyclic_pos == cyclic_size)
        cyclic_pos = 0;

    ++read_pos;

    if (unlikely(read_pos + offset == 0xFFFFFFFF))
        normalize();
}

void MatchFinder::movePending()
{
    ++read_pos;
    ++pending;
}

UInt32 MatchFinder::find(UInt32 & count, Match * matches)
{
    count = findImpl(matches);

    UInt32 len_best = 0;

    if (count > 0)
    {
        len_best = matches[count - 1].len;

        /// The match finder does not look further than `nice_len`, but the match can be longer.
        if (len_best == nice_len)
        {
            const UInt32 limit = std::min(avail() + 1, match_len_max);

            const UInt8 * p1 = ptr() - 1;
            const UInt8 * p2 = p1 - matches[count - 1].dist - 1;
            len_best = commonPrefixLength(p1, p2, len_best, limit);
        }
    }

    ++read_ahead;
    return len_best;
}

UInt32 MatchFinder::findImpl(Match * matches)
{
    switch (type)
    {
        case MatchFinderType::HC3: return findHC3(matches);
        case MatchFinderType::HC4: return findHC4(matches);
        case MatchFinderType::BT2: return findBT2(matches);
        case MatchFinderType::BT3: return findBT3(matches);
        case MatchFinderType::BT4: return findBT4(matches);
    }
    return 0;
}

void MatchFinder::skipImpl(UInt32 amount)
{
    switch (type)
    {
        case MatchFinderType::HC3: skipHC3(amount); break;
        case MatchFinderType::HC4: skipHC4(amount); break;
        case MatchFinderType::BT2: skipBT2(amount); break;
        case MatchFinderType::BT3: skipBT3(amount); break;
        case MatchFinderType::BT4: skipBT4(amount); break;
    }
}

/** The common beginning of the search functions: how far the matches can go.
  * If there is not enough data for the hash, the position is processed later, when more data arrives or the input ends.
  */
#define MATCH_FINDER_HEADER(len_min, action_if_not_enough) \
    UInt32 len_limit = avail(); \
    if (nice_len <= len_limit) \
    { \
        len_limit = nice_len; \
    } \
    else if (len_limit < (len_min)) \
    { \
        movePending(); \
        action_if_not_enough; \
    } \
    const UInt8 * cur = ptr(); \
    const UInt32 pos = read_pos + offset

/// The state of a search in a hash chain that can be advanced step by step.
struct MatchFinder::ChainSearch
{
    UInt32 pos;
    UInt32 cyclic_pos;
    UInt32 cur_match;
    UInt32 depth_left;
    UInt32 len_best;
    UInt32 len_limit;
    const UInt8 * cur;
    Match * out;
};

bool MatchFinder::isBatchSearchEnabled(UInt32 pos) const
{
    /// The positions start from `cyclic_size`.
    return batch_search_possible && pos - cyclic_size >= BATCH_MIN_PROCESSED;
}

/// Does the same as one iteration of `findInHashChain`. Returns false when the search is finished.
bool MatchFinder::stepChainSearch(ChainSearch & search)
{
    const UInt32 delta = search.pos - search.cur_match;
    if (search.depth_left == 0 || delta >= cyclic_size)
        return false;
    --search.depth_left;

    const UInt8 * const cur = search.cur;
    const UInt8 * const pb = cur - delta;
    const UInt32 next_match = son[search.cyclic_pos - delta + (delta > search.cyclic_pos ? cyclic_size : 0)];
    search.cur_match = next_match;

    /// What the next step is going to read. By the time this search gets its turn again, it will be closer.
    const UInt32 next_delta = search.pos - next_match;
    if (next_delta < cyclic_size)
    {
        __builtin_prefetch(&son[search.cyclic_pos - next_delta + (next_delta > search.cyclic_pos ? cyclic_size : 0)]);
        __builtin_prefetch(cur - next_delta + search.len_best);
    }

    const UInt32 len_best = search.len_best;
    if (pb[len_best] == cur[len_best] && pb[0] == cur[0])
    {
        const UInt32 len = commonPrefixLength(pb, cur, 1, search.len_limit);
        if (len_best < len)
        {
            search.len_best = len;
            search.out->len = len;
            search.out->dist = delta - 1;
            ++search.out;

            if (len == search.len_limit)
                return false;
        }
    }

    return true;
}

/** The replacement of `findInHashChain` that searches for several positions at once, see the comment in the header.
  * The hash tables are already updated for the current position. Returns the new number of the matches.
  */
template <UInt32 hash_bytes>
UInt32 MatchFinder::findInHashChainBatch(
    UInt32 len_limit, UInt32 pos, const UInt8 * cur, UInt32 cur_match, Match * matches, UInt32 matches_count, UInt32 len_best)
{
    /// The next positions can have this position in their chains.
    son[cyclic_pos] = cur_match;

    SavedSearch & own = saved_searches[pos % BATCH_SIZE_MAX];
    if (own.pos == pos && own.start_match == cur_match && own.len_limit == len_limit)
    {
        /// The search for this position was already done. It has started from the minimum best length.
        const UInt32 count = own.count;
        for (UInt32 i = 0; i < count; ++i)
        {
            if (own.found[i].len > len_best)
            {
                matches[matches_count] = own.found[i];
                ++matches_count;
            }
        }
        own.pos = 0;
        if (pos == third_position)
            third_position_used = true;
        return matches_count;
    }
    own.pos = 0;

    /// Choose the size of the batch, see the comment in the header.
    /// A used result saves a whole walk, and a wasted one costs less than that, so they have different weights.
    if (third_position_saved)
    {
        if (third_position_used)
            third_position_score = std::min(third_position_score + 2, 16);
        else
            third_position_score = std::max(third_position_score - 1, -16);
    }

    if (average_steps < BATCH_MIN_AVERAGE_STEPS * 16)
    {
        /// The walks are short: do the plain search, and keep watching.
        for (UInt32 i = 1; i < BATCH_SIZE_MAX; ++i)
            saved_searches[(pos + i) % BATCH_SIZE_MAX].pos = 0;
        third_position_saved = false;

        /// With short chains, most of the time is the wait for the hash table and for the head of the chain.
        if constexpr (hash_bytes == 3)
            prefetchForNextPositions<Hash3, FIX_3_HASH_SIZE, 0>(cur, pos, hash.get(), hash_mask, son.get(), cyclic_pos, cyclic_size);
        else
            prefetchForNextPositions<Hash4, FIX_4_HASH_SIZE, 0>(cur, pos, hash.get(), hash_mask, son.get(), cyclic_pos, cyclic_size);

        UInt32 depth_left = depth;
        const UInt32 result = static_cast<UInt32>(
            findInHashChain(len_limit, pos, cur, cur_match, depth_left, son.get(), cyclic_pos, cyclic_size, matches + matches_count, len_best)
            - matches);
        average_steps = average_steps - average_steps / 16 + (depth - depth_left);
        return result;
    }

    UInt32 batch_size = 2;
    if (third_position_score > 0)
    {
        batch_size = 3;
        batches_without_third = 0;
    }
    else
    {
        ++batches_without_third;
        if (batches_without_third >= 16)
        {
            batch_size = 3;
            batches_without_third = 0;
        }
    }

    ChainSearch searches[BATCH_SIZE_MAX];
    searches[0] = ChainSearch{
        .pos = pos,
        .cyclic_pos = cyclic_pos,
        .cur_match = cur_match,
        .depth_left = depth,
        .len_best = len_best,
        .len_limit = len_limit,
        .cur = cur,
        .out = matches + matches_count};
    UInt32 count = 1;

    const UInt32 available = avail();
    for (UInt32 i = 1; i < BATCH_SIZE_MAX; ++i)
        saved_searches[(pos + i) % BATCH_SIZE_MAX].pos = 0;

    for (UInt32 i = 1; i < batch_size; ++i)
    {
        SavedSearch & saved = saved_searches[(pos + i) % BATCH_SIZE_MAX];

        /// The same conditions as at the beginning of the search for a position.
        if (available < i + hash_bytes)
            break;
        const UInt32 next_len_limit = std::min(available - i, nice_len);
        if (next_len_limit < hash_bytes)
            break;

        const UInt8 * const next_cur = cur + i;
        UInt32 next_match = 0;
        if constexpr (hash_bytes == 3)
            next_match = hash[FIX_3_HASH_SIZE + Hash3(next_cur, hash_mask).hash_value];
        else
            next_match = hash[FIX_4_HASH_SIZE + Hash4(next_cur, hash_mask).hash_value];

        UInt32 next_cyclic_pos = cyclic_pos + i;
        if (next_cyclic_pos >= cyclic_size)
            next_cyclic_pos -= cyclic_size;

        saved.pos = pos + i;
        saved.start_match = next_match;
        saved.len_limit = next_len_limit;

        searches[count] = ChainSearch{
            .pos = pos + i,
            .cyclic_pos = next_cyclic_pos,
            .cur_match = next_match,
            .depth_left = depth,
            /// The search for a position starts from the best length that is at least this.
            .len_best = hash_bytes - 1,
            .len_limit = next_len_limit,
            .cur = next_cur,
            .out = saved.found};
        ++count;
    }

    /// The steps of the searches are interleaved, so the CPU waits for their cache misses at the same time.
    UInt32 alive = (1U << count) - 1;
    while (alive)
    {
        for (UInt32 i = 0; i < count; ++i)
        {
            if ((alive >> i) & 1)
                if (!stepChainSearch(searches[i]))
                    alive &= ~(1U << i);
        }
    }

    for (UInt32 i = 1; i < count; ++i)
    {
        SavedSearch & saved = saved_searches[(pos + i) % BATCH_SIZE_MAX];
        saved.count = static_cast<UInt32>(searches[i].out - saved.found);
    }

    third_position_saved = count == 3;
    third_position_used = false;
    third_position = pos + 2;

    /// An exponential moving average.
    average_steps = average_steps - average_steps / 16 + (depth - searches[0].depth_left);

    return static_cast<UInt32>(searches[0].out - matches);
}

UInt32 MatchFinder::findHC3(Match * matches)
{
    MATCH_FINDER_HEADER(3, return 0);
    UInt32 matches_count = 0;

    const Hash3 h(cur, hash_mask);

    const UInt32 delta2 = pos - hash[h.hash_2_value];
    const UInt32 cur_match = hash[FIX_3_HASH_SIZE + h.hash_value];

    hash[h.hash_2_value] = pos;
    hash[FIX_3_HASH_SIZE + h.hash_value] = pos;

    UInt32 len_best = 2;

    if (delta2 < cyclic_size && *(cur - delta2) == *cur)
    {
        len_best = commonPrefixLength(cur - delta2, cur, len_best, len_limit);

        matches[0].len = len_best;
        matches[0].dist = delta2 - 1;
        matches_count = 1;

        if (len_best == len_limit)
        {
            son[cyclic_pos] = cur_match;
            movePos();
            return 1;
        }
    }

    if (isBatchSearchEnabled(pos))
    {
        matches_count = findInHashChainBatch<3>(len_limit, pos, cur, cur_match, matches, matches_count, len_best);
    }
    else
    {
        UInt32 depth_left = depth;
        matches_count = static_cast<UInt32>(
            findInHashChain(len_limit, pos, cur, cur_match, depth_left, son.get(), cyclic_pos, cyclic_size, matches + matches_count, len_best)
            - matches);
    }
    movePos();
    return matches_count;
}

void MatchFinder::skipHC3(UInt32 amount)
{
    do
    {
        --amount;
        if (avail() < 3)
        {
            movePending();
            continue;
        }

        const UInt8 * cur = ptr();
        const UInt32 pos = read_pos + offset;

        const Hash3 h(cur, hash_mask);

        const UInt32 cur_match = hash[FIX_3_HASH_SIZE + h.hash_value];

        hash[h.hash_2_value] = pos;
        hash[FIX_3_HASH_SIZE + h.hash_value] = pos;

        son[cyclic_pos] = cur_match;
        movePos();
    } while (amount != 0);
}

UInt32 MatchFinder::findHC4(Match * matches)
{
    MATCH_FINDER_HEADER(4, return 0);
    UInt32 matches_count = 0;

    const Hash4 h(cur, hash_mask);

    UInt32 delta2 = pos - hash[h.hash_2_value];
    const UInt32 delta3 = pos - hash[FIX_3_HASH_SIZE + h.hash_3_value];
    const UInt32 cur_match = hash[FIX_4_HASH_SIZE + h.hash_value];

    hash[h.hash_2_value] = pos;
    hash[FIX_3_HASH_SIZE + h.hash_3_value] = pos;
    hash[FIX_4_HASH_SIZE + h.hash_value] = pos;

    UInt32 len_best = 1;

    if (delta2 < cyclic_size && *(cur - delta2) == *cur)
    {
        len_best = 2;
        matches[0].len = 2;
        matches[0].dist = delta2 - 1;
        matches_count = 1;
    }

    if (delta2 != delta3 && delta3 < cyclic_size && *(cur - delta3) == *cur)
    {
        len_best = 3;
        matches[matches_count].dist = delta3 - 1;
        ++matches_count;
        delta2 = delta3;
    }

    if (matches_count != 0)
    {
        len_best = commonPrefixLength(cur - delta2, cur, len_best, len_limit);

        matches[matches_count - 1].len = len_best;

        if (len_best == len_limit)
        {
            son[cyclic_pos] = cur_match;
            movePos();
            return matches_count;
        }
    }

    len_best = std::max<UInt32>(len_best, 3);

    if (isBatchSearchEnabled(pos))
    {
        matches_count = findInHashChainBatch<4>(len_limit, pos, cur, cur_match, matches, matches_count, len_best);
    }
    else
    {
        UInt32 depth_left = depth;
        matches_count = static_cast<UInt32>(
            findInHashChain(len_limit, pos, cur, cur_match, depth_left, son.get(), cyclic_pos, cyclic_size, matches + matches_count, len_best)
            - matches);
    }
    movePos();
    return matches_count;
}

void MatchFinder::skipHC4(UInt32 amount)
{
    do
    {
        --amount;
        if (avail() < 4)
        {
            movePending();
            continue;
        }

        const UInt8 * cur = ptr();
        const UInt32 pos = read_pos + offset;

        const Hash4 h(cur, hash_mask);

        const UInt32 cur_match = hash[FIX_4_HASH_SIZE + h.hash_value];

        hash[h.hash_2_value] = pos;
        hash[FIX_3_HASH_SIZE + h.hash_3_value] = pos;
        hash[FIX_4_HASH_SIZE + h.hash_value] = pos;

        son[cyclic_pos] = cur_match;
        movePos();
    } while (amount != 0);
}

UInt32 MatchFinder::findBT2(Match * matches)
{
    MATCH_FINDER_HEADER(2, return 0);

    const UInt32 hash_value = hash2(cur);

    const UInt32 cur_match = hash[hash_value];
    hash[hash_value] = pos;

    UInt32 matches_count = static_cast<UInt32>(
        findInBinaryTree(len_limit, pos, cur, cur_match, depth, son.get(), cyclic_pos, cyclic_size, matches, 1) - matches);
    movePos();
    return matches_count;
}

void MatchFinder::skipBT2(UInt32 amount)
{
    do
    {
        --amount;
        MATCH_FINDER_HEADER(2, continue);

        const UInt32 hash_value = hash2(cur);

        const UInt32 cur_match = hash[hash_value];
        hash[hash_value] = pos;

        skipInBinaryTree(len_limit, pos, cur, cur_match, depth, son.get(), cyclic_pos, cyclic_size);
        movePos();
    } while (amount != 0);
}

UInt32 MatchFinder::findBT3(Match * matches)
{
    MATCH_FINDER_HEADER(3, return 0);
    UInt32 matches_count = 0;

    const Hash3 h(cur, hash_mask);

    const UInt32 delta2 = pos - hash[h.hash_2_value];
    const UInt32 cur_match = hash[FIX_3_HASH_SIZE + h.hash_value];

    hash[h.hash_2_value] = pos;
    hash[FIX_3_HASH_SIZE + h.hash_value] = pos;

    prefetchForNextPositions<Hash3, FIX_3_HASH_SIZE, 1>(cur, pos, hash.get(), hash_mask, son.get(), cyclic_pos, cyclic_size);

    UInt32 len_best = 2;

    if (delta2 < cyclic_size && *(cur - delta2) == *cur)
    {
        len_best = commonPrefixLength(cur, cur - delta2, len_best, len_limit);

        matches[0].len = len_best;
        matches[0].dist = delta2 - 1;
        matches_count = 1;

        if (len_best == len_limit)
        {
            skipInBinaryTree(len_limit, pos, cur, cur_match, depth, son.get(), cyclic_pos, cyclic_size);
            movePos();
            return 1;
        }
    }

    matches_count = static_cast<UInt32>(
        findInBinaryTree(len_limit, pos, cur, cur_match, depth, son.get(), cyclic_pos, cyclic_size, matches + matches_count, len_best) - matches);
    movePos();
    return matches_count;
}

void MatchFinder::skipBT3(UInt32 amount)
{
    do
    {
        --amount;
        MATCH_FINDER_HEADER(3, continue);

        const Hash3 h(cur, hash_mask);

        const UInt32 cur_match = hash[FIX_3_HASH_SIZE + h.hash_value];

        hash[h.hash_2_value] = pos;
        hash[FIX_3_HASH_SIZE + h.hash_value] = pos;

        prefetchForNextPositions<Hash3, FIX_3_HASH_SIZE, 1>(cur, pos, hash.get(), hash_mask, son.get(), cyclic_pos, cyclic_size);

        skipInBinaryTree(len_limit, pos, cur, cur_match, depth, son.get(), cyclic_pos, cyclic_size);
        movePos();
    } while (amount != 0);
}

UInt32 MatchFinder::findBT4(Match * matches)
{
    MATCH_FINDER_HEADER(4, return 0);
    UInt32 matches_count = 0;

    const Hash4 h(cur, hash_mask);

    UInt32 delta2 = pos - hash[h.hash_2_value];
    const UInt32 delta3 = pos - hash[FIX_3_HASH_SIZE + h.hash_3_value];
    const UInt32 cur_match = hash[FIX_4_HASH_SIZE + h.hash_value];

    hash[h.hash_2_value] = pos;
    hash[FIX_3_HASH_SIZE + h.hash_3_value] = pos;
    hash[FIX_4_HASH_SIZE + h.hash_value] = pos;

    prefetchForNextPositions<Hash4, FIX_4_HASH_SIZE, 1>(cur, pos, hash.get(), hash_mask, son.get(), cyclic_pos, cyclic_size);

    UInt32 len_best = 1;

    if (delta2 < cyclic_size && *(cur - delta2) == *cur)
    {
        len_best = 2;
        matches[0].len = 2;
        matches[0].dist = delta2 - 1;
        matches_count = 1;
    }

    if (delta2 != delta3 && delta3 < cyclic_size && *(cur - delta3) == *cur)
    {
        len_best = 3;
        matches[matches_count].dist = delta3 - 1;
        ++matches_count;
        delta2 = delta3;
    }

    if (matches_count != 0)
    {
        len_best = commonPrefixLength(cur, cur - delta2, len_best, len_limit);

        matches[matches_count - 1].len = len_best;

        if (len_best == len_limit)
        {
            skipInBinaryTree(len_limit, pos, cur, cur_match, depth, son.get(), cyclic_pos, cyclic_size);
            movePos();
            return matches_count;
        }
    }

    len_best = std::max<UInt32>(len_best, 3);

    matches_count = static_cast<UInt32>(
        findInBinaryTree(len_limit, pos, cur, cur_match, depth, son.get(), cyclic_pos, cyclic_size, matches + matches_count, len_best) - matches);
    movePos();
    return matches_count;
}

void MatchFinder::skipBT4(UInt32 amount)
{
    do
    {
        --amount;
        MATCH_FINDER_HEADER(4, continue);

        const Hash4 h(cur, hash_mask);

        const UInt32 cur_match = hash[FIX_4_HASH_SIZE + h.hash_value];

        hash[h.hash_2_value] = pos;
        hash[FIX_3_HASH_SIZE + h.hash_3_value] = pos;
        hash[FIX_4_HASH_SIZE + h.hash_value] = pos;

        prefetchForNextPositions<Hash4, FIX_4_HASH_SIZE, 1>(cur, pos, hash.get(), hash_mask, son.get(), cyclic_pos, cyclic_size);

        skipInBinaryTree(len_limit, pos, cur, cur_match, depth, son.get(), cyclic_pos, cyclic_size);
        movePos();
    } while (amount != 0);
}

#undef MATCH_FINDER_HEADER

}
