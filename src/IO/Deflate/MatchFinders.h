#pragma once

#include <IO/Deflate/DeflateCommon.h>

#include <cstring>
#include <type_traits>


/** The match finders of the compressor: the data structures that find earlier occurrences of the bytes
  * at the current position within the window of 32 KiB.
  *
  *   `HashTableMatchFinder`   a hash table with two entries per bucket, keyed by 4 bytes. The fastest one.
  *   `HashChainsMatchFinder`  linked lists of the positions with the same hash of 4 bytes, searched up to a given depth,
  *                            and a separate hash table for the matches of 3 bytes.
  *   `BinaryTreesMatchFinder` binary trees of the positions with the same hash of 4 bytes, ordered by the following
  *                            bytes. It finds matches of all lengths at once, which the optimal parser needs.
  *
  * The algorithms and their parameters are the ones of libdeflate by Eric Biggers: the compressor is required
  * to choose the same matches as libdeflate does at the same level, so that its output is byte-identical.
  *
  * Positions are stored as 16-bit signed numbers relative to a base, which moves forward by the size of the window
  * every time the position reaches it: then the size of the window is subtracted from all the stored positions
  * with saturation. A position that is not greater than the current one minus the size of the window is out of the window.
  * The functions that search take the size of the window as an argument: it may be smaller than 32 KiB
  * if the data is meant for a decoder with a smaller window.
  */
namespace DB::Deflate
{

using MatchPos = Int16;

inline constexpr UInt32 MATCHFINDER_WINDOW_SIZE = 1U << WINDOW_ORDER;
inline constexpr MatchPos MATCHFINDER_INITVAL = static_cast<MatchPos>(-static_cast<Int32>(MATCHFINDER_WINDOW_SIZE));
inline constexpr size_t MATCHFINDER_ALIGNMENT = 64;

/// Fill with the value that means "no position".
void initMatchFinderTables(MatchPos * data, size_t count);
/// Subtract the size of the window from every position, with saturation.
void rebaseMatchFinderTables(MatchPos * data, size_t count);

ALWAYS_INLINE inline UInt32 hashBytes(UInt32 seq, UInt32 num_bits)
{
    return (seq * 0x1E35A7BD) >> (32 - num_bits);
}

ALWAYS_INLINE inline void prefetchForWrite(const void * p)
{
    __builtin_prefetch(p, 1);
}

/// The length of the common prefix of two strings, which is known to be at least `start_len` and is limited by `max_len`.
ALWAYS_INLINE inline UInt32 extendMatch(const UInt8 * str, const UInt8 * match, UInt32 start_len, UInt32 max_len)
{
    UInt32 len = start_len;
    UInt64 diff = 0;

    if (max_len - len >= 4 * sizeof(UInt64)) [[likely]]
    {
        diff = loadLE64(match + len) ^ loadLE64(str + len);
        if (diff)
            goto word_differs;
        len += sizeof(UInt64);
        diff = loadLE64(match + len) ^ loadLE64(str + len);
        if (diff)
            goto word_differs;
        len += sizeof(UInt64);
        diff = loadLE64(match + len) ^ loadLE64(str + len);
        if (diff)
            goto word_differs;
        len += sizeof(UInt64);
        diff = loadLE64(match + len) ^ loadLE64(str + len);
        if (diff)
            goto word_differs;
        len += sizeof(UInt64);
    }

    while (len + sizeof(UInt64) <= max_len)
    {
        diff = loadLE64(match + len) ^ loadLE64(str + len);
        if (diff)
            goto word_differs;
        len += sizeof(UInt64);
    }

    while (len < max_len && match[len] == str[len])
        ++len;
    return len;

word_differs:
    return len + (static_cast<UInt32>(std::countr_zero(diff)) >> 3);
}


struct alignas(MATCHFINDER_ALIGNMENT) HashTableMatchFinder
{
    static constexpr UInt32 HASH_ORDER = 15;
    static constexpr UInt32 BUCKET_SIZE = 2;
    static constexpr UInt32 MIN_MATCH_LEN = 4;
    /// The number of bytes that must be available at the position: the hash of the next position is calculated in advance.
    static constexpr UInt32 REQUIRED_BYTES = 5;

    MatchPos hash_tab[1U << HASH_ORDER][BUCKET_SIZE];

    /// In the quick mode, a stream that is known to be short uses only this many buckets: filling the whole table
    /// would take longer than compressing the data. Such a stream is shorter than the window, so nothing slides.
    static constexpr UInt32 SMALL_HASH_ORDER = 12;
    static constexpr size_t SMALL_STREAM_SIZE = 1U << SMALL_HASH_ORDER;

    void init() { initMatchFinderTables(&hash_tab[0][0], sizeof(hash_tab) / sizeof(MatchPos)); }
    void initSmall() { initMatchFinderTables(&hash_tab[0][0], BUCKET_SIZE << SMALL_HASH_ORDER); }
    void slideWindow() { rebaseMatchFinderTables(&hash_tab[0][0], sizeof(hash_tab) / sizeof(MatchPos)); }

    /** Find the longest match at the position among the two positions of its bucket, and insert the position:
      * it becomes the first one of the bucket, and the previous first one becomes the second if it is inside the window.
      * Returns the length, or 0 if there is no match.
      *
      * Without `two_candidates`, only the first position of a bucket is used: there are fewer loads, stores
      * and branches that are hard to predict, and fewer matches are found.
      */
    ALWAYS_INLINE UInt32 longestMatch(
        const UInt8 *& in_base, const UInt8 * in_next, UInt32 window_size, UInt32 max_len, UInt32 nice_len, UInt32 & next_hash, UInt32 & offset_ret,
        bool two_candidates, UInt32 hash_order = HASH_ORDER)
    {
        UInt32 best_len = 0;
        const UInt8 * best_match = in_next;
        UInt32 cur_pos = static_cast<UInt32>(in_next - in_base);

        if (cur_pos == MATCHFINDER_WINDOW_SIZE)
        {
            slideWindow();
            in_base += MATCHFINDER_WINDOW_SIZE;
            cur_pos = 0;
        }

        const UInt8 * const base = in_base;
        const MatchPos cutoff = static_cast<MatchPos>(cur_pos - window_size);

        const UInt32 hash = next_hash;
        next_hash = hashBytes(loadLE32(in_next + 1), hash_order);
        const UInt32 seq = loadLE32(in_next);
        prefetchForWrite(&hash_tab[next_hash]);

        MatchPos cur_node = hash_tab[hash][0];
        hash_tab[hash][0] = static_cast<MatchPos>(cur_pos);
        if (!two_candidates)
        {
            if (cur_node > cutoff)
            {
                const UInt8 * const match = base + cur_node;
                if (loadLE32(match) == seq)
                {
                    best_len = extendMatch(in_next, match, 4, max_len);
                    best_match = match;
                }
            }
        }
        else if (cur_node > cutoff)
        {
            const UInt8 * match = base + cur_node;
            const MatchPos to_insert = cur_node;
            cur_node = hash_tab[hash][1];
            hash_tab[hash][1] = to_insert;

            if (loadLE32(match) == seq)
            {
                best_len = extendMatch(in_next, match, 4, max_len);
                best_match = match;

                /// The second candidate is tried only if it can be longer.
                if (cur_node > cutoff && best_len < nice_len)
                {
                    match = base + cur_node;
                    if (loadLE32(match) == seq && loadLE32(match + best_len - 3) == loadLE32(in_next + best_len - 3))
                    {
                        const UInt32 len = extendMatch(in_next, match, 4, max_len);
                        if (len > best_len)
                        {
                            best_len = len;
                            best_match = match;
                        }
                    }
                }
            }
            else if (cur_node > cutoff)
            {
                match = base + cur_node;
                if (loadLE32(match) == seq)
                {
                    best_len = extendMatch(in_next, match, 4, max_len);
                    best_match = match;
                }
            }
        }

        offset_ret = static_cast<UInt32>(in_next - best_match);
        return best_len;
    }

    /// Insert `count` positions without searching.
    ALWAYS_INLINE void skipBytes(const UInt8 *& in_base, const UInt8 * in_next, const UInt8 * in_end, UInt32 count, UInt32 & next_hash)
    {
        if (count + REQUIRED_BYTES > static_cast<size_t>(in_end - in_next)) [[unlikely]]
            return;

        Int32 cur_pos = static_cast<Int32>(in_next - in_base);
        if (cur_pos + count - 1 >= MATCHFINDER_WINDOW_SIZE)
        {
            slideWindow();
            in_base += MATCHFINDER_WINDOW_SIZE;
            cur_pos -= MATCHFINDER_WINDOW_SIZE;
        }

        UInt32 hash = next_hash;
        UInt32 remaining = count;
        do
        {
            hash_tab[hash][1] = hash_tab[hash][0];
            hash_tab[hash][0] = static_cast<MatchPos>(cur_pos);
            ++in_next;
            hash = hashBytes(loadLE32(in_next), HASH_ORDER);
            ++cur_pos;
            --remaining;
        } while (remaining);

        prefetchForWrite(&hash_tab[hash]);
        next_hash = hash;
    }

    /// Go over `count` positions without searching, and insert only the first `insert_count` of them
    /// as the first positions of their buckets.
    ALWAYS_INLINE void skipBytesQuick(
        const UInt8 *& in_base, const UInt8 * in_next, const UInt8 * in_end, UInt32 count, UInt32 insert_count, UInt32 & next_hash,
        UInt32 hash_order = HASH_ORDER)
    {
        if (count + REQUIRED_BYTES > static_cast<size_t>(in_end - in_next)) [[unlikely]]
            return;

        /// The window slides at the same moments as when all the positions are inserted.
        Int32 cur_pos = static_cast<Int32>(in_next - in_base);
        if (cur_pos + count - 1 >= MATCHFINDER_WINDOW_SIZE)
        {
            slideWindow();
            in_base += MATCHFINDER_WINDOW_SIZE;
            cur_pos -= MATCHFINDER_WINDOW_SIZE;
        }

        UInt32 hash = next_hash;
        for (UInt32 i = 0; i < insert_count; ++i)
        {
            hash_tab[hash][0] = static_cast<MatchPos>(cur_pos + i);
            hash = hashBytes(loadLE32(in_next + i + 1), hash_order);
        }
        if (insert_count != count)
            hash = hashBytes(loadLE32(in_next + count), hash_order);

        prefetchForWrite(&hash_tab[hash]);
        next_hash = hash;
    }
};


/** The lists of the positions with the same hash are stored as rows of links: a row of a position has the next
  * `links` positions of its list (1, 2 or 4 of them).
  *
  * A walk along a list is a chain of dependent loads from memory, and the checks of the candidates wait for it.
  * With several links in a row, one load gives several candidates, so the chain is that many times shorter
  * for the same candidates in the same order. The cost is one more load when a position is inserted (the row of the
  * previous head of the list is read, shifted by one link, and written as the row of the new position)
  * and a larger table, so it pays off when the lists are walked deep enough.
  *
  * A link is right as long as all the positions before it in the row are inside the window: a row is overwritten
  * only when its position leaves the window. So the links of a row are used in order, each one after the previous
  * position is checked to be inside the window.
  */
template <UInt32 links>
struct alignas(MATCHFINDER_ALIGNMENT) HashChainsMatchFinder
{
    static constexpr UInt32 HASH3_ORDER = 15;
    static constexpr UInt32 HASH4_ORDER = 16;

    using Row = std::conditional_t<links == 4, UInt64, std::conditional_t<links == 2, UInt32, UInt16>>;
    static_assert(links == 1 || links == 2 || links == 4);

    /// The last position with the hash of 3 bytes: for the matches of 3 bytes.
    MatchPos hash3_tab[1U << HASH3_ORDER];
    /// The heads of the lists of the positions with the hash of 4 bytes.
    MatchPos hash4_tab[1U << HASH4_ORDER];
    /// The next (earlier) positions in the list, for every position modulo the size of the window.
    Row next_tab[MATCHFINDER_WINDOW_SIZE];

    static constexpr size_t HASH_TABLES_COUNT = (1U << HASH3_ORDER) + (1U << HASH4_ORDER);
    static constexpr size_t ALL_TABLES_COUNT = HASH_TABLES_COUNT + links * MATCHFINDER_WINDOW_SIZE;

    void init()
    {
        initMatchFinderTables(hash3_tab, HASH_TABLES_COUNT);

        /// `link` reads the row of the head of the list, and the head of an empty list is `MATCHFINDER_INITVAL`,
        /// whose row is the row of the position 0. Make it defined until the position 0 is inserted: the links
        /// after an empty head are never used, but they must not be indeterminate. The rest of `next_tab` is read
        /// only after its position is inserted, so it is not initialized: it is large.
        if constexpr (links > 1)
        {
            Row empty_row = 0;
            for (UInt32 i = 0; i < links; ++i)
                empty_row |= static_cast<Row>(static_cast<UInt16>(MATCHFINDER_INITVAL)) << (16 * i);
            next_tab[MATCHFINDER_INITVAL & (MATCHFINDER_WINDOW_SIZE - 1)] = empty_row;
        }
    }

    void slideWindow() { rebaseMatchFinderTables(hash3_tab, ALL_TABLES_COUNT); }

    /// Prepend the position to the list that begins with `head`.
    ALWAYS_INLINE void link(UInt32 cur_pos, MatchPos head)
    {
        if constexpr (links == 1)
            next_tab[cur_pos] = static_cast<Row>(head);
        else
            next_tab[cur_pos] = static_cast<Row>((next_tab[head & (MATCHFINDER_WINDOW_SIZE - 1)] << 16) | static_cast<UInt16>(head));
    }

    /** Find the longest match at the position that is longer than `best_len`, looking at up to `max_search_depth`
      * positions (it must not be zero), and insert the position. Returns the length of the match, or the passed
      * `best_len` if there is none.
      */
    ALWAYS_INLINE UInt32 longestMatch(
        const UInt8 *& in_base, const UInt8 * in_next, UInt32 window_size, UInt32 best_len, UInt32 max_len, UInt32 nice_len,
        UInt32 max_search_depth, UInt32 * next_hashes, UInt32 & offset_ret)
    {
        UInt32 depth_remaining = max_search_depth;
        const UInt8 * best_match = in_next;
        UInt32 cur_pos = static_cast<UInt32>(in_next - in_base);

        if (cur_pos == MATCHFINDER_WINDOW_SIZE)
        {
            slideWindow();
            in_base += MATCHFINDER_WINDOW_SIZE;
            cur_pos = 0;
        }

        const UInt8 * const base = in_base;
        const MatchPos cutoff = static_cast<MatchPos>(cur_pos - window_size);

        /// Four bytes at the next position are read to calculate its hashes.
        if (max_len < 5) [[unlikely]]
        {
            offset_ret = 0;
            return best_len;
        }

        const UInt32 hash3 = next_hashes[0];
        const UInt32 hash4 = next_hashes[1];

        const MatchPos cur_node3 = hash3_tab[hash3];
        MatchPos cur_node4 = hash4_tab[hash4];

        hash3_tab[hash3] = static_cast<MatchPos>(cur_pos);
        hash4_tab[hash4] = static_cast<MatchPos>(cur_pos);
        link(cur_pos, cur_node4);

        const UInt32 next_seq = loadLE32(in_next + 1);
        next_hashes[0] = hashBytes(next_seq & 0xFFFFFF, HASH3_ORDER);
        next_hashes[1] = hashBytes(next_seq, HASH4_ORDER);
        prefetchForWrite(&hash3_tab[next_hashes[0]]);
        prefetchForWrite(&hash4_tab[next_hashes[1]]);

        const UInt32 seq4 = loadLE32(in_next);

        if (best_len < 4)
        {
            /// No match of 4 bytes or more is known yet: look for a match of 3 bytes in its own table.
            if (cur_node3 <= cutoff)
                goto out;

            if (best_len < 3)
            {
                const UInt8 * const match = base + cur_node3;
                if ((loadLE32(match) & 0xFFFFFF) == (seq4 & 0xFFFFFF))
                {
                    best_len = 3;
                    best_match = match;
                }
            }

            if (cur_node4 <= cutoff)
                goto out;
        }
        else
        {
            if (cur_node4 <= cutoff || best_len >= nice_len)
                goto out;
        }

        /** Walk along the list. While no match of 4 bytes is found, a candidate must have the same first 4 bytes;
          * afterwards, also the same last bytes that would make the match longer: they are checked first,
          * because they are the most likely to differ.
          */
#define EXAMINE_CANDIDATE(node) \
        do \
        { \
            const UInt8 * const match = base + (node); \
            if (best_len < 4 \
                ? loadLE32(match) == seq4 \
                : (loadLE32(match + best_len - 3) == loadLE32(in_next + best_len - 3) && loadLE32(match) == seq4)) \
            { \
                const UInt32 len = extendMatch(in_next, match, 4, max_len); \
                if (len > best_len) \
                { \
                    best_len = len; \
                    best_match = match; \
                    if (best_len >= nice_len) \
                        goto out; \
                } \
            } \
        } while (false)

        while (true)
        {
            const Row row = next_tab[cur_node4 & (MATCHFINDER_WINDOW_SIZE - 1)];

            EXAMINE_CANDIDATE(cur_node4);

            cur_node4 = static_cast<MatchPos>(row);
            if (cur_node4 <= cutoff)
                goto out;
            --depth_remaining;
            if (!depth_remaining)
                goto out;

            if constexpr (links >= 2)
            {
                EXAMINE_CANDIDATE(cur_node4);
                cur_node4 = static_cast<MatchPos>(row >> 16);
                if (cur_node4 <= cutoff)
                    goto out;
                --depth_remaining;
                if (!depth_remaining)
                    goto out;
            }

            if constexpr (links == 4)
            {
                EXAMINE_CANDIDATE(cur_node4);
                cur_node4 = static_cast<MatchPos>(row >> 32);
                if (cur_node4 <= cutoff)
                    goto out;
                --depth_remaining;
                if (!depth_remaining)
                    goto out;

                EXAMINE_CANDIDATE(cur_node4);
                cur_node4 = static_cast<MatchPos>(row >> 48);
                if (cur_node4 <= cutoff)
                    goto out;
                --depth_remaining;
                if (!depth_remaining)
                    goto out;
            }
        }

#undef EXAMINE_CANDIDATE

    out:
        offset_ret = static_cast<UInt32>(in_next - best_match);
        return best_len;
    }

    /// Insert `count` positions without searching.
    ALWAYS_INLINE void skipBytes(const UInt8 *& in_base, const UInt8 * in_next, const UInt8 * in_end, UInt32 count, UInt32 * next_hashes)
    {
        if (count + 5 > static_cast<size_t>(in_end - in_next)) [[unlikely]]
            return;

        UInt32 cur_pos = static_cast<UInt32>(in_next - in_base);
        UInt32 hash3 = next_hashes[0];
        UInt32 hash4 = next_hashes[1];
        UInt32 remaining = count;
        do
        {
            if (cur_pos == MATCHFINDER_WINDOW_SIZE)
            {
                slideWindow();
                in_base += MATCHFINDER_WINDOW_SIZE;
                cur_pos = 0;
            }
            hash3_tab[hash3] = static_cast<MatchPos>(cur_pos);
            link(cur_pos, hash4_tab[hash4]);
            hash4_tab[hash4] = static_cast<MatchPos>(cur_pos);

            ++in_next;
            const UInt32 next_seq = loadLE32(in_next);
            hash3 = hashBytes(next_seq & 0xFFFFFF, HASH3_ORDER);
            hash4 = hashBytes(next_seq, HASH4_ORDER);
            ++cur_pos;
            --remaining;
        } while (remaining);

        prefetchForWrite(&hash3_tab[hash3]);
        prefetchForWrite(&hash4_tab[hash4]);
        next_hashes[0] = hash3;
        next_hashes[1] = hash4;
    }

    /// Go over `count` positions without searching, and insert only the first `insert_count` of them (at least one).
    ALWAYS_INLINE void skipBytesLimited(
        const UInt8 *& in_base, const UInt8 * in_next, const UInt8 * in_end, UInt32 count, UInt32 insert_count, UInt32 * next_hashes)
    {
        if (count + 5 > static_cast<size_t>(in_end - in_next)) [[unlikely]]
            return;

        UInt32 cur_pos = static_cast<UInt32>(in_next - in_base);
        UInt32 hash3 = next_hashes[0];
        UInt32 hash4 = next_hashes[1];
        UInt32 remaining = insert_count;
        do
        {
            if (cur_pos == MATCHFINDER_WINDOW_SIZE)
            {
                slideWindow();
                in_base += MATCHFINDER_WINDOW_SIZE;
                cur_pos = 0;
            }
            hash3_tab[hash3] = static_cast<MatchPos>(cur_pos);
            link(cur_pos, hash4_tab[hash4]);
            hash4_tab[hash4] = static_cast<MatchPos>(cur_pos);

            ++in_next;
            const UInt32 next_seq = loadLE32(in_next);
            hash3 = hashBytes(next_seq & 0xFFFFFF, HASH3_ORDER);
            hash4 = hashBytes(next_seq, HASH4_ORDER);
            ++cur_pos;
            --remaining;
        } while (remaining);

        if (insert_count != count)
        {
            /// The rest of the positions is passed over. The window slides as if they were inserted:
            /// the next position that is searched must not be after the end of the window.
            const UInt32 passed = count - insert_count;
            in_next += passed;
            cur_pos += passed;
            if (cur_pos > MATCHFINDER_WINDOW_SIZE)
            {
                slideWindow();
                in_base += MATCHFINDER_WINDOW_SIZE;
            }
            const UInt32 next_seq = loadLE32(in_next);
            hash3 = hashBytes(next_seq & 0xFFFFFF, HASH3_ORDER);
            hash4 = hashBytes(next_seq, HASH4_ORDER);
        }

        prefetchForWrite(&hash3_tab[hash3]);
        prefetchForWrite(&hash4_tab[hash4]);
        next_hashes[0] = hash3;
        next_hashes[1] = hash4;
    }
};


/// A match that was found: for the optimal parser.
struct Match
{
    UInt16 length;
    UInt16 offset;
};

struct alignas(MATCHFINDER_ALIGNMENT) BinaryTreesMatchFinder
{
    static constexpr UInt32 HASH3_ORDER = 16;
    static constexpr UInt32 HASH3_WAYS = 2;
    static constexpr UInt32 HASH4_ORDER = 16;
    static constexpr UInt32 REQUIRED_BYTES = 5;

    /// The last two positions with the hash of 3 bytes: for the matches of 3 bytes.
    MatchPos hash3_tab[1U << HASH3_ORDER][HASH3_WAYS];
    /// The roots of the trees of the positions with the hash of 4 bytes.
    MatchPos hash4_tab[1U << HASH4_ORDER];
    /// The left and the right child of every position modulo the size of the window.
    MatchPos child_tab[2 * MATCHFINDER_WINDOW_SIZE];

    static constexpr size_t HASH_TABLES_COUNT = (1U << HASH3_ORDER) * HASH3_WAYS + (1U << HASH4_ORDER);
    static constexpr size_t ALL_TABLES_COUNT = HASH_TABLES_COUNT + 2 * MATCHFINDER_WINDOW_SIZE;

    void init() { initMatchFinderTables(&hash3_tab[0][0], HASH_TABLES_COUNT); }
    void slideWindow() { rebaseMatchFinderTables(&hash3_tab[0][0], ALL_TABLES_COUNT); }

    ALWAYS_INLINE MatchPos * leftChild(Int32 node) { return &child_tab[2 * (node & (MATCHFINDER_WINDOW_SIZE - 1))]; }
    ALWAYS_INLINE MatchPos * rightChild(Int32 node) { return &child_tab[2 * (node & (MATCHFINDER_WINDOW_SIZE - 1)) + 1]; }

    /** Insert the position into the tree of its hash, which is rebuilt along the way: the position becomes the root,
      * and the nodes that are visited on the way down are attached to its left or right subtree.
      * With `record_matches`, the matches that are longer than every match found before are written to `matches`,
      * so they are sorted by length, and the pointer after the last one is returned.
      */
    ALWAYS_INLINE Match * advanceOneByte(
        const UInt8 * in_base, ptrdiff_t cur_pos, UInt32 window_size, UInt32 max_len, UInt32 nice_len, UInt32 max_search_depth,
        UInt32 * next_hashes, Match * matches, bool record_matches)
    {
        const UInt8 * const in_next = in_base + cur_pos;
        UInt32 depth_remaining = max_search_depth;
        const Int32 cutoff = static_cast<Int32>(cur_pos - window_size);
        UInt32 best_len = 3;

        const UInt32 next_seq = loadLE32(in_next + 1);
        const UInt32 hash3 = next_hashes[0];
        const UInt32 hash4 = next_hashes[1];
        next_hashes[0] = hashBytes(next_seq & 0xFFFFFF, HASH3_ORDER);
        next_hashes[1] = hashBytes(next_seq, HASH4_ORDER);
        prefetchForWrite(&hash3_tab[next_hashes[0]]);
        prefetchForWrite(&hash4_tab[next_hashes[1]]);

        Int32 cur_node = hash3_tab[hash3][0];
        hash3_tab[hash3][0] = static_cast<MatchPos>(cur_pos);
        const Int32 cur_node_2 = hash3_tab[hash3][1];
        hash3_tab[hash3][1] = static_cast<MatchPos>(cur_node);

        if (record_matches && cur_node > cutoff)
        {
            const UInt32 seq3 = loadLE32(in_next) & 0xFFFFFF;
            if (seq3 == (loadLE32(in_base + cur_node) & 0xFFFFFF))
            {
                matches->length = 3;
                matches->offset = static_cast<UInt16>(in_next - (in_base + cur_node));
                ++matches;
            }
            else if (cur_node_2 > cutoff && seq3 == (loadLE32(in_base + cur_node_2) & 0xFFFFFF))
            {
                matches->length = 3;
                matches->offset = static_cast<UInt16>(in_next - (in_base + cur_node_2));
                ++matches;
            }
        }

        cur_node = hash4_tab[hash4];
        hash4_tab[hash4] = static_cast<MatchPos>(cur_pos);

        MatchPos * pending_lt_ptr = leftChild(static_cast<Int32>(cur_pos));
        MatchPos * pending_gt_ptr = rightChild(static_cast<Int32>(cur_pos));

        if (cur_node <= cutoff)
        {
            *pending_lt_ptr = MATCHFINDER_INITVAL;
            *pending_gt_ptr = MATCHFINDER_INITVAL;
            return matches;
        }

        UInt32 best_lt_len = 0;
        UInt32 best_gt_len = 0;
        UInt32 len = 0;

        while (true)
        {
            const UInt8 * const match = in_base + cur_node;

            if (match[len] == in_next[len])
            {
                len = extendMatch(in_next, match, len + 1, max_len);
                if (!record_matches || len > best_len)
                {
                    if (record_matches)
                    {
                        best_len = len;
                        matches->length = static_cast<UInt16>(len);
                        matches->offset = static_cast<UInt16>(in_next - match);
                        ++matches;
                    }
                    if (len >= nice_len)
                    {
                        *pending_lt_ptr = *leftChild(cur_node);
                        *pending_gt_ptr = *rightChild(cur_node);
                        return matches;
                    }
                }
            }

            if (match[len] < in_next[len])
            {
                *pending_lt_ptr = static_cast<MatchPos>(cur_node);
                pending_lt_ptr = rightChild(cur_node);
                cur_node = *pending_lt_ptr;
                best_lt_len = len;
                len = std::min(len, best_gt_len);
            }
            else
            {
                *pending_gt_ptr = static_cast<MatchPos>(cur_node);
                pending_gt_ptr = leftChild(cur_node);
                cur_node = *pending_gt_ptr;
                best_gt_len = len;
                len = std::min(len, best_lt_len);
            }

            if (cur_node <= cutoff)
                break;
            --depth_remaining;
            if (!depth_remaining)
                break;
        }

        *pending_lt_ptr = MATCHFINDER_INITVAL;
        *pending_gt_ptr = MATCHFINDER_INITVAL;
        return matches;
    }

    ALWAYS_INLINE Match * getMatches(
        const UInt8 * in_base, ptrdiff_t cur_pos, UInt32 window_size, UInt32 max_len, UInt32 nice_len, UInt32 max_search_depth,
        UInt32 * next_hashes, Match * matches)
    {
        return advanceOneByte(in_base, cur_pos, window_size, max_len, nice_len, max_search_depth, next_hashes, matches, true);
    }

    ALWAYS_INLINE void skipByte(
        const UInt8 * in_base, ptrdiff_t cur_pos, UInt32 window_size, UInt32 nice_len, UInt32 max_search_depth, UInt32 * next_hashes)
    {
        advanceOneByte(in_base, cur_pos, window_size, nice_len, nice_len, max_search_depth, next_hashes, nullptr, false);
    }
};

}
