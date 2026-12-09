#pragma once

#include <IO/LZMA/LZMA.h>

#include <base/defines.h>
#include <base/unaligned.h>

#include <bit>
#include <cstdlib>
#include <memory>


namespace DB::LZMA
{

struct Match
{
    UInt32 len;
    /// The distance minus one.
    UInt32 dist;
};

/// The maximum length of a match that the encoder can ask for.
inline constexpr UInt32 MATCH_LEN_MAX_FOR_SEARCH = 273;

/// The comparison of the data can read this number of bytes past the end.
inline constexpr size_t MATCH_FINDER_PADDING = 8;

/** Returns the length of the common prefix of two pieces of data, at most `limit`.
  * The first `len` bytes are known to be equal. Can read up to `MATCH_FINDER_PADDING` - 1 bytes past the limit.
  */
ALWAYS_INLINE inline UInt32 commonPrefixLength(const UInt8 * lhs, const UInt8 * rhs, UInt32 len, UInt32 limit)
{
    while (len < limit)
    {
        UInt64 diff = unalignedLoadLittleEndian<UInt64>(lhs + len) ^ unalignedLoadLittleEndian<UInt64>(rhs + len);
        if (diff)
        {
            len += static_cast<UInt32>(std::countr_zero(diff)) >> 3;
            return len < limit ? len : limit;
        }
        len += 8;
    }
    return limit;
}

/** The sliding window of the encoder and the search for the matches in it.
  * There are two kinds of data structures: hash chains (HC3, HC4) and binary trees (BT2, BT3, BT4).
  * The number is the number of the bytes that are hashed.
  *
  * The results of the search are exactly the same as in liblzma for the same options,
  * which makes the output of the encoder byte-identical: this is verified by the tests.
  */
class MatchFinder
{
public:
    struct Options
    {
        /// How much of the already processed data to keep in addition to the dictionary.
        size_t before_size = 0;
        size_t dict_size = 0;
        /// How much of the not yet processed data has to be available, in addition to the maximum match length.
        size_t after_size = 0;
        size_t match_len_max = 0;
        size_t nice_len = 0;
        MatchFinderType type = MatchFinderType::BT4;
        UInt32 depth = 0;
    };

    /// Returns false if the options are not supported.
    bool init(const Options & options);

    static UInt64 memoryUsage(const Options & options);

    /// The current position in the window.
    [[nodiscard]] const UInt8 * ptr() const { return buffer + read_pos; }

    /// The number of the bytes after the current position.
    [[nodiscard]] UInt32 avail() const { return write_pos - read_pos; }

    /// The number of the bytes that were not encoded yet, including the ones that the match finder has already processed.
    [[nodiscard]] UInt32 unencoded() const { return write_pos - read_pos + read_ahead; }

    /** Finds the matches for the current position and moves to the next one.
      * The matches are sorted by the length, and every next one has a larger distance.
      * Returns the length of the longest match, which can be longer than `nice_len`: then it is extended up to `match_len_max`.
      */
    UInt32 find(UInt32 & count, Match * matches);

    /// Moves forward without looking for the matches, but adds the positions to the data structure.
    void skip(UInt32 amount)
    {
        if (amount)
        {
            skipImpl(amount);
            read_ahead += amount;
        }
    }

    /// Moves the data to the beginning of the window to free some space at its end.
    void moveWindow();

    /// The positions that could not be processed yet because of the lack of data are processed now.
    void processPending()
    {
        if (pending > 0 && read_pos < read_limit)
        {
            const UInt32 count = pending;
            pending = 0;
            read_pos -= count;
            skipImpl(count);
        }
    }

    UInt8 * buffer = nullptr;
    /// The size of the buffer.
    UInt32 size = 0;
    UInt32 keep_size_before = 0;
    UInt32 keep_size_after = 0;
    /// What to add to the position in the buffer to get the position that is stored in the hash tables.
    UInt32 offset = 0;
    /// The position of the next byte to process.
    UInt32 read_pos = 0;
    /// The number of the bytes that were processed by the match finder but not encoded yet.
    UInt32 read_ahead = 0;
    /// The match finder can run up to this position: the rest has to wait for more data.
    UInt32 read_limit = 0;
    /// The end of the data in the buffer.
    UInt32 write_pos = 0;
    UInt32 pending = 0;

    UInt32 nice_len = 0;
    UInt32 match_len_max = 0;
    /// The input has ended, so everything in the window can be processed.
    bool finishing = false;

private:
    void skipImpl(UInt32 amount);
    UInt32 findImpl(Match * matches);

    ALWAYS_INLINE void movePos();
    ALWAYS_INLINE void movePending();
    void normalize();

    struct ChainSearch;
    [[nodiscard]] ALWAYS_INLINE bool isBatchSearchEnabled(UInt32 pos) const;
    ALWAYS_INLINE bool stepChainSearch(ChainSearch & search);
    template <UInt32 hash_bytes>
    ALWAYS_INLINE UInt32 findInHashChainBatch(
        UInt32 len_limit, UInt32 pos, const UInt8 * cur, UInt32 cur_match, Match * matches, UInt32 matches_count, UInt32 len_best);

    UInt32 findHC3(Match * matches);
    UInt32 findHC4(Match * matches);
    UInt32 findBT2(Match * matches);
    UInt32 findBT3(Match * matches);
    UInt32 findBT4(Match * matches);
    void skipHC3(UInt32 amount);
    void skipHC4(UInt32 amount);
    void skipBT2(UInt32 amount);
    void skipBT3(UInt32 amount);
    void skipBT4(UInt32 amount);

    MatchFinderType type = MatchFinderType::BT4;

    std::unique_ptr<UInt8[]> buffer_holder;
    /// The hash table has to be zeroed, and its size depends on the size of the dictionary, not of the data.
    /// It is allocated with `calloc`, which can give memory that is already zeroed without touching it:
    /// otherwise the zeroing would take most of the time of compression of a small piece of data.
    struct Free
    {
        void operator()(void * ptr) const { free(ptr); } /// NOLINT(cppcoreguidelines-no-malloc)
    };
    std::unique_ptr<UInt32[], Free> hash;
    /// For the hash chains: the previous position with the same hash, for every position in the dictionary.
    /// For the binary trees: two children for every position.
    std::unique_ptr<UInt32[]> son;

    UInt32 cyclic_pos = 0;
    UInt32 cyclic_size = 0;
    UInt32 hash_mask = 0;
    UInt32 depth = 0;
    UInt32 hash_count = 0;
    UInt32 sons_count = 0;

    /** The search in the hash chains is a walk over a linked list that is much larger than the CPU cache,
      * so almost every step is a cache miss, and the steps cannot overlap, because every next address
      * is known only after the previous step. But the searches for the different positions are independent.
      * So when a position is searched, the next few positions are searched at the same time, with the steps
      * of the searches interleaved, so the CPU waits for the cache misses of several searches at once.
      * The results for the next positions are saved, and when the encoder asks for one of these positions,
      * the saved result is returned without walking again.
      *
      * A saved result is valid if the head of the chain did not change since it was calculated
      * (the positions that were added to the chains in between had other hash values): the rest of the chain
      * cannot change. The result of the search is exactly the same as it would be without all this.
      *
      * The encoder does not ask for every position: the positions inside a match are skipped.
      * Then the work for the next positions is wasted. It was done in parallel with the useful work,
      * but it is not free. In the fast mode the encoder almost always looks at the next position
      * (to check if delaying a match is better), so two positions are always searched together.
      * Whether the third one is worth it depends on the data, so this is decided by how often
      * its result was used recently.
      */
    static constexpr UInt32 BATCH_SIZE_MAX = 3;
    /// It makes sense only when the data structures do not fit in the cache and the walks are long:
    /// otherwise the wasted work costs more than the cache misses.
    static constexpr UInt32 BATCH_MIN_DICT_SIZE = 1U << 21;
    static constexpr UInt32 BATCH_MIN_DEPTH = 16;
    static constexpr UInt32 BATCH_MIN_PROCESSED = 1U << 19;

    struct SavedSearch
    {
        /// The position that the result is for, zero if there is no result.
        UInt32 pos = 0;
        /// The head of the chain and the limit of the length of the matches at the time of the search.
        UInt32 start_match = 0;
        UInt32 len_limit = 0;
        UInt32 count = 0;
        /// The lengths are increasing, and they start from the minimum possible initial best length,
        /// so they have to be filtered by the actual one.
        Match found[MATCH_LEN_MAX_FOR_SEARCH + 1]{};
    };

    std::unique_ptr<SavedSearch[]> saved_searches;
    bool batch_search_possible = false;
    /// The average number of the steps of a search, multiplied by 16. If the walks are short,
    /// there is not much to wait for, and the searches in advance are not worth it.
    UInt32 average_steps = 0;
    static constexpr UInt32 BATCH_MIN_AVERAGE_STEPS = 16;

    /// Grows when the result for the third position of a batch is used, and decreases when it is wasted.
    /// The third position is searched if it is positive, and from time to time to refresh it.
    Int32 third_position_score = 0;
    UInt32 batches_without_third = 0;
    /// Whether the latest batch has saved the result for the third position, and whether it was used.
    bool third_position_saved = false;
    bool third_position_used = false;
    UInt32 third_position = 0;
};

}
