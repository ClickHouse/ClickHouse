#pragma once

#include <IO/LZMA/LZMA.h>

#include <base/defines.h>
#include <base/unaligned.h>

#include <bit>
#include <memory>


namespace DB::LZMA
{

struct Match
{
    UInt32 len;
    /// The distance minus one.
    UInt32 dist;
};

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
    const UInt8 * ptr() const { return buffer + read_pos; }

    /// The number of the bytes after the current position.
    UInt32 avail() const { return write_pos - read_pos; }

    /// The number of the bytes that were not encoded yet, including the ones that the match finder has already processed.
    UInt32 unencoded() const { return write_pos - read_pos + read_ahead; }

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

    template <UInt32 hash_bytes>
    ALWAYS_INLINE void startWalkers(UInt32 first_pos);
    ALWAYS_INLINE void stepWalkers(UInt32 pos);
    ALWAYS_INLINE bool isLookAheadEnabled(UInt32 pos) const;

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
    std::unique_ptr<UInt32[]> hash;
    /// For the hash chains: the previous position with the same hash, for every position in the dictionary.
    /// For the binary trees: two children for every position.
    std::unique_ptr<UInt32[]> son;

    UInt32 cyclic_pos = 0;
    UInt32 cyclic_size = 0;
    UInt32 hash_mask = 0;
    UInt32 depth = 0;
    UInt32 hash_count = 0;
    UInt32 sons_count = 0;

    /** The search is a walk over a linked structure that is much larger than the CPU cache,
      * so almost every step is a cache miss, and the steps cannot overlap, because every next address
      * is known only after the previous step. But the walks for the different positions are independent.
      * So while one position is being processed, the walks for the positions that are going to be searched next
      * are done in advance: they only read the links and request the data to be loaded into the cache.
      * Several such walks are in flight at any moment, and their cache misses overlap.
      * These walks do not change anything, so the results of the search are the same.
      *
      * Which positions are going to be searched: while a position is searched, these are the next ones
      * (the encoder looks at the next position before taking a match); while the inside of a match is skipped,
      * these are the positions right after the match.
      */
    static constexpr UInt32 LOOK_AHEAD = 3;
    /// It makes sense only when the data structures do not fit in the cache.
    static constexpr UInt32 LOOK_AHEAD_MIN_DICT_SIZE = 1U << 21;
    static constexpr UInt32 LOOK_AHEAD_MIN_PROCESSED = 1U << 19;
    /// And when the walks are long: otherwise the overhead is larger than the gain.
    static constexpr UInt32 LOOK_AHEAD_MIN_DEPTH = 16;
    /// The number of the steps of every walk per one skipped position.
    static constexpr UInt32 LOOK_AHEAD_STEPS_PER_SKIP = 4;

    struct Walker
    {
        /// The position that the walk is for.
        UInt32 pos = 0;
        /// The next element to visit.
        UInt32 cur_match = 0;
        /// Zero if the walk is finished.
        UInt32 depth_left = 0;
    };

    Walker walkers[LOOK_AHEAD];
    bool look_ahead_possible = false;
};

}
