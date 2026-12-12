// misa77 - A codec optimized for decompression throughput
// SPDX-License-Identifier: MIT
// Copyright (c) 2026 Shreyas Ghildiyal <nonadhocproblems@gmail.com>
//
// Changed for ClickHouse: this is the light format of misa77 0.9.0 (`namespace light` of its `format.h`) with long
// matches, distances from 16, control records of a fixed size and a separate stream of length extensions.

#pragma once

#include "format.h"

#include <cstdint>

namespace misa77
{
    // The light2 format, used by levels in [config::min_lz_level, config::max_lz_level).
    //
    // What the light format of misa77 0.9.0 could not do, and what its streams paid for on columns of a database:
    // - A match was 32 bytes at most, so a run of equal values took three bytes per 32.
    //   Here a match of `long_min_match_len` bytes and more is one sequence.
    // - A distance was 33 bytes at least, so a run of a value of 1, 2, 4, 8 or 16 bytes was not a match at all until
    //   it was 33 bytes behind itself. Here a distance is 16 bytes at least.
    // - The lengths that did not fit the token were in the control stream, after the token, so the decoder had to
    //   branch on every such token to find the next one. Here they are in a stream of their own, and a control record
    //   is always `control_size` bytes.
    //
    // A stream: [u64 size of the data | `flags` << 56], and then
    // - if the size is `small_lim` at most: the data as it is;
    // - otherwise: [u32 size of the raw suffix][u32 size of the extensions | `ext_dense_flag`]
    //   [control records ->][<- literals][<- extensions][raw suffix]
    //
    // The control records are read from the first one. The literals and the extensions are read from their ends:
    // the first sequence takes the last bytes of both. The raw suffix is the end of the data.
    //
    // A sequence is a run of literals and a match after it. Its control record is a token and the distance of the
    // match less `min_dis` in two bytes. The token is `lll mmmmm`:
    // - `lll` is the number of literals, and `lit_lim` tells that the number is in the extensions: one byte if it is
    //   below 255, otherwise 255 and then the rest as a chain of bytes that ends with a byte below 255.
    // - `mmmmm` is the length of the match, and 0 tells that the match is long: its length less `long_min_match_len`
    //   is in the extensions, after the extension of the literals of the same sequence: one byte if it is below 255,
    //   otherwise 255 and then the rest less 255 in three bytes (low, middle, high).
    namespace light2
    {
        // The flags of the header: the upper bit, and nothing else. The formats of misa77 have their ids in the lower
        // bits, and the only id that is left is likely to be taken by the next format of the library, so the mark of
        // this format is away from them. The decoders of misa77 reject a stream with this bit.
        inline constexpr uint8_t flags = 0x80;
        static_assert((flags & format_mask) == 0 and (flags & heavy::flags_s) == 0);

        // (`raw file size <= small_lim`) => small mode, we just write the raw bytes.
        inline constexpr uint32_t small_lim = 64;

        // The control records start here.
        inline constexpr uint64_t streams_pos = header_size + 8;

        inline constexpr uint64_t control_size = 3;

        // The size of the extensions takes 31 bits. The upper bit tells that the extensions of the literal length
        // are frequent (more than one per `ext_dense_per` sequences): the decoder reads them without a branch then.
        // It is a hint: both ways of reading give the same data.
        inline constexpr uint32_t ext_size_mask = 0x7FFFFFFF;
        inline constexpr uint32_t ext_dense_flag = 0x80000000;
        inline constexpr uint64_t ext_dense_per = 12;

        // The compressors do not take more than this: the sizes of the streams are 32 bits.
        inline constexpr uint64_t max_input_size = UINT32_MAX;

        // When we find a match, we check `lookahead` positions ahead for a potentially better
        // match.
        inline constexpr uint64_t lookahead = 2;

        // The distance in bytes by which the start of the active hashtable window lags the pointer.
        // Don't set this too high, as there were a lot of matches for dis in [32, 512].
        //
        // The nearest match of the hashtables is a whole vector behind: the records of 32 bytes are frequent
        // (hashes as text, identifiers), and the decoder copies such a match in two halves that do not depend on
        // each other. With a nearer match, the second half reads what the first one has just written, and the
        // decoder waits for it: the lag of 16 made the data 0.5% smaller and the decompression 2 to 7% slower.
        inline constexpr uint64_t hashtab_lag = 31;
        static_assert(hashtab_lag + 1 >= vector_width);

        // We have exactly 2 bytes to indicate distance.
        inline constexpr uint64_t dis_lim = (uint32_t(1) << 16);
        static_assert(dis_lim - 1 <= UINT16_MAX);

        // The two distance bytes hold `dis - min_dis`, so the window is exactly [min_dis, max_dis].
        // A match is copied in halves of a vector, so a distance of half a vector is enough: it is what the runs
        // of values of 1, 2, 4, 8 and 16 bytes need.
        inline constexpr uint32_t min_dis = 16;
        inline constexpr uint32_t max_dis = uint32_t(min_dis + dis_lim - 1);
        static_assert(min_dis >= vector_width / 2);

        // The hashtables of the compressors give the distances from `finder_min_dis`...
        inline constexpr uint32_t finder_min_dis = uint32_t(hashtab_lag + 1);
        static_assert(finder_min_dis >= min_dis);
        // ... and up to `hashtab_lag + dis_lim`, which is more than the format holds.
        inline constexpr uint32_t finder_max_field = max_dis - finder_min_dis;

        inline constexpr uint32_t min_match_len = 4;

        // `min_match_len >= 4` is needed for the compression bound to hold.
        static_assert(min_match_len >= 4);

        // The match field of a regular sequence holds the length, and 0 is taken by the long matches.
        inline constexpr uint32_t max_match_len = 31;

        // One copy of a vector should deal with the entire match.
        static_assert(max_match_len <= vector_width);
        static_assert(max_match_len < (uint32_t(1) << 5));

        inline constexpr uint64_t long_min_match_len = 33;
        inline constexpr uint64_t long_max_match_len = long_min_match_len + 255 + ((uint64_t(1) << 24) - 1);

        // The compressors write a match as a long one from this length, and as a chain of regular ones below it:
        // three bytes per 31 instead of one more byte, but the decoder does not leave its fast loop for a chain.
        inline constexpr uint64_t long_from = 65;
        static_assert(long_from >= long_min_match_len);

        inline constexpr uint64_t lit_lim = 7;
        static_assert(lit_lim == (uint64_t(1) << 3) - 1);

        // Lowerbound for the number of literals in the final raw suffix.
        // This MUST be >= `2 * vector_width` because:
        // 1. During decompression, we perform unconditional writes in the destination
        // buffer, and we're using this suffix as padding that we can safely overwrite!!!
        // 2. During decompression, we perform unconditional reads from the source buffer, and this
        // literal suffix acts as padding that we can safely "over-read" into!!!
        inline constexpr uint32_t literal_suffix = 64;
        static_assert(literal_suffix >= 2 * vector_width);

        // Need enough source bytes to be able to guarantee that we can produce the appropriate raw
        // literal suffix.
        static_assert(literal_suffix <= small_lim + 1);

        // Unconditionally copied number of literal bytes in decompressor.
        inline constexpr uint64_t dec_literal_copy = 16;
        static_assert(literal_suffix >= dec_literal_copy);

        // The headers, then `n` bytes with one extension byte per 255 at most, then what the compressors need
        // between the streams while they write them from both ends of the buffer.
        constexpr uint64_t compressed_size_bound(uint64_t n)
        {
            return streams_pos + n + n / 255 + 24;
        }

        // An extension is written for a run of 7 literals and more (one byte, and one more per 255 literals), and
        // for a long match (four bytes at most for 33 bytes and more).
        constexpr uint64_t ext_size_bound(uint64_t n)
        {
            return n / 7 + 16;
        }
    } // namespace light2
} // namespace misa77
