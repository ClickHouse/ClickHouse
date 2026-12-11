// misa77 - A codec optimized for decompression throughput
// SPDX-License-Identifier: MIT
// Copyright (c) 2026 Shreyas Ghildiyal <nonadhocproblems@gmail.com>
//
// Changed for ClickHouse: `compressor_zoo/light_swift_cimpl.h` of misa77 0.9.0, for the light2 format
// (see light2_format.h).

#pragma once

#include "light2_emit.h"
#include "light2_format.h"
#include "misa77/misa77.h"
#include "util.h"

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <vector>

namespace misa77
{
    namespace light2_swift_detail
    {
        using namespace light2;

        constexpr uint32_t hash_top = 16;
        constexpr uint32_t hash_siz = 1 << hash_top;
        constexpr uint32_t hash_mul = 2654435761;

        // Hash 4 bytes to an integer in `[0, 1 << hash_top)` (for the fallback table).
        [[gnu::always_inline]]
        inline uint32_t hash4(const uint32_t val)
        {
            return (val * hash_mul) >> (32 - hash_top);
        }

        constexpr uint64_t hash6_mul = 0x9E3779B185EBCA87; // 2^64 / phi

        // Hash the low 6 bytes of an 8-byte load (for the primary table)
        [[gnu::always_inline]]
        inline uint32_t hash6(const uint64_t val)
        {
            constexpr uint64_t mask = (uint64_t(1) << 48) - 1;
            return uint32_t(((val & mask) * hash6_mul) >> (64 - hash_top));
        }

        // A match must save enough bytes to pay for its token
        constexpr uint64_t accept_len = 7;
        static_assert(accept_len >= min_match_len);

        // We ideally want to keep literal length `<= fire_at`
        constexpr uint64_t fire_at = 6;

        // When you've gone `p` hashtab searches without a match, advance the pointer by `p >>
        // skip_shift`
        constexpr uint64_t skip_shift = 6;

        // After a long match, the positions inside it are not inserted into the hashtable, except the last
        // `insert_keep` ones.
        constexpr uint64_t insert_skip = 256;
        constexpr uint64_t insert_keep = 128;
        static_assert(insert_keep < insert_skip);

        // Regime counter: an adaptive value in `[0, regime_cap]`
        // Runs with literal length in `[7, 32]` have a vote of `+2`, others `-1`
        inline constexpr int64_t regime_cap = 64;
        inline constexpr int64_t regime_threshold = 32;

    } // namespace light2_swift_detail

    // Returns number of bytes written to `dst`, and 0 on failure.
    // `isa_lib` is ISA-dependent.
    template <class isa_lib>
    uint64_t
    light2_swift_cimpl(const uint8_t* __restrict src, uint64_t src_size, uint8_t* __restrict dst, uint64_t dst_cap)
    {
        using namespace light2;
        using namespace light2_swift_detail;
        using namespace light2_emit_detail;

        if (compressed_size_bound(src_size) > dst_cap or src_size > max_input_size)
            return 0;

        // Left pointer in the destination buffer (metadata and control bytes)
        uint64_t dlpos = 0;

        // Right pointer in the destination buffer (literal bytes)
        // We've written to `[drpos, dst_cap)` at any given point of time
        uint64_t drpos = dst_cap;

        storeu8(dst, src_size | (uint64_t(flags) << flags_shift));
        dlpos += 8;

        // Small source
        if (src_size <= small_lim)
        {
            if (src_size != 0)
                memcpy(dst + dlpos, src, src_size);
            dlpos += src_size;
            return dlpos;
        }

        dlpos += 8;
        ext_stream ext(src_size);

        // Ensure that the last `literal_suffix` bytes will be literals
        uint64_t match_end_limit = (src_size < literal_suffix ? 0 : src_size - literal_suffix);

        // Beginning of the pending literal window
        uint64_t lit = 0;

        // `[lit, pos]` corresponds to the new range from the src buffer we're going to be
        // turning into a lit + match pair
        uint64_t pos = 0;

        // `[0, hpos)` represents the range we've written into the hashtables
        uint64_t hpos = 0;

        uint64_t miss_run = 0;

        // Two single-slot tables. `hashtab6` is for match quality, `hashtab4` exists to
        // prevent too long literal lengths.
        std::vector<uint16_t> hashtab6(hash_siz);
        std::vector<uint16_t> hashtab4(hash_siz);

        // Last remembered match
        uint64_t cand_pos = 0, cand_len = 0, cand_lst = 0;

        // Adaptive variable that reflects values of lit_len we've been getting for recent sequences
        int64_t regime = 0;

        // A probe compares a vector
        while (pos + vector_width <= match_end_limit)
        {
            // Reduce branch misses, `batch = 8` performs well empirically
            constexpr uint64_t batch = 8;
            if (pos > hpos + hashtab_lag + insert_skip) [[unlikely]]
                hpos = pos - hashtab_lag - insert_keep;
            while (pos >= hpos + hashtab_lag + batch) [[unlikely]]
            {
#pragma GCC unroll batch
                for (uint64_t i = 0; i < batch; i++)
                {
                    hashtab6[hash6(loadu8(src + hpos + i))] = uint16_t(hpos + i);

                    // The fallback table only needs recency, so half density suffices
                    if ((hpos + i) % 2 == 0)
                        hashtab4[hash4(loadu4(src + hpos + i))] = uint16_t(hpos + i);
                }
                hpos += batch;
            }

            uint64_t lst = 0;
            uint64_t match_len = 0;

            const uint64_t v8 = loadu8(src + pos);
            if (near_probe(src, pos, v8)) [[unlikely]]
            {
                // A run of a short value: the distance that the hashtable cannot give
                lst = pos - min_dis;
                match_len = 16 + count_equal(src + pos + 16, src + lst + 16, match_end_limit - pos - 16);
            }
            else if (pos > hashtab_lag) [[likely]]
            {
                // A cheap filter here is that `lcp >= min_match_len` iff the first 4 bytes agree
                const uint32_t val4 = loadu4(src + pos);
                uint16_t d = uint16_t(pos - hashtab6[hash6(v8)] - hashtab_lag - 1);

                // Guaranteed to lie within `[pos - 2^16 - hashtab_lag, pos - hashtab_lag)`
                uint64_t ilst = (pos - hashtab_lag - 1 - d);
                bool hit = (loadu4(src + ilst) == val4 and d <= finder_max_field);

                // Only look at the fallback table when the remembered-candidate slot is empty
                if (!hit and cand_len == 0)
                {
                    uint16_t d4 = uint16_t(pos - hashtab4[hash4(val4)] - hashtab_lag - 1);
                    ilst = (pos - hashtab_lag - 1 - d4);
                    hit = (loadu4(src + ilst) == val4 and d4 <= finder_max_field);
                }

                if (hit)
                {
                    typename isa_lib::vec reg = isa_lib::loadvec(src + pos);
                    typename isa_lib::vec ireg = isa_lib::loadvec(src + ilst);
                    lst = ilst;
                    match_len = isa_lib::lcp(reg, ireg);

                    // A match of the full vector may go on
                    if (match_len == vector_width)
                        match_len += count_equal(
                            src + pos + match_len, src + lst + match_len, match_end_limit - (pos + match_len));
                }
            }

            // We've inserted stuff into the hashtables assuming this value of `pos`, so we cannot
            // probe them for any starting position behind this one going forward. This is
            // important as `pos` is regressed ahead.
            uint64_t pos_safe_bound = pos;

            bool accept = (match_len >= accept_len);

            uint64_t pend = pos - lit;
            bool fire = (regime >= regime_threshold ? pend >= fire_at : pend == fire_at);

            // We don't have an ideal match
            if (!accept)
            {
                if (fire)
                {
                    // Prefer the one ending later between this position and the last remembered one
                    if (cand_len != 0 and (match_len < min_match_len or cand_pos + cand_len >= pos + match_len))
                    {
                        pos = cand_pos;
                        lst = cand_lst;
                        match_len = cand_len;
                    }

                    // Note that if `accept` becomes false here, pos isn't pushed back by the above
                    // branch
                    accept = (match_len >= min_match_len);
                }
                else if (match_len >= min_match_len and (cand_len == 0 or pos + match_len >= cand_pos + cand_len))
                {
                    // This position becomes the new candidate
                    cand_pos = pos;
                    cand_len = match_len;
                    cand_lst = lst;
                }
            }

            if (accept)
            {
                // Extend the match backwards (note that `dis` in `(hashtab_lag, 2^16 +
                // hashtab_lag]` holds).
                // Extending `pos` backwards here is safe because we're not looking into the
                // hashtables.
                while (pos > lit and lst > 0 and src[pos - 1] == src[lst - 1])
                {
                    --pos;
                    --lst;
                    ++match_len;
                }

                // `src[lit, pos)` are the literals
                uint64_t lit_len = pos - lit;

                // regime vote
                regime += (7 <= lit_len and lit_len <= 32 ? 2 : -1);
                regime = std::clamp<int64_t>(regime, 0, regime_cap);

                match_len = emit_match(dst, dlpos, ext, lit_len, match_len, pos - lst, long_from);

                // Literal bytes
                if (lit < pos)
                {
                    uint64_t lit_cnt = pos - lit;
                    drpos -= lit_cnt;

                    // Fixed 16-byte copy ending at the old drpos.
                    // The fire rule keeps runs short so the branch is predictable.
                    if (lit_cnt <= 16) [[likely]]
                        memcpy(dst + drpos + lit_cnt - 16, src + lit + lit_cnt - 16, 16);
                    else
                        memcpy(dst + drpos, src + lit, lit_cnt);
                }

                pos += match_len;
                lit = pos;
                pos = std::max(pos, pos_safe_bound);
                cand_len = 0;
                miss_run = 0;
            }
            else
            {
                pos += 1 + (miss_run >> skip_shift);
                ++miss_run;
            }
        }

        return finish_block(src, src_size, dst, dst_cap, dlpos, drpos, ext, lit);
    }

} // namespace misa77
