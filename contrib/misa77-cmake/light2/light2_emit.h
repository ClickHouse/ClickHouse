// misa77 - A codec optimized for decompression throughput
// SPDX-License-Identifier: MIT
// Copyright (c) 2026 Shreyas Ghildiyal <nonadhocproblems@gmail.com>
//
// Changed for ClickHouse: a part of the light2 format (see light2_format.h).

#pragma once

#include "light2_format.h"
#include "util.h"

#include <cstdint>
#include <cstring>
#include <memory>

namespace misa77
{
    namespace light2_emit_detail
    {
        using namespace light2;

        // The number of equal leading bytes of `a` and `b`, at most `limit`.
        // May read up to 7 bytes past `limit`.
        [[gnu::always_inline]]
        inline uint64_t count_equal(const uint8_t* a, const uint8_t* b, uint64_t limit)
        {
            uint64_t i = 0;
            while (i + 8 <= limit)
            {
                const uint64_t x = loadu8(a + i) ^ loadu8(b + i);
                if (x)
                    return i + (static_cast<uint64_t>(__builtin_ctzll(x)) >> 3);
                i += 8;
            }
            while (i < limit and a[i] == b[i])
                ++i;
            return i;
        }

        // The stream of length extensions of one compressed block. The decoder reads it from its end, so it is
        // written from the end of a buffer, and its bytes are copied into the block as they are.
        struct ext_stream
        {
            std::unique_ptr<uint8_t[]> buf;
            uint64_t cap = 0;
            uint64_t pos = 0;

            // The number of sequences with an extension of the literal length
            uint64_t extended = 0;

            explicit ext_stream(uint64_t src_size)
                : buf(new uint8_t[ext_size_bound(src_size)]), cap(ext_size_bound(src_size)), pos(cap)
            {
            }

            [[gnu::always_inline]]
            void put(uint64_t byte)
            {
                --pos;
                buf[pos] = static_cast<uint8_t>(byte);
            }

            uint64_t size() const
            {
                return cap - pos;
            }
            const uint8_t* data() const
            {
                return buf.get() + pos;
            }
        };

        // Writes one sequence: a regular match (`match_len <= max_match_len`) or a long one.
        // PRECONDITION: `min_dis <= dis <= max_dis`, `1 <= match_len <= long_max_match_len`, and `match_len` is not
        // between the two kinds.
        [[gnu::always_inline]]
        inline void
        emit_control(uint8_t* dst, uint64_t& dlpos, ext_stream& ext, uint64_t lit_len, uint64_t match_len, uint64_t dis)
        {
            const bool regular = match_len <= max_match_len;
            const uint64_t lrem = lit_len < lit_lim ? lit_len : lit_lim;
            dst[dlpos] = static_cast<uint8_t>((lrem << 5) | (regular ? match_len : 0));
            storeu2(dst + dlpos + 1, static_cast<uint16_t>(dis - min_dis));
            dlpos += control_size;

            if (lrem == lit_lim) [[unlikely]]
            {
                // The whole length if it fits a byte, so that the decoder selects it instead of adding it
                ++ext.extended;
                if (lit_len < 255)
                    ext.put(lit_len);
                else
                {
                    uint64_t n = lit_len - 255;
                    ext.put(255);
                    while (n >= 255)
                    {
                        ext.put(255);
                        n -= 255;
                    }
                    ext.put(n);
                }
            }

            if (!regular) [[unlikely]]
            {
                uint64_t e = match_len - long_min_match_len;
                if (e < 255)
                    ext.put(e);
                else
                {
                    e -= 255;
                    ext.put(255);
                    ext.put(e & 0xFF);
                    ext.put((e >> 8) & 0xFF);
                    ext.put(e >> 16);
                }
            }
        }

        // Writes a match of any length after `lit_len` literals, and returns how many bytes of the match it has
        // taken (the last 1 to 3 bytes of a chain are left to be literals).
        //
        // A match of `long_from` bytes and more is one long match. A shorter one that does not fit a regular match
        // is a chain of regular matches at the same distance: three bytes per 31 instead of one more byte, but
        // the decoder does not leave its fast loop for it.
        [[gnu::always_inline]]
        inline uint64_t emit_match(uint8_t* dst,
                                   uint64_t& dlpos,
                                   ext_stream& ext,
                                   uint64_t lit_len,
                                   uint64_t match_len,
                                   uint64_t dis,
                                   uint64_t long_from)
        {
            if (match_len <= max_match_len) [[likely]]
            {
                emit_control(dst, dlpos, ext, lit_len, match_len, dis);
                return match_len;
            }

            if (match_len >= long_from)
            {
                match_len = match_len < long_max_match_len ? match_len : long_max_match_len;
                emit_control(dst, dlpos, ext, lit_len, match_len, dis);
                return match_len;
            }

            uint64_t left = match_len;
            emit_control(dst, dlpos, ext, lit_len, max_match_len, dis);
            left -= max_match_len;
            while (left >= max_match_len)
            {
                emit_control(dst, dlpos, ext, 0, max_match_len, dis);
                left -= max_match_len;
            }
            if (left >= min_match_len)
            {
                emit_control(dst, dlpos, ext, 0, left, dis);
                left = 0;
            }
            return match_len - left;
        }

        // The end of a block: the literals that were written from the end of `dst` move next to the control
        // records, then come the extensions and the raw suffix `src[lit, src_size)`. Returns the size of the block.
        inline uint64_t finish_block(const uint8_t* src,
                                     uint64_t src_size,
                                     uint8_t* dst,
                                     uint64_t dst_cap,
                                     uint64_t dlpos,
                                     uint64_t drpos,
                                     const ext_stream& ext,
                                     uint64_t lit)
        {
            const uint64_t sequences = (dlpos - streams_pos) / control_size;

            if (drpos < dst_cap)
            {
                memmove(dst + dlpos, dst + drpos, dst_cap - drpos);
                dlpos += dst_cap - drpos;
            }

            memcpy(dst + dlpos, ext.data(), ext.size());
            dlpos += ext.size();

            // Tells the decoder which of its loops to take
            const bool dense = ext.extended * ext_dense_per > sequences;

            const uint64_t literal_suffix_cnt = src_size - lit;
            storeu4(dst + header_size, static_cast<uint32_t>(literal_suffix_cnt));
            storeu4(dst + header_size + 4, static_cast<uint32_t>(ext.size()) | (dense ? ext_dense_flag : 0));
            memcpy(dst + dlpos, src + lit, literal_suffix_cnt);
            return dlpos + literal_suffix_cnt;
        }

        // A run of a value of 1, 2, 4, 8 or 16 bytes, which columns of numbers are full of: the 16 bytes at `pos`
        // repeat the 16 bytes before them. `v8` is the 8 bytes at `pos`.
        [[gnu::always_inline]]
        inline bool near_probe(const uint8_t* src, uint64_t pos, uint64_t v8)
        {
            return pos >= min_dis and v8 == loadu8(src + pos - min_dis) and
                   loadu8(src + pos + 8) == loadu8(src + pos - min_dis + 8);
        }
    } // namespace light2_emit_detail
} // namespace misa77
