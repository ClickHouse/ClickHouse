// misa77 - A codec optimized for decompression throughput
// SPDX-License-Identifier: MIT
// Copyright (c) 2026 Shreyas Ghildiyal <nonadhocproblems@gmail.com>
//
// Changed for ClickHouse: a part of the light2 format (see light2_format.h).

#pragma once

#include "light2_format.h"
#include "util.h"

#include <algorithm>
#include <cstdint>
#include <cstring>

namespace misa77
{
    namespace light2_dec_detail
    {
        using namespace light2;

        // Copies 32 bytes from `out - dis` to `out`. `dis >= min_dis`, so each half is a copy without overlap,
        // but the second half may read what the first one has written.
        [[gnu::always_inline]]
        inline void match32(uint8_t* out, uint64_t dis)
        {
            static_assert(min_dis >= vector_width / 2);
            const uint8_t* from = out - dis;
            memcpy(out, from, vector_width / 2);
            memcpy(out + vector_width / 2, from + vector_width / 2, vector_width / 2);
        }

        // The same for a sequence of the fast loop: `field` is the distance as it is in the control record.
        [[gnu::always_inline]]
        inline void match32_field(uint8_t* out, uint64_t field)
        {
            // The constant part of the distance goes into the addresses of the loads
            const uint8_t* from = out - field;
            memcpy(out, from - min_dis, vector_width / 2);
            memcpy(out + vector_width / 2, from - min_dis + vector_width / 2, vector_width / 2);
        }

        // Copies a long match: `len` bytes from `out - dis` to `out`, `dis >= min_dis`, `len >= long_min_match_len`.
        // May write up to `long_copy_slack` bytes past `out + len`.
        //
        // The first three vectors are copied unconditionally, so a match of up to three vectors has no branch
        // that depends on its length or its distance.
        inline constexpr uint64_t long_unconditional = 3 * vector_width;
        inline constexpr uint64_t long_copy_slack = long_unconditional - long_min_match_len;
        static_assert(long_copy_slack <= literal_suffix);

        template <class isa_lib>
        [[gnu::always_inline]]
        inline void match_long(uint8_t* out, uint64_t dis, uint64_t len)
        {
            // The first vector in halves, which is right for every distance
            match32(out, dis);

            // If the distance is less than a vector, the bytes repeat with twice the distance as well, and a copy
            // of a whole vector from that far does not overlap what it writes
            const uint64_t far = dis < vector_width ? 2 * dis : dis;
            isa_lib::copy32(out + vector_width, out + vector_width - far);
            isa_lib::copy32(out + 2 * vector_width, out + 2 * vector_width - far);

            if (len > long_unconditional) [[unlikely]]
            {
                uint8_t* const end = out + len;
                uint8_t* pos = out + long_unconditional;
                if (dis == vector_width / 2)
                {
                    // A run of a short value: the same half of a vector again and again, with no loads in between
                    uint8_t pattern[vector_width / 2];
                    memcpy(pattern, pos - dis, sizeof(pattern));
                    do
                    {
                        memcpy(pos, pattern, sizeof(pattern));
                        memcpy(pos + sizeof(pattern), pattern, sizeof(pattern));
                        pos += vector_width;
                    } while (pos < end);
                }
                else
                {
                    // A copy from less than two vectors behind reads what the copy before it has just written,
                    // and waits for it. The bytes repeat with every multiple of the distance, and after three
                    // vectors the source can be twice as far: `pos - 2 * far >= out - dis`, where the repeated
                    // bytes begin, holds for every `far` below two vectors.
                    static_assert(long_unconditional >= 3 * vector_width);
                    const uint64_t source_dis = far < 2 * vector_width ? 2 * far : far;
                    do
                    {
                        isa_lib::copy32(pos, pos - source_dis);
                        pos += vector_width;
                    } while (pos < end);
                }
            }
        }

        // The positions in the three streams of the source and in the output.
        struct cursor
        {
            const uint8_t* control;
            const uint8_t* literals;
            const uint8_t* ext;
            uint8_t* out;
        };

        // Any sequence, with all the checks. It is not inlined, and takes a copy of the cursor, so that the cursor
        // of the loop of the groups stays in registers.
        template <class isa_lib>
        [[gnu::noinline]]
        bool checked_step(cursor& c, uint8_t* const dst, uint8_t* const out_limit, const uint8_t* const ext_bottom)
        {
            const uint8_t* control = c.control;
            const uint8_t* literals = c.literals;
            const uint8_t* ext = c.ext;
            uint8_t* out = c.out;

            // A group of an invalid stream may have gone past the limit of the output
            if (uint64_t(literals - control) < control_size or out > out_limit) [[unlikely]]
                return false;

            const uint8_t token = control[0];
            const uint64_t dis = uint64_t(loadu2(control + 1)) + min_dis;
            uint64_t match_len = token & uint8_t(0x1F);
            control += control_size;

            uint64_t lit_len = token >> 5;
            if (lit_len == lit_lim)
            {
                if (ext <= ext_bottom) [[unlikely]]
                    return false;
                --ext;
                lit_len = *ext;
                if (lit_len == 255)
                {
                    while (true)
                    {
                        if (ext <= ext_bottom) [[unlikely]]
                            return false;
                        --ext;
                        const uint64_t add = *ext;
                        lit_len += add;
                        if (add != 255)
                            break;
                    }
                }
            }

            if (match_len == 0)
            {
                if (ext <= ext_bottom) [[unlikely]]
                    return false;
                --ext;
                uint64_t add = *ext;
                if (add == 255)
                {
                    if (uint64_t(ext - ext_bottom) < 3) [[unlikely]]
                        return false;
                    add += uint64_t(ext[-1]) | (uint64_t(ext[-2]) << 8) | (uint64_t(ext[-3]) << 16);
                    ext -= 3;
                }
                match_len = long_min_match_len + add;
            }

            if (lit_len > uint64_t(literals - control)) [[unlikely]]
                return false;
            if (lit_len + match_len > uint64_t(out_limit - out)) [[unlikely]]
                return false;

            literals -= lit_len;
            if (lit_len <= vector_width) [[likely]]
                isa_lib::copy32(out, literals);
            else
                memcpy(out, literals, lit_len);
            out += lit_len;

            if (dis > uint64_t(out - dst)) [[unlikely]]
                return false;

            if (match_len <= max_match_len)
                match32(out, dis);
            else
                match_long<isa_lib>(out, dis, match_len);
            out += match_len;

            c.control = control;
            c.literals = literals;
            c.ext = ext;
            c.out = out;
            return true;
        }
    } // namespace light2_dec_detail

    // Returns number of bytes written to `dst`, and 0 on failure.
    // `isa_lib` is ISA-dependent.
    template <class isa_lib>
    uint64_t
    light2_safe_dimpl(const uint8_t* __restrict src, uint64_t src_size, uint8_t* __restrict dst, uint64_t dst_cap)
    {
        using namespace light2;
        using namespace light2_dec_detail;

        // Header fields must exist
        if (src_size < header_size) [[unlikely]]
            return 0;

        const uint64_t header = loadu8(src);
        if ((header >> flags_shift) != flags) [[unlikely]]
            return 0;

        const uint64_t original_size = header & size_mask;

        if (dst_cap < original_size)
            return 0;

        // Small source
        if (original_size <= small_lim)
        {
            // Must not over-read here
            if (src_size < header_size + original_size) [[unlikely]]
                return 0;
            if (original_size > 0)
                memcpy(dst, src + header_size, original_size);
            return original_size;
        }

        // Extra headers for non-small source
        if (src_size < streams_pos) [[unlikely]]
            return 0;

        const uint64_t literal_suffix_cnt = loadu4(src + header_size);
        const uint32_t ext_field = loadu4(src + header_size + 4);
        const uint64_t ext_size = ext_field & ext_size_mask;
        const bool dense = (ext_field & ext_dense_flag) != 0;

        // The raw suffix must fit in both buffers (for our unconditional over-reads and writes to
        // be safe), and must be >= literal_suffix
        if (literal_suffix_cnt < literal_suffix or literal_suffix_cnt > src_size - streams_pos or
            literal_suffix_cnt > original_size) [[unlikely]]
            return 0;
        if (ext_size > src_size - streams_pos - literal_suffix_cnt) [[unlikely]]
            return 0;

        // The extensions are below the raw suffix, the literals are below the extensions, and both are read from
        // the end. The control records are read from the start until they meet the literals.
        const uint8_t* const ext_bottom = src + src_size - literal_suffix_cnt - ext_size;
        const uint8_t* ext = ext_bottom + ext_size;
        const uint8_t* literals = ext_bottom;
        const uint8_t* control = src + streams_pos;
        uint8_t* out = dst;

        // The loop may produce at most this much output (we put the raw suffix after this)
        const uint64_t loop_limit = original_size - literal_suffix_cnt;
        uint8_t* const out_limit = dst + loop_limit;

        // Inside a group of sequences, nothing is checked but the distance, and the distance is checked only while
        // the output is shorter than the longest distance. A sequence of a group has at most `max_group_lit`
        // literals and a regular match, so it writes at most `max_group_out` bytes from where it starts, and
        // a group of `count` sequences that starts below `red_of(count)` writes below `out_limit + literal_suffix`.
        //
        // The groups are of `group` sequences, and of one sequence where a whole group does not fit any more:
        // near the end of the block.
        constexpr uint64_t group = 4;
        constexpr uint64_t max_group_lit = 2 * vector_width;
        constexpr uint64_t max_group_out = max_group_lit + vector_width;
        static_assert(max_group_lit <= literal_suffix);
        static_assert(max_group_out >= literal_suffix);
        auto red_of = [&](const uint64_t count) __attribute__((always_inline)) -> uint8_t*
        {
            const uint64_t slack = count * max_group_out - literal_suffix;
            return dst + (loop_limit > slack ? loop_limit - slack : uint64_t(0));
        };
        uint8_t* const red = red_of(group);
        uint8_t* const red_single = red_of(1);
        uint8_t* const prefix_end = dst + std::min<uint64_t>(max_dis, loop_limit);

        // A sequence of a group takes one control record and at most `max_group_lit` literal bytes. With this many
        // bytes per sequence between the ends of the two streams, every sequence of the group has its record, and
        // what it reads is inside the buffer even if the stream is not valid.
        //
        // A sequence of a group takes at most two extensions, and a record is three bytes, so the extensions that
        // the groups take never reach below the start of the control records, valid stream or not.
        constexpr uint64_t sequence_gap = control_size + max_group_lit;
        constexpr uint64_t group_gap = group * sequence_gap;

        // A match of the distance field `field` at `match_out` is inside the output if `match_out - field >= dst_min`
        uint8_t* const dst_min = dst + min_dis;

        // A long match of a sequence of a group, whose literals fit `max_group_lit`. False if it has to be left to
        // `checked_step`: it is very long, or it does not pass a check. `extended` tells if the sequence has
        // an extension of the literal length as well.
        auto long_step =
            [&](const uint64_t lit_len, const uint64_t extended, const uint64_t field, const bool check_dis)
                __attribute__((always_inline)) -> bool
        {
            const uint64_t add = *(ext - 1 - extended);
            const uint64_t len = long_min_match_len + add;
            uint8_t* const match_out = out + lit_len;
            if (add == 255 or lit_len + len > uint64_t(out_limit - out) or (check_dis and match_out - field < dst_min))
                [[unlikely]]
                return false;

            literals -= lit_len;
            memcpy(out, literals, max_group_lit);
            match_long<isa_lib>(match_out, field + min_dis, len);
            control += control_size;
            ext -= extended + 1;
            out = match_out + len;
            return true;
        };

        // Groups of `count` sequences that start below `limit`, until a sequence needs `checked_step`.
        // False on a distance that reaches before `dst`.
        //
        // There are two ways to read the extension of a literal length. If the extensions are rare, it is a rare
        // branch. If they are frequent (`dense_ext`), the branch would be mispredicted all the time, so the
        // extension is read for every sequence and selected without a branch, and only a run of literals that
        // is longer than what is copied unconditionally takes a branch. It costs a few instructions per sequence.
        //
        // The loop retires about five instructions per cycle on x86-64, so its speed is the number of instructions
        // per sequence: with 28 of them instead of 24, text was decompressed 11% slower. That is why a record is
        // read as a byte and a word, the cursor of the records moves once per group, the streams are compared once
        // per many groups, and the rare cases of the loop without `dense_ext` are two branches with nothing computed
        // before them.
        auto groups =[&](const bool check_dis, const bool dense_ext, const uint64_t count, uint8_t* const limit)
            __attribute__((always_inline)) -> bool
        {
            while (out < limit)
            {
                // A sequence of a group takes at most `sequence_gap` bytes between the ends of the two streams, so
                // this many groups have their records and their literals for sure, and the streams are not looked
                // at in between.
                uint64_t safe = uint64_t(literals - control) / (count * sequence_gap);
                if (safe == 0)
                    break;

                do
                {
#pragma GCC unroll 4
                    for (uint64_t i = 0; i < count; ++i)
                    {
                        // The records of a group are at fixed places from its first one, and `control` moves
                        // once per group. A sequence that leaves the loop sets it.
                        const uint8_t* const record = control + control_size * i;
                        const uint64_t token = record[0];
                        const uint64_t field = loadu2(record + 1);
                        const uint64_t match_len = token & 0x1F;
                        const uint64_t lit_field = token >> 5;

                        uint64_t lit_len = lit_field;
                        if (dense_ext)
                        {
                            const uint64_t extension = ext[-1];
                            const bool extended = lit_field == lit_lim;
                            lit_len = extended ? extension : lit_field;

                            // The rare cases: a long match, and a run of literals that is longer than what is
                            // copied unconditionally
                            if (match_len == 0 or lit_len > dec_literal_copy) [[unlikely]]
                            {
                                if (lit_len > max_group_lit) [[unlikely]]
                                {
                                    control = record;
                                    return true;
                                }
                                if (match_len == 0)
                                {
                                    control = record;
                                    if (!long_step(lit_len, extended, field, check_dis)) [[unlikely]]
                                        return true;

                                    // It may have been long: the limit of the output has to be looked at again
                                    break;
                                }
                                memcpy(out + dec_literal_copy, literals - lit_len + dec_literal_copy, dec_literal_copy);
                                memcpy(out + 2 * dec_literal_copy,
                                       literals - lit_len + 2 * dec_literal_copy,
                                       2 * dec_literal_copy);
                            }
                            ext -= extended;
                        }
                        else
                        {
                            // Two rare branches, each with what it needs inside, so that the sequences that take
                            // neither of them compute nothing for them
                            if (match_len == 0) [[unlikely]]
                            {
                                const bool extended = lit_field == lit_lim;
                                if (extended)
                                    lit_len = ext[-1];
                                control = record;
                                if (lit_len > max_group_lit or !long_step(lit_len, extended, field, check_dis))
                                    [[unlikely]]
                                    return true;
                                break;
                            }
                            if (lit_field == lit_lim) [[unlikely]]
                            {
                                lit_len = ext[-1];
                                if (lit_len > max_group_lit) [[unlikely]]
                                {
                                    control = record;
                                    return true;
                                }
                                --ext;
                                memcpy(out + dec_literal_copy, literals - lit_len + dec_literal_copy, dec_literal_copy);
                                memcpy(out + 2 * dec_literal_copy,
                                       literals - lit_len + 2 * dec_literal_copy,
                                       2 * dec_literal_copy);
                            }
                        }

                        // As a subtraction of integers: a pointer less a number is compiled as a negation and
                        // an addition
                        literals = reinterpret_cast<const uint8_t*>(reinterpret_cast<uintptr_t>(literals) - lit_len);
                        memcpy(out, literals, dec_literal_copy);

                        uint8_t* const match_out = out + lit_len;

                        // `dis > match_out - dst`
                        if (check_dis and match_out - field < dst_min) [[unlikely]]
                            return false;

                        match32_field(match_out, field);
                        out = match_out + match_len;

                        if (i + 1 == count)
                            control += control_size * count;
                    }
                    --safe;
                } while (safe != 0 and out < limit);
            }
            return true;
        };

        while (true)
        {
            bool ok;
            if (out < prefix_end)
            {
                uint8_t* const limit = std::min(red, prefix_end);
                ok = dense ? groups(true, true, group, limit) : groups(true, false, group, limit);
            }
            else
                ok = dense ? groups(false, true, group, red) : groups(false, false, group, red);
            if (!ok) [[unlikely]]
                return 0;

            // The end of the block, where a group of `group` sequences may not fit: one sequence at a time, so that
            // `checked_step` is left only with what does not fit even that. Otherwise it would take the sequences
            // of the last `group_gap` bytes of the source, which is a lot for a small block: a fifth of
            // the sequences of a block of 4 KiB.
            //
            // It is a single copy of the loop for every stream: with the check of the distance, which does not
            // cost much here, and with the extensions read without a branch.
            if (out >= red or uint64_t(literals - control) < group_gap)
            {
                if (!groups(true, true, 1, red_single)) [[unlikely]]
                    return 0;
            }

            if (control >= literals)
                break;

            cursor c{control, literals, ext, out};
            if (!checked_step<isa_lib>(c, dst, out_limit, ext_bottom)) [[unlikely]]
                return 0;
            control = c.control;
            literals = c.literals;
            ext = c.ext;
            out = c.out;
        }

        if (out != out_limit or ext != ext_bottom)
            return 0;

        // Literal suffix at the end
        memcpy(out, src + src_size - literal_suffix_cnt, literal_suffix_cnt);
        return loop_limit + literal_suffix_cnt;
    }
} // namespace misa77
