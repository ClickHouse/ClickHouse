#include <IO/LZMA/Filters.h>

#include <base/defines.h>
#include <base/unaligned.h>

#include <algorithm>
#include <bit>
#include <cstring>

#if defined(__SSE2__)
#    include <emmintrin.h>
#elif defined(__aarch64__) && defined(__ARM_NEON)
#    include <arm_neon.h>
#endif


namespace DB::LZMA
{

namespace
{

/// Finds the first byte that is 0xE8 or 0xE9: the opcodes of the relative CALL and JMP in x86.
ALWAYS_INLINE inline const UInt8 * findCallOrJump(const UInt8 * pos, const UInt8 * end)
{
#if defined(__SSE2__)
    const __m128i mask = _mm_set1_epi8(static_cast<char>(0xFE));
    const __m128i opcode = _mm_set1_epi8(static_cast<char>(0xE8));
    while (pos + 16 <= end)
    {
        __m128i bytes = _mm_loadu_si128(reinterpret_cast<const __m128i *>(pos));
        UInt32 found = static_cast<UInt32>(_mm_movemask_epi8(_mm_cmpeq_epi8(_mm_and_si128(bytes, mask), opcode)));
        if (found)
            return pos + std::countr_zero(found);
        pos += 16;
    }
#elif defined(__aarch64__) && defined(__ARM_NEON)
    const uint8x16_t mask = vdupq_n_u8(0xFE);
    const uint8x16_t opcode = vdupq_n_u8(0xE8);
    while (pos + 16 <= end)
    {
        uint8x16_t bytes = vld1q_u8(reinterpret_cast<const uint8_t *>(pos));
        uint8x16_t equal = vceqq_u8(vandq_u8(bytes, mask), opcode);
        /// Four bits for every byte.
        UInt64 found = vget_lane_u64(vreinterpret_u64_u8(vshrn_n_u16(vreinterpretq_u16_u8(equal), 4)), 0);
        if (found)
            return pos + (std::countr_zero(found) >> 2);
        pos += 16;
    }
#endif
    while (pos < end && (*pos & 0xFE) != 0xE8)
        ++pos;
    return pos;
}

ALWAYS_INLINE inline bool isX86MostSignificantByte(UInt8 byte)
{
    return byte == 0 || byte == 0xFF;
}

size_t filterX86(UInt32 & prev_mask_ref, UInt32 & prev_pos_ref, UInt32 now_pos, bool is_encoder, UInt8 * buffer, size_t size)
{
    static constexpr UInt32 mask_to_bit_number[5] = {0, 1, 2, 2, 3};

    UInt32 prev_mask = prev_mask_ref;
    UInt32 prev_pos = prev_pos_ref;

    if (size < 5)
        return 0;

    if (now_pos - prev_pos > 5)
        prev_pos = now_pos - 5;

    const size_t limit = size - 5;
    size_t buffer_pos = 0;

    while (buffer_pos <= limit)
    {
        /// Everything that is not an opcode is skipped and does not change the state.
        buffer_pos = static_cast<size_t>(findCallOrJump(buffer + buffer_pos, buffer + limit + 1) - buffer);
        if (buffer_pos > limit)
            break;

        const UInt32 offset = now_pos + static_cast<UInt32>(buffer_pos) - prev_pos;
        prev_pos = now_pos + static_cast<UInt32>(buffer_pos);

        if (offset > 5)
        {
            prev_mask = 0;
        }
        else
        {
            for (UInt32 i = 0; i < offset; ++i)
            {
                prev_mask &= 0x77;
                prev_mask <<= 1;
            }
        }

        UInt8 b = buffer[buffer_pos + 4];

        if (isX86MostSignificantByte(b) && (prev_mask >> 1) <= 4 && (prev_mask >> 1) != 3)
        {
            UInt32 src = (static_cast<UInt32>(b) << 24) | (static_cast<UInt32>(buffer[buffer_pos + 3]) << 16)
                | (static_cast<UInt32>(buffer[buffer_pos + 2]) << 8) | buffer[buffer_pos + 1];

            UInt32 dest = 0;
            while (true)
            {
                if (is_encoder)
                    dest = src + (now_pos + static_cast<UInt32>(buffer_pos) + 5);
                else
                    dest = src - (now_pos + static_cast<UInt32>(buffer_pos) + 5);

                if (prev_mask == 0)
                    break;

                const UInt32 i = mask_to_bit_number[prev_mask >> 1];
                b = static_cast<UInt8>(dest >> (24 - i * 8));
                if (!isX86MostSignificantByte(b))
                    break;

                src = dest ^ ((1U << (32 - i * 8)) - 1);
            }

            buffer[buffer_pos + 4] = static_cast<UInt8>(~(((dest >> 24) & 1) - 1));
            buffer[buffer_pos + 3] = static_cast<UInt8>(dest >> 16);
            buffer[buffer_pos + 2] = static_cast<UInt8>(dest >> 8);
            buffer[buffer_pos + 1] = static_cast<UInt8>(dest);
            buffer_pos += 5;
            prev_mask = 0;
        }
        else
        {
            ++buffer_pos;
            prev_mask |= 1;
            if (isX86MostSignificantByte(b))
                prev_mask |= 0x10;
        }
    }

    prev_mask_ref = prev_mask;
    prev_pos_ref = prev_pos;
    return buffer_pos;
}

size_t filterARM(UInt32 now_pos, bool is_encoder, UInt8 * buffer, size_t size)
{
    size &= ~static_cast<size_t>(3);
    size_t i = 0;
    for (i = 0; i < size; i += 4)
    {
        /// The BL instruction.
        if (buffer[i + 3] == 0xEB)
        {
            UInt32 src = (static_cast<UInt32>(buffer[i + 2]) << 16) | (static_cast<UInt32>(buffer[i + 1]) << 8) | buffer[i];
            src <<= 2;

            UInt32 dest = 0;
            if (is_encoder)
                dest = now_pos + static_cast<UInt32>(i) + 8 + src;
            else
                dest = src - (now_pos + static_cast<UInt32>(i) + 8);

            dest >>= 2;
            buffer[i + 2] = static_cast<UInt8>(dest >> 16);
            buffer[i + 1] = static_cast<UInt8>(dest >> 8);
            buffer[i] = static_cast<UInt8>(dest);
        }
    }
    return i;
}

size_t filterARMThumb(UInt32 now_pos, bool is_encoder, UInt8 * buffer, size_t size)
{
    if (size < 4)
        return 0;

    size -= 4;
    size_t i = 0;
    for (i = 0; i <= size; i += 2)
    {
        if ((buffer[i + 1] & 0xF8) == 0xF0 && (buffer[i + 3] & 0xF8) == 0xF8)
        {
            UInt32 src = ((static_cast<UInt32>(buffer[i + 1]) & 7) << 19) | (static_cast<UInt32>(buffer[i]) << 11)
                | ((static_cast<UInt32>(buffer[i + 3]) & 7) << 8) | buffer[i + 2];
            src <<= 1;

            UInt32 dest = 0;
            if (is_encoder)
                dest = now_pos + static_cast<UInt32>(i) + 4 + src;
            else
                dest = src - (now_pos + static_cast<UInt32>(i) + 4);

            dest >>= 1;
            buffer[i + 1] = static_cast<UInt8>(0xF0 | ((dest >> 19) & 0x7));
            buffer[i] = static_cast<UInt8>(dest >> 11);
            buffer[i + 3] = static_cast<UInt8>(0xF8 | ((dest >> 8) & 0x7));
            buffer[i + 2] = static_cast<UInt8>(dest);
            i += 2;
        }
    }
    return i;
}

size_t filterARM64(UInt32 now_pos, bool is_encoder, UInt8 * buffer, size_t size)
{
    size &= ~static_cast<size_t>(3);
    size_t i = 0;
    for (i = 0; i < size; i += 4)
    {
        UInt32 pc = now_pos + static_cast<UInt32>(i);
        UInt32 instr = unalignedLoadLittleEndian<UInt32>(buffer + i);

        if ((instr >> 26) == 0x25)
        {
            /// BL: the 26-bit offset in instructions.
            const UInt32 src = instr;
            instr = 0x94000000;

            pc >>= 2;
            if (!is_encoder)
                pc = 0U - pc;

            instr |= (src + pc) & 0x03FFFFFF;
            unalignedStoreLittleEndian<UInt32>(buffer + i, instr);
        }
        else if ((instr & 0x9F000000) == 0x90000000)
        {
            /// ADRP: the 21-bit offset in pages. Only the offsets within +-512 MiB are converted.
            const UInt32 src = ((instr >> 29) & 3) | ((instr >> 3) & 0x001FFFFC);
            if ((src + 0x00020000) & 0x001C0000)
                continue;

            instr &= 0x9000001F;

            pc >>= 12;
            if (!is_encoder)
                pc = 0U - pc;

            const UInt32 dest = src + pc;
            instr |= (dest & 3) << 29;
            instr |= (dest & 0x0003FFFC) << 3;
            instr |= (0U - (dest & 0x00020000)) & 0x00E00000;
            unalignedStoreLittleEndian<UInt32>(buffer + i, instr);
        }
    }
    return i;
}

size_t filterPowerPC(UInt32 now_pos, bool is_encoder, UInt8 * buffer, size_t size)
{
    size &= ~static_cast<size_t>(3);
    size_t i = 0;
    for (i = 0; i < size; i += 4)
    {
        /// The branch with the link: the opcode is 18, AA is 0, LK is 1.
        if ((buffer[i] >> 2) == 0x12 && (buffer[i + 3] & 3) == 1)
        {
            const UInt32 src = ((static_cast<UInt32>(buffer[i]) & 3) << 24) | (static_cast<UInt32>(buffer[i + 1]) << 16)
                | (static_cast<UInt32>(buffer[i + 2]) << 8) | (static_cast<UInt32>(buffer[i + 3]) & ~3U);

            UInt32 dest = 0;
            if (is_encoder)
                dest = now_pos + static_cast<UInt32>(i) + src;
            else
                dest = src - (now_pos + static_cast<UInt32>(i));

            buffer[i] = static_cast<UInt8>(0x48 | ((dest >> 24) & 0x03));
            buffer[i + 1] = static_cast<UInt8>(dest >> 16);
            buffer[i + 2] = static_cast<UInt8>(dest >> 8);
            buffer[i + 3] &= 0x03;
            buffer[i + 3] |= static_cast<UInt8>(dest);
        }
    }
    return i;
}

size_t filterIA64(UInt32 now_pos, bool is_encoder, UInt8 * buffer, size_t size)
{
    static constexpr UInt32 branch_table[32] = {
        0, 0, 0, 0, 0, 0, 0, 0,
        0, 0, 0, 0, 0, 0, 0, 0,
        4, 4, 6, 6, 0, 0, 7, 7,
        4, 4, 0, 0, 4, 4, 0, 0};

    size &= ~static_cast<size_t>(15);
    size_t i = 0;
    for (i = 0; i < size; i += 16)
    {
        const UInt32 instr_template = buffer[i] & 0x1F;
        const UInt32 mask = branch_table[instr_template];
        UInt32 bit_pos = 5;

        for (size_t slot = 0; slot < 3; ++slot, bit_pos += 41)
        {
            if (((mask >> slot) & 1) == 0)
                continue;

            const size_t byte_pos = bit_pos >> 3;
            const UInt32 bit_res = bit_pos & 0x7;
            UInt64 instruction = 0;

            for (size_t j = 0; j < 6; ++j)
                instruction += static_cast<UInt64>(buffer[i + j + byte_pos]) << (8 * j);

            UInt64 inst_norm = instruction >> bit_res;

            if (((inst_norm >> 37) & 0xF) == 0x5 && ((inst_norm >> 9) & 0x7) == 0)
            {
                UInt32 src = static_cast<UInt32>((inst_norm >> 13) & 0xFFFFF);
                src |= static_cast<UInt32>((inst_norm >> 36) & 1) << 20;
                src <<= 4;

                UInt32 dest = 0;
                if (is_encoder)
                    dest = now_pos + static_cast<UInt32>(i) + src;
                else
                    dest = src - (now_pos + static_cast<UInt32>(i));

                dest >>= 4;

                inst_norm &= ~(static_cast<UInt64>(0x8FFFFF) << 13);
                inst_norm |= static_cast<UInt64>(dest & 0xFFFFF) << 13;
                inst_norm |= static_cast<UInt64>(dest & 0x100000) << (36 - 20);

                instruction &= (1U << bit_res) - 1;
                instruction |= inst_norm << bit_res;

                for (size_t j = 0; j < 6; ++j)
                    buffer[i + j + byte_pos] = static_cast<UInt8>(instruction >> (8 * j));
            }
        }
    }
    return i;
}

size_t filterSPARC(UInt32 now_pos, bool is_encoder, UInt8 * buffer, size_t size)
{
    size &= ~static_cast<size_t>(3);
    size_t i = 0;
    for (i = 0; i < size; i += 4)
    {
        /// The CALL instruction with a small displacement.
        if ((buffer[i] == 0x40 && (buffer[i + 1] & 0xC0) == 0x00) || (buffer[i] == 0x7F && (buffer[i + 1] & 0xC0) == 0xC0))
        {
            UInt32 src = unalignedLoadBigEndian<UInt32>(buffer + i);
            src <<= 2;

            UInt32 dest = 0;
            if (is_encoder)
                dest = now_pos + static_cast<UInt32>(i) + src;
            else
                dest = src - (now_pos + static_cast<UInt32>(i));

            dest >>= 2;
            dest = (((0 - ((dest >> 22) & 1)) << 22) & 0x3FFFFFFF) | (dest & 0x3FFFFF) | 0x40000000;
            unalignedStoreBigEndian<UInt32>(buffer + i, dest);
        }
    }
    return i;
}

/// The conditions to skip an AUIPC instruction, see the description of the RISC-V filter in XZ Utils.
ALWAYS_INLINE inline bool isNotAUIPCPair(UInt32 auipc, UInt32 inst2)
{
    return (((auipc << 8) ^ (inst2 - 3)) & 0xF8003) != 0;
}

ALWAYS_INLINE inline bool isNotSpecialAUIPC(UInt32 auipc, UInt32 inst2_rs1)
{
    return static_cast<UInt32>((auipc - 0x3117) << 18) >= (inst2_rs1 & 0x1D);
}

size_t filterRISCVEncode(UInt32 now_pos, UInt8 * buffer, size_t size)
{
    if (size < 8)
        return 0;

    size -= 8;
    size_t i = 0;
    for (i = 0; i <= size; i += 2)
    {
        UInt32 inst = buffer[i];

        if (inst == 0xEF)
        {
            /// JAL with the return address in ra or t0.
            const UInt32 b1 = buffer[i + 1];
            if ((b1 & 0x0D) != 0)
                continue;

            const UInt32 b2 = buffer[i + 2];
            const UInt32 b3 = buffer[i + 3];
            const UInt32 pc = now_pos + static_cast<UInt32>(i);

            UInt32 addr = ((b1 & 0xF0) << 8) | ((b2 & 0x0F) << 16) | ((b2 & 0x10) << 7) | ((b2 & 0xE0) >> 4) | ((b3 & 0x7F) << 4)
                | ((b3 & 0x80) << 13);
            addr += pc;

            buffer[i + 1] = static_cast<UInt8>((b1 & 0x0F) | ((addr >> 13) & 0xF0));
            buffer[i + 2] = static_cast<UInt8>(addr >> 9);
            buffer[i + 3] = static_cast<UInt8>(addr >> 1);

            i += 4 - 2;
        }
        else if ((inst & 0x7F) == 0x17)
        {
            /// AUIPC, usually followed by an instruction that uses its result.
            inst |= static_cast<UInt32>(buffer[i + 1]) << 8;
            inst |= static_cast<UInt32>(buffer[i + 2]) << 16;
            inst |= static_cast<UInt32>(buffer[i + 3]) << 24;

            if (inst & 0xE80)
            {
                UInt32 inst2 = unalignedLoadLittleEndian<UInt32>(buffer + i + 4);
                if (isNotAUIPCPair(inst, inst2))
                {
                    i += 6 - 2;
                    continue;
                }

                UInt32 addr = inst & 0xFFFFF000;
                addr += (inst2 >> 20) - ((inst2 >> 19) & 0x1000);
                addr += now_pos + static_cast<UInt32>(i);

                inst = 0x17 | (2 << 7) | (inst2 << 12);
                unalignedStoreLittleEndian<UInt32>(buffer + i, inst);
                unalignedStoreBigEndian<UInt32>(buffer + i + 4, addr);
            }
            else
            {
                const UInt32 fake_rs1 = inst >> 27;
                if (isNotSpecialAUIPC(inst, fake_rs1))
                {
                    i += 4 - 2;
                    continue;
                }

                const UInt32 fake_addr = unalignedLoadLittleEndian<UInt32>(buffer + i + 4);
                const UInt32 fake_inst2 = (inst >> 12) | (fake_addr << 20);

                inst = 0x17 | (fake_rs1 << 7) | (fake_addr & 0xFFFFF000);
                unalignedStoreLittleEndian<UInt32>(buffer + i, inst);
                unalignedStoreLittleEndian<UInt32>(buffer + i + 4, fake_inst2);
            }

            i += 8 - 2;
        }
    }
    return i;
}

size_t filterRISCVDecode(UInt32 now_pos, UInt8 * buffer, size_t size)
{
    if (size < 8)
        return 0;

    size -= 8;
    size_t i = 0;
    for (i = 0; i <= size; i += 2)
    {
        UInt32 inst = buffer[i];

        if (inst == 0xEF)
        {
            const UInt32 b1 = buffer[i + 1];
            if ((b1 & 0x0D) != 0)
                continue;

            const UInt32 b2 = buffer[i + 2];
            const UInt32 b3 = buffer[i + 3];
            const UInt32 pc = now_pos + static_cast<UInt32>(i);

            UInt32 addr = ((b1 & 0xF0) << 13) | (b2 << 9) | (b3 << 1);
            addr -= pc;

            buffer[i + 1] = static_cast<UInt8>((b1 & 0x0F) | ((addr >> 8) & 0xF0));
            buffer[i + 2] = static_cast<UInt8>(((addr >> 16) & 0x0F) | ((addr >> 7) & 0x10) | ((addr << 4) & 0xE0));
            buffer[i + 3] = static_cast<UInt8>(((addr >> 4) & 0x7F) | ((addr >> 13) & 0x80));

            i += 4 - 2;
        }
        else if ((inst & 0x7F) == 0x17)
        {
            UInt32 inst2 = 0;

            inst |= static_cast<UInt32>(buffer[i + 1]) << 8;
            inst |= static_cast<UInt32>(buffer[i + 2]) << 16;
            inst |= static_cast<UInt32>(buffer[i + 3]) << 24;

            if (inst & 0xE80)
            {
                inst2 = unalignedLoadLittleEndian<UInt32>(buffer + i + 4);
                if (isNotAUIPCPair(inst, inst2))
                {
                    i += 6 - 2;
                    continue;
                }

                UInt32 addr = inst & 0xFFFFF000;
                addr += inst2 >> 20;

                inst = 0x17 | (2 << 7) | (inst2 << 12);
                inst2 = addr;
            }
            else
            {
                const UInt32 inst2_rs1 = inst >> 27;
                if (isNotSpecialAUIPC(inst, inst2_rs1))
                {
                    i += 4 - 2;
                    continue;
                }

                UInt32 addr = unalignedLoadBigEndian<UInt32>(buffer + i + 4);
                addr -= now_pos + static_cast<UInt32>(i);

                inst2 = (inst >> 12) | (addr << 20);
                inst = 0x17 | (inst2_rs1 << 7) | ((addr + 0x800) & 0xFFFFF000);
            }

            unalignedStoreLittleEndian<UInt32>(buffer + i, inst);
            unalignedStoreLittleEndian<UInt32>(buffer + i + 4, inst2);

            i += 8 - 2;
        }
    }
    return i;
}

/// Every byte is replaced with its difference from the byte `distance` bytes before it.
void deltaEncode(UInt8 * history, size_t distance, UInt8 * data, size_t size)
{
    /// The latest bytes of the original data are needed for the next call.
    UInt8 new_history[256];
    if (size >= distance)
    {
        memcpy(new_history, data + size - distance, distance);
    }
    else
    {
        memcpy(new_history, history + size, distance - size);
        memcpy(new_history + distance - size, data, size);
    }

    /// From the end, so the original values of the previous bytes are still in place.
    for (size_t i = size; i > distance; --i)
        data[i - 1] = static_cast<UInt8>(data[i - 1] - data[i - 1 - distance]);
    for (size_t i = 0; i < std::min(size, distance); ++i)
        data[i] = static_cast<UInt8>(data[i] - history[i]);

    memcpy(history, new_history, distance);
}

void deltaDecode(UInt8 * history, size_t distance, UInt8 * data, size_t size)
{
    for (size_t i = 0; i < std::min(size, distance); ++i)
        data[i] = static_cast<UInt8>(data[i] + history[i]);
    for (size_t i = distance; i < size; ++i)
        data[i] = static_cast<UInt8>(data[i] + data[i - distance]);

    if (size >= distance)
    {
        memcpy(history, data + size - distance, distance);
    }
    else
    {
        memmove(history, history + size, distance - size);
        memcpy(history + distance - size, data, size);
    }
}

}


bool InPlaceFilter::isInPlaceFilter(FilterID id)
{
    switch (id)
    {
        case FilterID::Delta:
        case FilterID::X86:
        case FilterID::PowerPC:
        case FilterID::IA64:
        case FilterID::ARM:
        case FilterID::ARMThumb:
        case FilterID::SPARC:
        case FilterID::ARM64:
        case FilterID::RISCV:
            return true;
        default:
            return false;
    }
}

bool InPlaceFilter::init(const Filter & filter, bool is_encoder_)
{
    id = filter.id;
    is_encoder = is_encoder_;
    now_pos = filter.start_offset;

    UInt32 alignment = 1;
    switch (id)
    {
        case FilterID::Delta:
            if (filter.delta_distance < 1 || filter.delta_distance > 256)
                return false;
            delta_distance = filter.delta_distance;
            memset(delta_history, 0, sizeof(delta_history));
            return true;
        case FilterID::X86:
            x86_prev_mask = 0;
            x86_prev_pos = static_cast<UInt32>(-5);
            alignment = 1;
            break;
        case FilterID::ARMThumb:
        case FilterID::RISCV:
            alignment = 2;
            break;
        case FilterID::PowerPC:
        case FilterID::ARM:
        case FilterID::SPARC:
        case FilterID::ARM64:
            alignment = 4;
            break;
        case FilterID::IA64:
            alignment = 16;
            break;
        default:
            return false;
    }

    return (now_pos & (alignment - 1)) == 0;
}

size_t InPlaceFilter::apply(UInt8 * data, size_t size)
{
    size_t processed = 0;
    switch (id)
    {
        case FilterID::Delta:
            if (is_encoder)
                deltaEncode(delta_history, delta_distance, data, size);
            else
                deltaDecode(delta_history, delta_distance, data, size);
            return size;
        case FilterID::X86:
            processed = filterX86(x86_prev_mask, x86_prev_pos, now_pos, is_encoder, data, size);
            break;
        case FilterID::PowerPC:
            processed = filterPowerPC(now_pos, is_encoder, data, size);
            break;
        case FilterID::IA64:
            processed = filterIA64(now_pos, is_encoder, data, size);
            break;
        case FilterID::ARM:
            processed = filterARM(now_pos, is_encoder, data, size);
            break;
        case FilterID::ARMThumb:
            processed = filterARMThumb(now_pos, is_encoder, data, size);
            break;
        case FilterID::SPARC:
            processed = filterSPARC(now_pos, is_encoder, data, size);
            break;
        case FilterID::ARM64:
            processed = filterARM64(now_pos, is_encoder, data, size);
            break;
        case FilterID::RISCV:
            processed = is_encoder ? filterRISCVEncode(now_pos, data, size) : filterRISCVDecode(now_pos, data, size);
            break;
        default:
            break;
    }
    now_pos += static_cast<UInt32>(processed);
    return processed;
}


bool InPlaceFilterChain::init(const Filter * filters_, size_t count_, bool is_encoder)
{
    if (count_ > MAX_FILTERS)
        return false;

    count = count_;
    for (size_t i = 0; i < count; ++i)
    {
        if (!filters[i].init(filters_[i], is_encoder))
            return false;
        tail_sizes[i] = 0;
    }
    return true;
}

size_t InPlaceFilterChain::putTails(UInt8 * buffer)
{
    /// The bytes that were not processed by the last filter go first: they are the earliest in the data.
    size_t pos = 0;
    for (size_t i = count; i-- > 0;)
    {
        starts[i] = pos;
        memcpy(buffer + pos, tails[i], tail_sizes[i]);
        pos += tail_sizes[i];
    }
    return pos;
}

UInt8 * InPlaceFilterChain::apply(UInt8 * buffer, UInt8 * end, bool is_last)
{
    /// Every filter processes everything starting from the bytes that it has left the previous time.
    for (size_t i = 0; i < count; ++i)
    {
        UInt8 * start = buffer + starts[i];
        size_t size = static_cast<size_t>(end - start);
        size_t processed = filters[i].apply(start, size);

        if (is_last)
        {
            /// At the end of the data the unprocessed bytes remain as they are.
            tail_sizes[i] = 0;
        }
        else
        {
            tail_sizes[i] = size - processed;
            memcpy(tails[i], start + processed, tail_sizes[i]);
            end -= tail_sizes[i];
        }
    }
    return end;
}

}
