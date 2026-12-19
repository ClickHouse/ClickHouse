#include <base/find_symbols.h>

#if FIND_SYMBOLS_USE_SVE2

#include <arm_sve.h>

namespace detail
{

namespace
{

/// The set is replicated into every 128-bit segment and `MATCH` compares each byte with the set in its own
/// segment, so the code works for any vector length.
template <bool positive>
[[gnu::always_inline]] __attribute__((target("+sve2")))
inline svbool_t sve2_match(svbool_t pg, svuint8_t bytes, svuint8_t set)
{
    if constexpr (positive)
        return svmatch_u8(pg, bytes, set);
    else
        return svnmatch_u8(pg, bytes, set);
}

template <bool positive>
[[gnu::always_inline]] __attribute__((target("+sve2")))
inline const char * find_first_symbols_sve2_impl(
    const char * const begin, const char * const end, const uint8_t * set_bytes, const char * not_found)
{
    const svbool_t all = svptrue_b8();
    const svuint8_t set = svld1rq_u8(all, set_bytes);

    const auto * const data = reinterpret_cast<const uint8_t *>(begin);
    const auto size = static_cast<uint64_t>(end - begin);
    const uint64_t step = svcntb();

    uint64_t i = 0;
    for (; i + step <= size; i += step)
    {
        svbool_t found = sve2_match<positive>(all, svld1_u8(all, data + i), set);
        if (svptest_any(all, found))
            return begin + i + svcntp_b8(all, svbrkb_b_z(all, found));
    }

    /// The tail is shorter than a vector: the predicated load does not touch the bytes past `end`.
    if (i < size)
    {
        svbool_t pg = svwhilelt_b8_u64(i, size);
        svbool_t found = sve2_match<positive>(pg, svld1_u8(pg, data + i), set);
        if (svptest_any(pg, found))
            return begin + i + svcntp_b8(pg, svbrkb_b_z(pg, found));
    }

    return not_found;
}

}

__attribute__((target("+sve2")))
const char * find_first_symbols_sve2_match(const char * begin, const char * end, const uint8_t * set, const char * not_found)
{
    return find_first_symbols_sve2_impl<true>(begin, end, set, not_found);
}

__attribute__((target("+sve2")))
const char * find_first_symbols_sve2_nmatch(const char * begin, const char * end, const uint8_t * set, const char * not_found)
{
    return find_first_symbols_sve2_impl<false>(begin, end, set, not_found);
}

}

#endif
