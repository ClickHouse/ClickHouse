/// The interceptors of `aligned_alloc` and `memalign` that the TySan runtime leaves out.
///
/// Upstream `tysan_interceptors.cpp` defines them only under `SANITIZER_INTERCEPT_ALIGNED_ALLOC`
/// and `SANITIZER_INTERCEPT_MEMALIGN`, but it does not include `sanitizer_platform_interceptors.h`,
/// which defines these macros, so both interceptors are always compiled out. Then memory from
/// `aligned_alloc` (the over-aligned `operator new` of ClickHouse) keeps the types of the objects
/// that were freed there before, and the next access with another type is a false report.
/// The code is the same as upstream.

#include "interception/interception.h"
#include "sanitizer_common/sanitizer_common.h"
#include "tysan/tysan.h"

using namespace __tysan;

INTERCEPTOR(void *, aligned_alloc, uptr alignment, uptr size)
{
    void * res = REAL(aligned_alloc)(alignment, size);
    if (res)
        __tysan_set_type_unknown(res, size);
    return res;
}

INTERCEPTOR(void *, memalign, uptr alignment, uptr size)
{
    void * res = REAL(memalign)(alignment, size);
    if (res)
        __tysan_set_type_unknown(res, size);
    return res;
}
