#include <stringzilla/dispatch.h>
#include <stringzilla/stringzilla.h>

/// The upstream `runtime.c` initializes every domain, keeping all backends live even with
/// section garbage collection. `CaseSensitiveStringSearcher` only needs `sz_equal` and `sz_find`.
_Alignas(64) SZ_DISPATCH_INTERNAL sz_implementations_t sz_dispatch_table;

__attribute__((constructor)) static void initStringZilla(void)
{
    const sz_capability_t caps = sz_capabilities_comptime_implementation_() & sz_capabilities_runtime_implementation_();
    sz_dispatch_compare_update_(caps);
    sz_dispatch_find_update_(caps);
}
