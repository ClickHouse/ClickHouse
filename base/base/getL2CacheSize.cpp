#include <base/getCPUDataCacheSize.h>
#include <base/getL2CacheSize.h>

/// Function-local static: computed once, and LTO-safe (a namespace-scope
/// dynamic initializer can be DCE'd).
size_t getL2CacheSize()
{
    static const size_t result = []
    {
        const size_t size = getCPUDataCacheSize(2);
        /// 256 KiB is a safe default if probing fails.
        return size ? size : 256 * 1024;
    }();
    return result;
}
