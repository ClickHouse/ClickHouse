#include <IO/OpenedFileCache.h>
#include <Common/ServerOwnedMemory.h>

namespace DB
{

OpenedFileCache & OpenedFileCache::instance()
{
    static OpenedFileCache res = []
    {
        /// Lives as long as the process, not the query that first needs it.
        ServerOwnedMemoryScope not_charged_to_the_query;
        return OpenedFileCache();
    }();
    return res;
}

}
