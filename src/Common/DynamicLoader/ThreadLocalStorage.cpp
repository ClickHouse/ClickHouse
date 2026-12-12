#include <Common/DynamicLoader/ThreadLocalStorage.h>

#include <Common/Exception.h>

#include <algorithm>
#include <atomic>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <vector>


namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_ALLOCATE_MEMORY;
    extern const int LOGICAL_ERROR;
}

namespace DynamicLinker
{

namespace
{
    /// One registered module's thread-local template: the bytes to copy into every thread's fresh block.
    struct ThreadLocalModule
    {
        const std::byte * template_data = nullptr;
        size_t template_size = 0;       /// The initialized part (.tdata).
        size_t total_size = 0;          /// Including the zero-filled part (.tbss).
        size_t alignment = 1;
        bool alive = false;
    };

    /// The process-global module registry. Index 0 is unused so a module id is always >= 1.
    /// Consulted only the first time a given thread touches a given module, so a plain mutex is fine.
    std::mutex modules_mutex;
    std::vector<ThreadLocalModule> modules{1};

    /// Incremented every time a module is unregistered. A thread that sees a value different from the one it saw
    /// last time releases its blocks of the modules that are gone, see `releaseBlocksOfRetiredModules`.
    std::atomic<uint64_t> retired_modules_epoch{0};

    /// One block of a thread: its address and its size. Kept together in one element, so that growing the
    /// vector either succeeds for both or leaves the previous state intact.
    struct ThreadLocalBlock
    {
        void * data = nullptr;
        size_t size = 0;
    };

    /// One thread's dynamic thread vector: the blocks indexed by module id. The thread owns its blocks.
    struct DynamicThreadVector
    {
        std::vector<ThreadLocalBlock> blocks;
        uint64_t seen_retired_modules_epoch = 0;

        ~DynamicThreadVector()
        {
            for (const ThreadLocalBlock & block : blocks)
                std::free(block.data);
        }
    };

    DynamicThreadVector & threadVector()
    {
        thread_local DynamicThreadVector vector;
        return vector;
    }

    /// Free the blocks of this thread that belong to unregistered modules. Module ids are never reused, so the
    /// slot of a freed block can never be taken for a block of another module.
    void releaseBlocksOfRetiredModules(DynamicThreadVector & vector, uint64_t epoch)
    {
        std::lock_guard lock(modules_mutex);
        for (size_t module_id = 0; module_id < vector.blocks.size(); ++module_id)
        {
            ThreadLocalBlock & block = vector.blocks[module_id];
            if (block.data != nullptr && !modules[module_id].alive)
            {
                std::free(block.data);
                block = {};
            }
        }
        vector.seen_retired_modules_epoch = epoch;
    }

    void * allocateAligned(size_t size, size_t alignment)
    {
        /// aligned_alloc requires a power-of-two alignment of at least sizeof(void*) and a size that is a
        /// multiple of the alignment.
        alignment = std::max(alignment, sizeof(void *));
        size_t rounded_size = 0;
        if (__builtin_add_overflow(size, alignment - 1, &rounded_size))
            throw Exception(ErrorCodes::CANNOT_ALLOCATE_MEMORY,
                "Cannot allocate {} bytes with alignment {} for a thread-local storage block", size, alignment);
        rounded_size &= ~(alignment - 1);
        if (rounded_size == 0)
            rounded_size = alignment;
        void * allocation = std::aligned_alloc(alignment, rounded_size);
        if (allocation == nullptr)
            throw Exception(ErrorCodes::CANNOT_ALLOCATE_MEMORY,
                "Cannot allocate {} bytes for a thread-local storage block", rounded_size);
        return allocation;
    }
}


uint64_t registerThreadLocalModule(std::span<const std::byte> template_bytes, size_t total_size, size_t alignment)
{
    std::lock_guard lock(modules_mutex);
    modules.push_back(ThreadLocalModule{template_bytes.data(), template_bytes.size(), total_size, alignment, true});
    return modules.size() - 1;
}


void unregisterThreadLocalModule(uint64_t module_id)
{
    std::lock_guard lock(modules_mutex);
    if (module_id < modules.size())
        modules[module_id].alive = false;
    /// The id is never reused. The blocks already allocated in live threads are freed by each of those threads the
    /// next time it accesses thread-local storage of any loaded module, or when it exits.
    retired_modules_epoch.fetch_add(1, std::memory_order_release);
}


void * getThreadLocalAddress(const ThreadLocalStorageIndex & index)
{
    /// Module id 0 is what an unresolved weak thread-local reference gets: its address is null.
    if (index.module_id == 0)
        return nullptr;

    DynamicThreadVector & vector = threadVector();

    if (uint64_t epoch = retired_modules_epoch.load(std::memory_order_acquire); epoch != vector.seen_retired_modules_epoch)
        releaseBlocksOfRetiredModules(vector, epoch);

    if (index.module_id >= vector.blocks.size())
        vector.blocks.resize(index.module_id + 1);

    ThreadLocalBlock & block = vector.blocks[index.module_id];
    if (block.data == nullptr)
    {
        /// First access to this module from this thread: allocate and initialize the block from the template.
        ThreadLocalModule module;
        {
            std::lock_guard lock(modules_mutex);
            if (index.module_id >= modules.size() || !modules[index.module_id].alive)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Thread-local storage requested for unknown module id {}", index.module_id);
            module = modules[index.module_id];
        }

        void * data = allocateAligned(module.total_size, module.alignment);
        std::memcpy(data, module.template_data, module.template_size);
        std::memset(static_cast<std::byte *>(data) + module.template_size, 0, module.total_size - module.template_size);
        block = ThreadLocalBlock{.data = data, .size = module.total_size};
    }

    /// The offsets are validated when an object is relocated, so this is only the last line of defense against
    /// handing out a pointer outside of the block of the module.
    if (index.offset > block.size)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Thread-local storage offset {} is outside of the block of {} bytes of module id {}",
            index.offset, block.size, index.module_id);

    return static_cast<std::byte *>(block.data) + index.offset;
}


/// Declared right here rather than in a header: the only callers are the relocations of a loaded
/// module, which find it through `threadLocalStorageAccessor` below, so a header declaration would
/// have no other user - but `-Wmissing-prototypes` wants one.
extern "C" void * clickhouseDynamicLoaderThreadLocalAccessor(ThreadLocalStorageIndex * index);

extern "C" void * clickhouseDynamicLoaderThreadLocalAccessor(ThreadLocalStorageIndex * index)
{
    return getThreadLocalAddress(*index);
}

void * threadLocalStorageAccessor()
{
    return reinterpret_cast<void *>(&clickhouseDynamicLoaderThreadLocalAccessor);
}

}

}
