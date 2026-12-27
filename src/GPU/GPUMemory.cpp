#include <GPU/GPUMemory.h>

#if USE_GPU

#include <GPU/GPUDevice.h>

#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>

#include <algorithm>
#include <cstring>
#include <utility>

namespace ProfileEvents
{
    extern const Event GPUQueryMemoryPeakBytes;
}

namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace DB::GPU
{

PinnedMemoryPool & PinnedMemoryPool::instance()
{
    /// Outlives the `GPUDevice`, see the comment of the class.
    static PinnedMemoryPool instance;
    return instance;
}

void PinnedMemoryPool::configure(size_t release_threshold)
{
    if (pool)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The pool of pinned host memory is configured twice");

    pool.emplace(cuda::memory_pool_properties{.release_threshold = release_threshold});
}

void PinnedMemoryPool::drain() noexcept
{
    if (!pool)
        return;

    try
    {
        pool->set_attribute(cuda::memory_pool_attributes::release_threshold, 0);
        pool->trim_to(0);
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

char * PinnedMemoryPool::acquire(size_t bytes)
{
    if (!pool)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Pinned host memory is taken before its pool is configured");

    return static_cast<char *>(pool->allocate_sync(bytes));
}

void PinnedMemoryPool::release(char * buffer, size_t bytes) noexcept
{
    if (buffer != nullptr)
        pool->deallocate_sync(buffer, bytes);
}


std::pair<size_t, size_t> PinnedMemoryPool::usedAndReservedBytes() const
{
    if (!pool)
        return {0, 0};

    return {
        poolAttribute(pool->get(), cudaMemPoolAttrUsedMemCurrent, "Cannot tell the pinned memory in use"),
        poolAttribute(pool->get(), cudaMemPoolAttrReservedMemCurrent, "Cannot tell the pinned memory of the pool")};
}


uint64_t poolAttribute(cudaMemPool_t pool, cudaMemPoolAttr attribute, const char * message)
{
    uint64_t value = 0;
    checkCuda(cudaMemPoolGetAttribute(pool, attribute, &value), message);
    return value;
}


QueryDeviceMemory & QueryDeviceMemory::instance()
{
    static QueryDeviceMemory instance;
    return instance;
}

void QueryDeviceMemory::allocated(void * memory, size_t bytes)
{
    const ThreadGroupPtr group = CurrentThread::getGroup();
    if (!group || memory == nullptr || bytes == 0)
        return;

    std::shared_ptr<Counters> counters;
    {
        std::lock_guard lock(mutex);
        Group & entry = groups[group.get()];
        if (entry.group.lock() != group)
        {
            entry = Group{.group = group, .counters = std::make_shared<Counters>()};
            /// The groups that are gone, whose allocations keep their counters until they are freed.
            std::erase_if(groups, [](const auto & other) { return other.second.group.expired(); });
        }
        counters = entry.counters;
        if (!allocations.emplace(memory, Allocation{.counters = counters, .bytes = static_cast<Int64>(bytes)}).second)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Device memory at {} is allocated again before it is freed", reinterpret_cast<uintptr_t>(memory));
    }

    const Int64 current = counters->current.fetch_add(static_cast<Int64>(bytes), std::memory_order_relaxed) + static_cast<Int64>(bytes);
    Int64 peak = counters->peak.load(std::memory_order_relaxed);
    while (current > peak)
    {
        if (counters->peak.compare_exchange_weak(peak, current, std::memory_order_relaxed))
        {
            ProfileEvents::increment(ProfileEvents::GPUQueryMemoryPeakBytes, current - peak);
            break;
        }
    }
}

void QueryDeviceMemory::freed(void * memory) noexcept
{
    std::shared_ptr<Counters> counters;
    Int64 bytes = 0;
    {
        std::lock_guard lock(mutex);
        const auto it = allocations.find(memory);
        if (it == allocations.end())
            return;
        counters = std::move(it->second.counters);
        bytes = it->second.bytes;
        allocations.erase(it);
    }
    counters->current.fetch_sub(bytes, std::memory_order_relaxed);
}

QueryDeviceMemoryUsage QueryDeviceMemory::usageOf(const ThreadGroup & group) const
{
    std::lock_guard lock(mutex);
    const auto it = groups.find(&group);
    if (it == groups.end() || it->second.group.lock().get() != &group)
        return {};
    return {.current = it->second.counters->current.load(std::memory_order_relaxed), .peak = it->second.counters->peak.load(std::memory_order_relaxed)};
}

void deviceMemoryAllocated(void * memory, size_t bytes)
{
    QueryDeviceMemory::instance().allocated(memory, bytes);
}

void deviceMemoryFreed(void * memory) noexcept
{
    QueryDeviceMemory::instance().freed(memory);
}


void * PinnedAllocator::alloc(size_t size, size_t alignment)
{
    if (alignment > cuda::mr::default_cuda_malloc_alignment)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Pinned host memory aligned to {} bytes, more than {}",
            alignment,
            cuda::mr::default_cuda_malloc_alignment);

    PinnedMemoryPool & pool = GPUDevice::instance().pinnedPool();

    auto trace = CurrentMemoryTracker::alloc(size);
    char * buffer = nullptr;
    try
    {
        buffer = pool.acquire(size);
    }
    catch (...)
    {
        [[maybe_unused]] auto rollback_trace = CurrentMemoryTracker::free(size);
        throw;
    }

    trace.onAlloc(buffer, size);
    return buffer;
}

void PinnedAllocator::free(void * buf, size_t size, size_t /* alignment */) noexcept
{
    PinnedMemoryPool::instance().release(static_cast<char *>(buf), size);

    auto trace = CurrentMemoryTracker::free(size);
    trace.onFree(buf, size);
}

void * PinnedAllocator::realloc(void * buf, size_t old_size, size_t new_size, size_t alignment)
{
    void * const fresh = alloc(new_size, alignment);
    memcpy(fresh, buf, std::min(old_size, new_size));
    free(buf, old_size, alignment);
    return fresh;
}

char * growBy(PinnedBuffer & buffer, size_t bytes)
{
    const size_t start = buffer.size();
    buffer.resize(start + bytes);
    return buffer.data() + start;
}

void appendHostBytes(PinnedBuffer & buffer, std::string_view bytes)
{
    if (bytes.empty())
        return;

    /// Every growth is a new buffer from the pool, which takes and gives back memory synchronously, and a buffer of a batch
    /// starts empty in every query: doubling from a page would make a few megabytes of compressed blocks a dozen of them,
    /// which took a reader of TPC-H A15 over S3 30 ms of its 110.
    if (buffer.size() + bytes.size() > buffer.capacity())
        buffer.reserve(std::max({buffer.capacity() * 2, buffer.size() + bytes.size(), size_t(1) << 20}));
    buffer.insert(bytes.data(), bytes.data() + bytes.size());
}

void appendFromDevice(PinnedBuffer & buffer, const char * device_bytes, size_t bytes, cuda::stream_ref stream)
{
    if (bytes == 0)
        return;

    checkCuda(
        cudaMemcpyAsync(growBy(buffer, bytes), device_bytes, bytes, cudaMemcpyDeviceToHost, stream.get()),
        "Cannot copy bytes back from the device");
}


DeviceBuffer::~DeviceBuffer()
{
    if (memory != nullptr)
    {
        QueryDeviceMemory::instance().freed(memory);
        cudaFreeAsync(memory, stream.get());
    }
}

DeviceBuffer::DeviceBuffer(DeviceBuffer && other) noexcept
    : stream(other.stream)
    , memory(std::exchange(other.memory, nullptr))
    , capacity(std::exchange(other.capacity, 0))
    , used(std::exchange(other.used, 0))
{
}

DeviceBuffer & DeviceBuffer::operator=(DeviceBuffer && other) noexcept
{
    if (this != &other)
    {
        if (memory != nullptr)
        {
            QueryDeviceMemory::instance().freed(memory);
            cudaFreeAsync(memory, stream.get());
        }
        stream = other.stream;
        memory = std::exchange(other.memory, nullptr);
        capacity = std::exchange(other.capacity, 0);
        used = std::exchange(other.used, 0);
    }
    return *this;
}

void DeviceBuffer::reserve(size_t bytes)
{
    if (bytes <= capacity)
        return;

    DeviceBuffer grown(stream);
    grown.capacity = std::max(bytes, capacity * 2);

    void * fresh = nullptr;
    checkCuda(
        cudaMallocFromPoolAsync(&fresh, grown.capacity, GPUResources::get().memory_pool, stream.get()),
        "Cannot allocate device memory");
    grown.memory = static_cast<char *>(fresh);
    QueryDeviceMemory::instance().allocated(grown.memory, grown.capacity);

    if (used != 0)
        checkCuda(
            cudaMemcpyAsync(grown.memory, memory, used, cudaMemcpyDeviceToDevice, stream.get()),
            "Cannot move bytes within the device");
    grown.used = used;

    *this = std::move(grown);
}

void DeviceBuffer::append(std::string_view host_bytes)
{
    if (host_bytes.empty())
        return;

    checkCuda(
        cudaMemcpyAsync(grow(host_bytes.size()), host_bytes.data(), host_bytes.size(), cudaMemcpyHostToDevice, stream.get()),
        "Cannot send bytes to the device");
}

char * DeviceBuffer::grow(size_t bytes)
{
    reserve(used + bytes);

    char * const destination = memory + used;
    used += bytes;
    return destination;
}


StreamPtr createStream()
{
    cudaStream_t stream = nullptr;
    checkCuda(cudaStreamCreateWithFlags(&stream, cudaStreamNonBlocking), "Cannot create a CUDA stream");
    return StreamPtr(stream);
}

}

#endif
