#include <GPU/GPUDevice.h>
#include <GPU/GPUKernelCache.h>
#include <base/clickhouseGetEnv.h>

#if USE_GPU

#include <Core/ServerSettings.h>
#include <Interpreters/Context.h>

#include <cstdlib>
#include <string_view>

namespace DB::ErrorCodes
{
    extern const int GPU_ERROR;
}

namespace DB::ServerSetting
{
    extern const ServerSettingsUInt64 gpu_memory_pool_release_threshold;
    extern const ServerSettingsUInt64 gpu_pinned_memory_pool_release_threshold;
    extern const ServerSettingsUInt64 gpu_memory_pool_reserve;
    extern const ServerSettingsUInt64 gpu_pinned_memory_pool_reserve;
    extern const ServerSettingsUInt64 gpu_expression_kernel_cache_size;
    extern const ServerSettingsUInt64 gpu_expression_kernel_cache_elements_size;
}

namespace DB::GPU
{

void throwGPUError(const char * message)
{
    clearDeviceError();
    throw Exception(ErrorCodes::GPU_ERROR, "{}", std::string_view(message));
}

void throwCudaError(cudaError_t status, const char * message)
{
    clearDeviceError();
    throw Exception(ErrorCodes::GPU_ERROR, "{}: {}", std::string_view(message), cudaGetErrorString(status));
}

bool isClickHouseException(const std::exception & exception)
{
    return dynamic_cast<const Exception *>(&exception) != nullptr;
}

GPUDeviceSettings GPUDeviceSettings::fromServerSettings(const ServerSettings & server_settings)
{
    return {
        .memory_pool_release_threshold = server_settings[ServerSetting::gpu_memory_pool_release_threshold],
        .pinned_memory_pool_release_threshold = server_settings[ServerSetting::gpu_pinned_memory_pool_release_threshold],
        .memory_pool_reserve = server_settings[ServerSetting::gpu_memory_pool_reserve],
        .pinned_memory_pool_reserve = server_settings[ServerSetting::gpu_pinned_memory_pool_reserve],
        .kernel_cache_max_size_in_bytes = server_settings[ServerSetting::gpu_expression_kernel_cache_size],
        .kernel_cache_max_count = server_settings[ServerSetting::gpu_expression_kernel_cache_elements_size],
    };
}

namespace
{

cudaMemPool_t defaultMemoryPool()
{
    /// CUDA loads the modules of the kernels as a kernel of each is first launched: in the first query after the start,
    /// tens of milliseconds for the group-by kernels alone. Loaded with the context instead, for about a second more of
    /// the start and 300 MiB of the device, unless the environment says otherwise. Read as CUDA starts, which is here.
    if (setenv("CUDA_MODULE_LOADING", "EAGER", /*overwrite=*/ 0) != 0) // NOLINT(concurrency-mt-unsafe): before the device is used.
        throw Exception(ErrorCodes::GPU_ERROR, "Cannot set `CUDA_MODULE_LOADING`");

    int count = 0;
    checkCuda(cudaGetDeviceCount(&count), "Cannot count the CUDA devices");
    if (count == 0)
        throw Exception(ErrorCodes::GPU_ERROR, "There is no CUDA device");

    checkCuda(cudaFree(nullptr), "Cannot initialize a CUDA context");

    int device = 0;
    checkCuda(cudaGetDevice(&device), "Cannot tell the current CUDA device");

    cudaMemPool_t pool = nullptr;
    checkCuda(cudaDeviceGetDefaultMemPool(&pool, device), "Cannot get the device's default memory pool");
    return pool;
}

/// The queues of work of the device, as `CUDA_DEVICE_MAX_CONNECTIONS` sets them, 8 by default.
size_t numDeviceQueues()
{
    const char * connections = clickhouseGetEnv("CUDA_DEVICE_MAX_CONNECTIONS");
    if (!connections || !*connections)
        return 8;
    const size_t queues = std::strtoull(connections, nullptr, 10);
    if (queues == 0)
        throw Exception(ErrorCodes::GPU_ERROR, "`CUDA_DEVICE_MAX_CONNECTIONS` is `{}`, not a number of queues", connections);
    return queues;
}

}

GPUDevice::GPUDevice(const GPUDeviceSettings & settings)
    : gpu_resources{.memory_pool = defaultMemoryPool()}
    , kernel_cache(std::make_unique<GPUKernelCache>(settings.kernel_cache_max_size_in_bytes, settings.kernel_cache_max_count))
{
    const size_t num_queues = numDeviceQueues();
    for (size_t i = 0; i < num_queues; ++i)
        pooled_streams.push_back(std::make_shared<StreamPtr>(createStream()));

    uint64_t release_threshold = settings.memory_pool_release_threshold;
    checkCuda(
        cudaMemPoolSetAttribute(gpu_resources.memory_pool, cudaMemPoolAttrReleaseThreshold, &release_threshold),
        "Cannot set the release threshold of the device's memory pool");

    PinnedMemoryPool::instance().configure(settings.pinned_memory_pool_release_threshold);

    /// The pools grow by mapping memory, which takes about a millisecond per allocation and more for a large one: the
    /// first query after the start would wait for it at every allocation of its own.
    if (settings.memory_pool_reserve != 0)
    {
        cudaStream_t stream = pooled_streams.front()->get();
        void * reserve = nullptr;
        checkCuda(
            cudaMallocFromPoolAsync(&reserve, settings.memory_pool_reserve, gpu_resources.memory_pool, stream),
            "Cannot reserve the memory of the device's memory pool");
        checkCuda(cudaFreeAsync(reserve, stream), "Cannot return the reserve to the device's memory pool");
        checkCuda(cudaStreamSynchronize(stream), "Cannot wait for the reserve of the device's memory pool");
    }
    if (settings.pinned_memory_pool_reserve != 0)
    {
        PinnedMemoryPool & pinned = PinnedMemoryPool::instance();
        pinned.release(pinned.acquire(settings.pinned_memory_pool_reserve), settings.pinned_memory_pool_reserve);
    }

    setCudfMemoryPool(gpu_resources.memory_pool);
}

GPUDevice::~GPUDevice()
{
    try
    {
        checkCuda(cudaDeviceSynchronize(), "Cannot wait for the device");
        resetCudfMemoryPool();
        checkCuda(cudaMemPoolTrimTo(gpu_resources.memory_pool, 0), "Cannot return the memory of the device's memory pool");
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }

    PinnedMemoryPool::instance().drain();
}

std::shared_ptr<StreamPtr> GPUDevice::nextStream()
{
    return pooled_streams[next_pooled_stream.fetch_add(1, std::memory_order_relaxed) % pooled_streams.size()];
}

GPUDevice & GPUDevice::instance()
{
    const ContextPtr context = Context::getGlobalContextInstance();
    if (!context)
        throw Exception(ErrorCodes::GPU_ERROR, "The GPU is used before the server has started");
    return context->getGPU();
}

const GPUResources & GPUResources::get()
{
    return GPUDevice::instance().resources();
}

void synchronizeStream(cuda::stream_ref stream)
{
    checkCuda(cudaStreamSynchronize(stream.get()), "Cannot wait for a CUDA stream");
}

void waitForInDestructor(cuda::stream_ref waiter, cuda::stream_ref producer) noexcept
{
    try
    {
        waitFor(waiter, producer);
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
        cudaStreamSynchronize(producer.get());
        clearDeviceError();
    }
}

}

#endif
