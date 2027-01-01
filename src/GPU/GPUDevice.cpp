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
        .kernel_cache_max_size_in_bytes = server_settings[ServerSetting::gpu_expression_kernel_cache_size],
        .kernel_cache_max_count = server_settings[ServerSetting::gpu_expression_kernel_cache_elements_size],
    };
}

namespace
{

cudaMemPool_t defaultMemoryPool()
{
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

GPUMemoryUsage GPUDevice::memoryUsage() const
{
    GPUMemoryUsage usage;
    usage.pool_used = poolAttribute(gpu_resources.memory_pool, cudaMemPoolAttrUsedMemCurrent, "Cannot tell the device memory in use");
    usage.pool_reserved
        = poolAttribute(gpu_resources.memory_pool, cudaMemPoolAttrReservedMemCurrent, "Cannot tell the device memory of the pool");

    size_t free = 0;
    size_t total = 0;
    checkCuda(cudaMemGetInfo(&free, &total), "Cannot tell the free memory of the device");
    usage.device_free = free;
    usage.device_total = total;

    std::tie(usage.pinned_used, usage.pinned_reserved) = PinnedMemoryPool::instance().usedAndReservedBytes();
    return usage;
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
