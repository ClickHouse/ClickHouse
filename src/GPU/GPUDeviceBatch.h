#pragma once

#include "config.h"

#if USE_GPU

#include <GPU/GPUDecompression.h>
#include <GPU/GPUFuture.h>
#include <GPU/GPUHostBatch.h>
#include <GPU/GPUMemory.h>
#include <GPU/GPUTypes.cuh>

#include <memory>
#include <optional>
#include <vector>

namespace DB::GPU
{

class GPUDeviceBatch;
struct GPUUpload;

/// The rows of `host` on the device, expanded on `stream`, ready once the work queued there now is done. It does not wait
/// for the device: `host` is read by the device until then, and the host checks the upload after it. The memory of the
/// batch is freed in the order of `stream`.
GPUUpload copyHostToDevice(const GPUHostBatch & host, std::shared_ptr<StreamPtr> stream);

/// A column of a batch on the device: the memory of its values, or of the bytes and the offsets of the rows of a
/// `String`, and the view of its rows.
class GPUDeviceColumn
{
public:
    const DeviceColumnView & view() const;

private:
    friend GPUUpload copyHostToDevice(const GPUHostBatch & host, std::shared_ptr<StreamPtr> stream);

    /// Places the column in memory of its own, and adds its blocks to `decompression` to expand there.
    GPUDeviceColumn(const GPUHostColumn & host, DecompressionBatch & decompression, cuda::stream_ref stream);

    /// Once its blocks are expanded: of `rows` rows, of a `String` its offsets from its sizes, none past its bytes. Where
    /// the sizes say its last row ends goes to `*end` of a `String`, of pinned memory, once the stream is done.
    void finish(size_t rows, uint64_t * end, cuda::stream_ref stream);

    bool isVariable() const;

    GPUElementType type;
    /// The elements of a row, see `DeviceFixedColumn`.
    size_t width;
    DeviceBuffer values_memory;
    /// Of a `String`: a zero, then the sizes of its rows, which become their offsets.
    DeviceBuffer offsets_memory;

    /// The values, or the bytes of a `String`, from its first row, in `values_memory`, and how many there are.
    char * values = nullptr;
    size_t values_bytes = 0;
    /// Of a `String`: its offsets in `offsets_memory`, one more than its rows, and the bytes of its sizes after the first.
    uint64_t * offsets = nullptr;
    size_t sizes_bytes = 0;
    /// Of a `String`: the bytes its rows may take.
    size_t chars_limit = 0;

    std::optional<DeviceColumnView> column_view;
};

/// The columns of a batch on the device, as `GPUHostBatch` is on the host: the future of `copyHostToDevice`, see `takeOn`.
/// Freed in the order of the stream it was copied on, after the stream it was taken on is done with it.
class GPUDeviceBatch
{
public:
    GPUDeviceBatch(GPUDeviceBatch &&) noexcept = default;
    GPUDeviceBatch & operator=(GPUDeviceBatch &&) noexcept = delete;
    GPUDeviceBatch(const GPUDeviceBatch &) = delete;
    GPUDeviceBatch & operator=(const GPUDeviceBatch &) = delete;
    ~GPUDeviceBatch();

    size_t rows() const { return num_rows; }
    const std::vector<GPUDeviceColumn> & columns() const { return device_columns; }

private:
    friend GPUUpload copyHostToDevice(const GPUHostBatch & host, std::shared_ptr<StreamPtr> stream);
    friend GPUDeviceBatch takeOn(GPUFuture<GPUDeviceBatch> future, cuda::stream_ref stream);

    explicit GPUDeviceBatch(std::shared_ptr<StreamPtr> copy_stream_);

    /// The stream that reads it, whose promise the stream it was copied on waits for before it frees the memory.
    void useOn(cuda::stream_ref stream);

    /// Shared, so the memory is freed in the order of the stream after the one who made it is gone.
    std::shared_ptr<StreamPtr> copy_stream;
    std::vector<GPUDeviceColumn> device_columns;
    size_t num_rows = 0;
    /// That the stream it was taken on is done with it.
    std::optional<cuda::stream_ref> released;
};

/// The batch, for the work queued on `stream` from now on, which waits on the device until the batch is ready.
GPUDeviceBatch takeOn(GPUFuture<GPUDeviceBatch> future, cuda::stream_ref stream);

/// What the host checks of a batch it sent to the device, which the device fills in pinned memory: that its blocks
/// expanded as their headers say, and that the sizes of its strings are within the bytes it has. Until then, the
/// strings are cut to those bytes, so that whatever the data on disk is, the device reads only memory of the batch.
class GPUUploadCheck
{
public:
    /// Once the device is done with the batch, throws unless it is as the part on disk should be.
    void check() const;

private:
    friend GPUUpload copyHostToDevice(const GPUHostBatch & host, std::shared_ptr<StreamPtr> stream);

    DecompressionStatuses statuses;
    /// Of each `String` column, where the sizes say its last row ends, or one past its limit, and the limit.
    PinnedBuffer string_ends;
    std::vector<uint64_t> string_limits;
};

/// A batch sent to the device, and its check, which the host makes once the device is done with it.
struct GPUUpload
{
    GPUFuture<GPUDeviceBatch> batch;
    GPUFuture<GPUUploadCheck> check;
};

}

#endif
