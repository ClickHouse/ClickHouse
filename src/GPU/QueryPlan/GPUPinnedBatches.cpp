#include <GPU/QueryPlan/GPUPinnedBatches.h>

#if USE_GPU

#include <cuda_runtime_api.h>

namespace DB
{

GPUPinnedBatches::GPUPinnedBatches(const std::vector<GPU::GPUElementType> & column_types, const std::vector<size_t> & column_widths)
    : upload_stream(std::make_shared<GPU::StreamPtr>(GPU::createStream()))
{
    for (Batch & batch : batches)
    {
        batch.host.columns.resize(column_types.size());
        for (size_t i = 0; i < column_types.size(); ++i)
        {
            batch.host.columns[i].type = column_types[i];
            batch.host.columns[i].width = column_widths.at(i);
        }
    }
}

GPUPinnedBatches::~GPUPinnedBatches()
{
    cudaStreamSynchronize(upload_stream->get());
}

void GPUPinnedBatches::add(const ColumnBlock & block)
{
    GPU::GPUHostColumn & column = filling().host.columns[block.column];
    GPU::CompressedHostColumn & stream_of_column
        = block.stream == MergeTreeCompressedColumnsReader::Stream::Sizes ? column.sizes : column.values;

    const auto & compressed = block.block;
    stream_of_column.append(compressed.data, compressed.decompressed_bytes, block.skipped, block.kept);
}

GPU::GPUFuture<GPU::GPUDeviceBatch> GPUPinnedBatches::send(size_t rows)
{
    Batch & batch = filling();
    batch.host.rows = rows;
    GPU::GPUUpload upload = GPU::copyHostToDevice(batch.host, upload_stream);
    batch.check.emplace(std::move(upload.check));
    current = (current + 1) % batches.size();
    return std::move(upload.batch);
}

void GPUPinnedBatches::finish()
{
    for (Batch & batch : batches)
        waitAndCheck(batch);
}

GPUPinnedBatches::Batch & GPUPinnedBatches::filling()
{
    Batch & batch = batches[current];
    waitAndCheck(batch);
    return batch;
}

void GPUPinnedBatches::waitAndCheck(Batch & batch)
{
    if (!batch.check)
        return;
    const GPU::GPUUploadCheck check = std::move(*batch.check).get();
    batch.check.reset();
    check.check();
    batch.host.clear();
}

}

#endif
