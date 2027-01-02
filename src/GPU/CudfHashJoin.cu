#include <GPU/CudfHashJoin.cuh>
#include <GPU/GPUTypes.cuh>
#include <GPU/Cudf.cuh>

#include <cudf/copying.hpp>
#include <cudf/join/hash_join.hpp>

#include <cuda/stream>

#include <memory>
#include <optional>
#include <utility>
#include <vector>

namespace DB::GPU
{

namespace
{

class JoinedBlock final : public IJoinedBlock
{
public:
    __host__ JoinedBlock(std::unique_ptr<cudf::table> table_, cuda::stream_ref stream)
        : table(std::move(table_)), columns(deviceColumnsOf(table, stream))
    {
    }

    __host__ DeviceBlock block() const override { return DeviceBlock(columns); }

private:
    std::unique_ptr<cudf::table> table;
    std::vector<DeviceColumnView> columns;
};

__host__ std::vector<std::unique_ptr<cudf::column>> takeRows(
    const cudf::table_view & table, const rmm::device_uvector<cudf::size_type> & rows, cuda::stream_ref stream)
{
    const cudf::column_view positions{cudf::device_span<const cudf::size_type>(rows)};
    return cudf::gather(table, positions, cudf::out_of_bounds_policy::DONT_CHECK, stream)->release();
}

}

class CudfHashJoin::Impl
{
public:
    __host__ Impl(GPUSpan<int32_t> left_keys_, GPUSpan<int32_t> right_keys_, cuda::stream_ref build_stream_)
        : left_keys(left_keys_.begin(), left_keys_.end())
        , right_keys(right_keys_.begin(), right_keys_.end())
        , build_stream(build_stream_)
    {
    }

    __host__ void addBlockToJoin(DeviceBlock block)
    {
        right_side_blocks.push_back(block);
    }

    __host__ void onBuildPhaseFinish()
    {
        if (right_side_blocks.empty())
            return;
        right = concatenateBlocks(right_side_blocks, build_stream);
        right_side_blocks.clear();
        hash_table.emplace(right->select(right_keys), cudf::null_equality::UNEQUAL, build_stream);
        built.emplace(build_stream);
    }

    __host__ std::unique_ptr<IJoinedBlock> joinBlock(DeviceBlock block, cuda::stream_ref stream) const
    {
        if (!hash_table)
            return nullptr;

        std::unique_ptr<IJoinedBlock> joined;
        waitOnFailure(stream, [&]
        {
            stream.wait(*built);

            const std::unique_ptr<cudf::table_view> left = block.convertBlock();
            const auto [left_rows, right_rows] = hash_table->inner_join(left->select(left_keys), std::nullopt, stream);
            if (!left_rows->is_empty())
            {
                std::vector<std::unique_ptr<cudf::column>> columns = takeRows(*left, *left_rows, stream);
                for (std::unique_ptr<cudf::column> & column : takeRows(right->view(), *right_rows, stream))
                    columns.push_back(std::move(column));
                joined = std::make_unique<JoinedBlock>(std::make_unique<cudf::table>(std::move(columns)), stream);
            }

            waitFor(build_stream, stream);
        });
        return joined;
    }

private:
    const std::vector<cudf::size_type> left_keys;
    const std::vector<cudf::size_type> right_keys;
    const cuda::stream_ref build_stream;
    std::vector<DeviceBlock> right_side_blocks;
    std::unique_ptr<cudf::table> right;
    std::optional<cudf::hash_join> hash_table;
    std::optional<cuda::event> built;
};

__host__ CudfHashJoin::CudfHashJoin(GPUSpan<int32_t> left_keys, GPUSpan<int32_t> right_keys, cuda::stream_ref build_stream)
    : impl(std::make_unique<Impl>(left_keys, right_keys, build_stream))
{
}

__host__ CudfHashJoin::~CudfHashJoin() = default;

__host__ void CudfHashJoin::addBlockToJoin(DeviceBlock block)
{
    impl->addBlockToJoin(block);
}

__host__ void CudfHashJoin::onBuildPhaseFinish()
{
    guarded("building the hash table of a join", [&] { impl->onBuildPhaseFinish(); });
}

__host__ IJoinedBlock * CudfHashJoin::joinBlock(DeviceBlock block, cuda::stream_ref stream) const
{
    return guarded("joining a block", [&] { return impl->joinBlock(block, stream).release(); });
}

}
