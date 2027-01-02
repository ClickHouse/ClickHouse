#include <gtest/gtest.h>

#include <atomic>
#include <thread>

#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypesNumber.h>
#include <Processors/Port.h>
#include <Processors/Transforms/FillingTransform.h>
#include <Common/assert_cast.h>
#include <base/scope_guard.h>

using namespace DB;

/// The interleavings below cannot be reproduced reliably from SQL, hence a processor-level test.

namespace
{

SharedHeader makeHeader()
{
    return std::make_shared<const Block>(Block{ColumnWithTypeAndName(DB::make_intrusive<DataTypeUInt64>(), "x")});
}

/// ORDER BY x WITH FILL FROM 0 TO 5
SortDescription makeSortDescription()
{
    FillColumnDescription fill_description;
    fill_description.fill_from = Field(UInt64(0));
    fill_description.fill_to = Field(UInt64(5));
    fill_description.fill_step = Field(UInt64(1));

    SortDescription sort_description;
    sort_description.emplace_back(
        "x", /*direction_=*/ 1, /*nulls_direction_=*/ 1, /*collator_=*/ nullptr, /*with_fill_=*/ true, fill_description);
    return sort_description;
}

/// Owns the ports that the tests drive directly, its `prepare` is never called.
class PortOwner final : public IProcessor
{
public:
    PortOwner(InputPorts inputs_, OutputPorts outputs_)
        : IProcessor(std::move(inputs_), std::move(outputs_))
    {
    }

    String getName() const override { return "PortOwner"; }
    Status prepare() override { return Status::Finished; }
};

struct FillingFixture
{
    FillingFixture()
    {
        connect(upstream_port, transform.getInputPort());
        connect(transform.getOutputPort(), downstream_port);
    }

    SharedHeader header = makeHeader();
    SortDescription sort_description = makeSortDescription();
    FillingTransform transform{
        header, sort_description, sort_description, /*interpolate_description_=*/ nullptr,
        /*use_with_fill_by_sorting_prefix_=*/ false, /*process_list_element_=*/ nullptr};

    PortOwner upstream{InputPorts{}, OutputPorts(1, header)};
    PortOwner downstream{InputPorts(1, header), OutputPorts{}};
    OutputPort & upstream_port = upstream.getOutputs().front();
    InputPort & downstream_port = downstream.getInputs().front();
};

Chunk makeChunk(UInt64 value)
{
    Columns columns;
    columns.emplace_back(ColumnUInt64::create(1, value));
    return Chunk(std::move(columns), 1);
}

std::vector<UInt64> pullValues(InputPort & port)
{
    auto chunk = port.pull();
    const auto & data = assert_cast<const ColumnUInt64 &>(*chunk.getColumns().front()).getData();
    return {data.begin(), data.end()};
}

}

TEST(FillingTransform, GeneratesSuffixWhenInputFinishesDuringPrepare)
{
    std::atomic<OutputPort *> port_to_finish{nullptr};
    std::atomic<bool> stop{false};

    std::thread upstream_thread([&]
    {
        while (!stop)
        {
            if (auto * port = port_to_finish.load())
            {
                port->finish();
                port_to_finish = nullptr;
            }
        }
    });
    SCOPE_EXIT({
        stop = true;
        upstream_thread.join();
    });

    /// A transform that checks the input twice in one `prepare` loses the suffix about once in 10000 iterations.
    for (size_t i = 0; i < 100000; ++i)
    {
        FillingFixture filling;
        filling.downstream_port.setNeeded();
        ASSERT_EQ(filling.transform.prepare(), IProcessor::Status::NeedData);

        port_to_finish = &filling.upstream_port;

        IProcessor::Status status = IProcessor::Status::NeedData;
        while (status == IProcessor::Status::NeedData)
            status = filling.transform.prepare();

        /// The port must outlive `finish`.
        while (port_to_finish)
            ;

        ASSERT_EQ(status, IProcessor::Status::Ready) << "iteration " << i;
        filling.transform.work();

        ASSERT_EQ(filling.transform.prepare(), IProcessor::Status::PortFull);
        ASSERT_EQ(pullValues(filling.downstream_port), (std::vector<UInt64>{0, 1, 2, 3, 4}));
        ASSERT_EQ(filling.transform.prepare(), IProcessor::Status::Finished);
        ASSERT_TRUE(filling.downstream_port.isFinished());
    }
}

TEST(FillingTransform, KeepsLastChunkWhenOutputIsNotNeededAtEndOfInput)
{
    FillingFixture filling;
    filling.downstream_port.setNeeded();
    ASSERT_EQ(filling.transform.prepare(), IProcessor::Status::NeedData);

    filling.upstream_port.push(makeChunk(0));
    filling.upstream_port.finish();
    ASSERT_EQ(filling.transform.prepare(), IProcessor::Status::Ready);
    filling.transform.work();

    filling.downstream_port.setNotNeeded();
    ASSERT_EQ(filling.transform.prepare(), IProcessor::Status::PortFull);

    filling.downstream_port.setNeeded();
    ASSERT_EQ(filling.transform.prepare(), IProcessor::Status::PortFull);
    ASSERT_EQ(pullValues(filling.downstream_port), (std::vector<UInt64>{0}));

    ASSERT_EQ(filling.transform.prepare(), IProcessor::Status::Ready);
    filling.transform.work();
    ASSERT_EQ(filling.transform.prepare(), IProcessor::Status::PortFull);
    ASSERT_EQ(pullValues(filling.downstream_port), (std::vector<UInt64>{1, 2, 3, 4}));
    ASSERT_EQ(filling.transform.prepare(), IProcessor::Status::Finished);
}
