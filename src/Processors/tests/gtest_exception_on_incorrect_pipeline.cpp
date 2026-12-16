#include <gtest/gtest.h>

#include <Processors/Sources/SourceFromSingleChunk.h>
#include <Processors/Sinks/NullSink.h>
#include <Processors/Executors/Runtime/V1/PipelineExecutor.h>

#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypesNumber.h>

using namespace DB;
using namespace DB::Runtime::V1;

TEST(Processors, PortsConnected)
{
    auto col = ColumnUInt8::create(1, static_cast<UInt8>(1));
    Columns columns;
    columns.emplace_back(std::move(col));
    Chunk chunk(std::move(columns), 1);

    SharedHeader header = std::make_shared<Block>(Block{ColumnWithTypeAndName(ColumnUInt8::create(), DB::make_intrusive<DataTypeUInt8>(), "x")});

    auto source = std::make_shared<SourceFromSingleChunk>(std::move(header), std::move(chunk));
    auto sink = std::make_shared<NullSink>(source->getPort().getSharedHeader());

    connect(source->getPort(), sink->getPort());

    auto processors = std::make_shared<Processors>();
    processors->emplace_back(std::move(source));
    processors->emplace_back(std::move(sink));

    QueryStatusPtr element;
    PipelineExecutor executor(processors, element);
    executor.execute(1, false);
}

TEST(Processors, PortsNotConnected)
{
    auto col = ColumnUInt8::create(1, static_cast<UInt8>(1));
    Columns columns;
    columns.emplace_back(std::move(col));
    Chunk chunk(std::move(columns), 1);

    SharedHeader header = std::make_shared<Block>(Block{ColumnWithTypeAndName(ColumnUInt8::create(), DB::make_intrusive<DataTypeUInt8>(), "x")});

    auto source = std::make_shared<SourceFromSingleChunk>(std::move(header), std::move(chunk));
    auto sink = std::make_shared<NullSink>(source->getPort().getSharedHeader());

    /// connect(source->getPort(), sink->getPort());

    auto processors = std::make_shared<Processors>();
    processors->emplace_back(std::move(source));
    processors->emplace_back(std::move(sink));

#ifndef DEBUG_OR_SANITIZER_BUILD
    try
    {
        QueryStatusPtr element;
        PipelineExecutor executor(processors, element);
        executor.execute(1, false);
        ASSERT_TRUE(false) << "Should have thrown.";
    }
    catch (DB::Exception & e)
    {
        std::cout << e.displayText() << std::endl;
        ASSERT_TRUE(e.displayText().find("Port is not connected") != std::string::npos) << "Expected 'Port is not connected', got: " << e.displayText();
    }
#endif
}
