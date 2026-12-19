#include <gtest/gtest.h>

#include <Processors/IProcessor.h>
#include <QueryPipeline/printPipeline.h>

#include <IO/WriteBufferFromString.h>

#include <memory>
#include <vector>

using namespace DB;

namespace
{

class NoPortsProcessor final : public IProcessor
{
public:
    String getName() const override { return "NoPortsProcessor"; }
    Status prepare() override { return Status::Finished; }
};

}

TEST(PrintPipeline, EscapesLabels)
{
    auto processor = std::make_shared<NoPortsProcessor>();
    processor->setDescription(R"dot(x" URL="javascript:alert(1)" y="\)dot");

    {
        WriteBufferFromOwnString out;
        printPipeline(std::vector<IProcessor *>{processor.get()}, out, /*with_profile=*/ true);
        out.finalize();

        const String expected = "[label=\"" + processor->getUniqID() + R"dot(:x\" URL=\"javascript:alert(1)\" y=\"\\\nExecution time: )dot";
        EXPECT_NE(out.str().find(expected), std::string::npos) << out.str();
    }

    {
        WriteBufferFromOwnString out;
        printPipelineCompact(Processors{processor}, out, /*with_header=*/ false);
        out.finalize();

        const String expected = R"dot([label="NoPortsProcessor x\" URL=\"javascript:alert(1)\" y=\"\\"];)dot";
        EXPECT_NE(out.str().find(expected), std::string::npos) << out.str();
    }
}
