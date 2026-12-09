#include <Processors/Port.h>
#include <Processors/IProcessor.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

void connect(OutputPort & output, InputPort & input, bool reconnect)
{
    if (!reconnect && input.state)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Port is already connected, (header: [{}])", input.header->dumpStructure());

    if (!reconnect && output.state)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Port is already connected, (header: [{}])", output.header->dumpStructure());

    auto out_name = output.processor ? output.getProcessor().getName() : "null";
    auto in_name = input.processor ? input.getProcessor().getName() : "null";

    assertCompatibleHeader(output.getHeader(), input.getHeader(), fmt::format("function connect between {} and {}", out_name, in_name));

    /// Allocate before linking the ports, so that a failed allocation leaves them disconnected.
    auto state = std::make_shared<Port::State>();
    input.output_port = &output;
    output.input_port = &input;
    input.state = state;
    output.state = std::move(state);
}

void disconnect(OutputPort & output, InputPort & input)
{
    if (output.input_port != &input || input.output_port != &output)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot disconnect ports that are not connected to each other");

    /// Disconnect from pipeline edges
    input.update_info = nullptr;
    output.update_info = nullptr;
    input.round_updates_channel.disconnect();
    output.round_updates_channel.disconnect();

    /// Disconnect from each other
    input.output_port = nullptr;
    output.input_port = nullptr;

    /// Reset shared State on both sides
    input.state.reset();
    output.state.reset();
}

}
