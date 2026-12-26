#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Common/QueueWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Processors/IProcessor.h>
#include <Processors/Port.h>


namespace DB
{

class Block;

/** Has arbitrary non zero number of inputs and arbitrary non zero number of outputs.
  * All of them have the same structure.
  *
  * Pulls data from arbitrary input (whenever it is ready) and pushes it to arbitrary output (whenever it is not full).
  * Doesn't do any heavy calculations.
  * Doesn't preserve an order of data.
  *
  * Examples:
  * - union data from multiple inputs to single output - to serialize data that was processed in parallel.
  * - split data from single input to multiple outputs - to allow further parallel processing.
  */
class ResizeProcessor final : public IProcessor
{
public:
    ResizeProcessor(SharedHeader header, size_t num_inputs, size_t num_outputs);

    String getName() const override { return "Resize"; }

    /// A pure router: chunks are forwarded whole, previews included (see `QueryResultPreview.h`).
    bool supportsQueryResultPreviews() const override { return true; }
    Status prepare(const UpdatedInputPorts &, const UpdatedOutputPorts &) override;

private:
    InputPorts::iterator current_input;
    OutputPorts::iterator current_output;

    size_t num_finished_inputs = 0;
    size_t num_finished_outputs = 0;
    QueueWithMemoryTracking<OutputPort *> waiting_outputs;
    QueueWithMemoryTracking<InputPort *> inputs_with_data;
    bool initialized = false;
    bool is_reading_started = false;

    enum class OutputStatus : uint8_t
    {
        NotActive,
        NeedData,
        Finished,
    };

    enum class InputStatus : uint8_t
    {
        NotActive,
        HasData,
        Finished,
    };

    UnorderedMapWithMemoryTracking<const InputPort *, InputStatus> input_status;
    UnorderedMapWithMemoryTracking<const OutputPort *, OutputStatus> output_status;
};

/// This is an analog of ResizeProcessor, but it tries to bind one specific input to one specific output.
/// This is an attempt to keep thread locality of data, but support rebalance when some inputs are finished earlier.
/// Usually, it's N to N mapping. Probably, we can simplify the implementation because of it.
class StrictResizeProcessor final : public IProcessor
{
public:
    /// TODO Check that there is non zero number of inputs and outputs.
    StrictResizeProcessor(SharedHeader header, size_t num_inputs, size_t num_outputs)
        : IProcessor(InputPorts(num_inputs, header), OutputPorts(num_outputs, header))
        , current_input(inputs.begin())
        , current_output(outputs.begin())
    {
    }

    StrictResizeProcessor(InputPorts inputs_, OutputPorts outputs_)
        : IProcessor(std::move(inputs_), std::move(outputs_))
        , current_input(inputs.begin())
        , current_output(outputs.begin())
    {
    }

    String getName() const override { return "StrictResize"; }

    /// A pure router: chunks are forwarded whole, previews included (see `QueryResultPreview.h`).
    bool supportsQueryResultPreviews() const override { return true; }
    Status prepare(const UpdatedInputPorts &, const UpdatedOutputPorts &) override;

private:
    InputPorts::iterator current_input;
    OutputPorts::iterator current_output;

    size_t num_finished_inputs = 0;
    size_t num_finished_outputs = 0;
    QueueWithMemoryTracking<InputPort *> disabled_input_ports;
    QueueWithMemoryTracking<OutputPort *> waiting_outputs;
    bool initialized = false;

    enum class OutputStatus : uint8_t
    {
        NotActive,
        NeedData,
        Finished,
    };

    enum class InputStatus : uint8_t
    {
        NotActive,
        NeedData,
        Finished,
    };

    struct InputPortState
    {
        InputStatus status;
        OutputPort * waiting_output;
    };

    struct OutputPortState
    {
        OutputStatus status = OutputStatus::NotActive;
        /// Whether the port is currently sitting in `waiting_outputs`. An output must be enqueued
        /// at most once, otherwise it can be handed out to two different inputs at the same time.
        bool is_waiting = false;
    };

    UnorderedMapWithMemoryTracking<const InputPort *, InputPortState> input_port_state;
    UnorderedMapWithMemoryTracking<const OutputPort *, OutputPortState> output_port_state;

    /// This field contained chunks which were read for output which had became finished while reading was happening.
    /// They will be pushed to any next waiting output.
    VectorWithMemoryTracking<Port::Data> abandoned_chunks;
};

/// One input and two outputs. Pushes a chunk to the second output only when the first output cannot take it.
class OverflowProcessor final : public IProcessor
{
public:
    explicit OverflowProcessor(SharedHeader header);

    String getName() const override { return "Overflow"; }
    Status prepare() override;
};

/// N inputs and N outputs. Output i takes the chunks of the input that gave it its last chunk (at first input i) until that input
/// finishes, then sticks to the input of the oldest chunk. An input is needed only while a waiting output sticks to it, or while
/// a waiting output has no unfinished input to stick to.
class StickyResizeProcessor final : public IProcessor
{
public:
    StickyResizeProcessor(SharedHeader header, size_t num_streams);

    String getName() const override { return "StickyResize"; }
    Status prepare(const UpdatedInputPorts &, const UpdatedOutputPorts &) override;

private:
    struct InputState
    {
        InputPort * port = nullptr;
        UInt64 data_order = 0;
        bool has_data = false;
        bool finished = false;
        bool needed = false;
        bool wanted = false;
    };

    struct OutputState
    {
        OutputPort * port = nullptr;
        size_t source = 0;
        bool waiting = false;
        bool finished = false;
    };

    void updateInput(size_t input_number);
    size_t oldestInputWithData() const;
    void updateNeeded();

    VectorWithMemoryTracking<InputState> inputs_state;
    VectorWithMemoryTracking<OutputState> outputs_state;
    UnorderedMapWithMemoryTracking<const InputPort *, size_t> input_index;
    UnorderedMapWithMemoryTracking<const OutputPort *, size_t> output_index;
    VectorWithMemoryTracking<size_t> waiting_outputs;
    UInt64 data_counter = 0;
    size_t num_finished_inputs = 0;
    size_t num_finished_outputs = 0;
};

}
