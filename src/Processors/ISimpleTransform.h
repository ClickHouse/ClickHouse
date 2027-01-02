#pragma once

#include <Processors/Chunk.h>
#include <Processors/IProcessor.h>
#include <Processors/Port.h>

namespace DB
{

/** Has one input and one output.
  * Simply pull a block from input, transform it, and push it to output.
  */
class ISimpleTransform : public IProcessor
{
protected:
    InputPort & input;
    OutputPort & output;

    Port::Data input_data;
    Port::Data output_data;
    bool has_input = false;
    bool has_output = false;
    bool no_more_data_needed = false;
    bool drop_output = false;
    bool keep_output = false;
    const bool skip_empty_chunks;

    /// Set input port NotNeeded after chunk was pulled.
    /// Input port will become needed again only after data was transformed.
    /// This allows to escape caching chunks in input port, which can lead to uneven data distribution.
    bool set_input_not_needed_after_read = true;

    virtual void transform(Chunk & input_chunk, Chunk & output_chunk)
    {
        transform(input_chunk);
        output_chunk.swap(input_chunk);
    }

    virtual bool needInputData() const { return true; }
    void stopReading() { no_more_data_needed = true; }

    /// Push nothing for the current input chunk, regardless of `skip_empty_chunks`.
    /// Called from `transform`.
    void dropOutput() { drop_output = true; }
    /// Push the output chunk for the current input chunk even if it is empty (it has neither rows
    /// nor columns), regardless of `skip_empty_chunks`. Called from `transform`.
    void keepOutput() { keep_output = true; }
    /// Called by `prepare` when the output is finished. By default, stops reading the input.
    virtual Status prepareOnOutputFinished();

public:
    ISimpleTransform(Block input_header_, Block output_header_, bool skip_empty_chunks_);
    ISimpleTransform(SharedHeader input_header_, SharedHeader output_header_, bool skip_empty_chunks_);

    virtual void transform(Chunk &) = 0;
    virtual void transform(std::exception_ptr &) {}

    Status prepare() override;
    void work() override;

    virtual void onFinish() {}

    InputPort & getInputPort() { return input; }
    OutputPort & getOutputPort() { return output; }

    void setInputNotNeededAfterRead(bool value) { set_input_not_needed_after_read = value; }

    /// Remove `Sparse` and `Replicated` representations from the output chunks.
    void setRemoveSpecialRepresentations() { remove_special_representations = true; }

private:
    bool remove_special_representations = false;
};

}
