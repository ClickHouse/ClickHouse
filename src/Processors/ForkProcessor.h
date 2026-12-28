#pragma once

#include <Processors/IProcessor.h>


namespace DB
{

class Block;

/** Has one input and arbitrary non zero number of outputs.
  * All of them have the same structure.
  *
  * Pulls data input and copies it to every output.
  * You may have heard about it under the name 'tee'.
  *
  * Doesn't do any heavy calculations.
  * Preserves an order of data.
  */
class ForkProcessor final : public IProcessor
{
public:
    ForkProcessor(const Block & header, size_t num_outputs, bool wait_for_outputs_ = false);

    String getName() const override { return "Fork"; }

    Status prepare() override;

    bool requiresAllOutputsPushable() const override { return true; }

    InputPort & getInputPort() { return inputs.front(); }

private:
    /// Ask for the next chunk only when every output can take it.
    const bool wait_for_outputs;
};

}


