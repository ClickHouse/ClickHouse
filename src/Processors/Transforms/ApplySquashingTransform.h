#pragma once
#include <Processors/Transforms/ExceptionKeepingTransform.h>

namespace DB
{

class ApplySquashingTransform final : public ExceptionKeepingTransform
{
public:
    explicit ApplySquashingTransform(SharedHeader header);

    String getName() const override { return "ApplySquashingTransform"; }

    void work() override;

protected:
    void onConsume(Chunk chunk) override;

    GenerateResult onGenerate() override;

private:
    Chunk cur_chunk;
};

}
