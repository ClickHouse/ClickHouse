#pragma once
#include <Processors/Transforms/SortingTransform.h>

namespace DB
{

/** Takes stream already sorted by `x` and finishes sorting it by (`x`, `y`).
 *  During sorting only chunks with rows that equal by `x` saved in RAM.
 * */
class FinishSortingTransform final : public SortingTransform
{
public:
    /// limit - if not 0, allowed to return just first 'limit' rows in sorted order.
    FinishSortingTransform(
        SharedHeader header,
        const PositionalSortDescription & description_sorted_,
        const PositionalSortDescription & description_to_sort_,
        size_t max_merged_block_size_,
        UInt64 limit_,
        bool increase_sort_description_compile_attempts);

    String getName() const override { return "FinishSortingTransform"; }

protected:
    void consume(Chunk chunk) override;
    void generate() override;

private:
    PositionalSortDescription sorted_prefix;

    Chunk tail_chunk;
};

}
