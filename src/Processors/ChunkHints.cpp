#include <Processors/ChunkHints.h>

#include <Common/typeid_cast.h>
#include <Interpreters/ActionsDAG.h>


namespace DB
{

ChunkInfo::Ptr ChunkHints::merge(const ChunkInfo::Ptr & right) const
{
    const auto * right_hints = typeid_cast<const ChunkHints *>(right.get());
    if (!right_hints)
        return right;

    /// A hint holds for the rows of both chunks if both chunks have it.
    auto res = std::make_shared<ChunkHints>();
    for (const auto & [name, hints] : columns)
    {
        const auto * other = right_hints->tryGet(name);
        if (!other)
            continue;

        ColumnHints merged;
        if (hints.range && other->range && hints.range->is_signed == other->range->is_signed)
        {
            merged.range = hints.range;
            merged.range->extend(*other->range);
        }
        res->columns.emplace_back(name, merged);
    }
    return res;
}

ChunkHintsMapping::ChunkHintsMapping(const ActionsDAG & actions)
{
    for (const auto * output : actions.getOutputs())
    {
        const auto * node = output;
        while (node->type == ActionsDAG::ActionType::ALIAS && !node->children.empty())
            node = node->children.front();

        if (node->type == ActionsDAG::ActionType::INPUT)
            passed_columns.emplace_back(node->result_name, output->result_name);
    }
}

void ChunkHintsMapping::apply(Chunk & chunk)
{
    auto & infos = chunk.getChunkInfos();
    auto input = infos.extract<ChunkHints>();
    if (!input)
        return;

    if (input != last_input)
    {
        auto output = std::make_shared<ChunkHints>();
        for (const auto & [input_name, output_name] : passed_columns)
            if (const auto * hints = input->tryGet(input_name))
                output->columns.emplace_back(output_name, *hints);

        last_input = std::move(input);
        last_output = std::move(output);
    }

    if (!last_output->columns.empty())
        infos.add(last_output);
}

}
