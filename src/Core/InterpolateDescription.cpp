#include <Core/InterpolateDescription.h>

#include <Core/Block.h>
#include <Interpreters/ActionsDAG.h>


namespace DB
{

InterpolateDescription::InterpolateDescription(ActionsDAG actions_, const Block & header)
    : actions(std::make_shared<const ActionsDAG>(std::move(actions_)))
{
    input_positions.reserve(actions->getInputs().size());
    for (const auto * input : actions->getInputs())
        input_positions.push_back(header.getPositionByName(input->result_name));

    result_positions.reserve(actions->getOutputs().size());
    for (const auto * output : actions->getOutputs())
        result_positions.push_back(header.getPositionByName(output->result_name));
}

InterpolateDescription::InterpolateDescription(ActionsDAG actions_, ColumnNumbers input_positions_, ColumnNumbers result_positions_)
    : actions(std::make_shared<const ActionsDAG>(std::move(actions_)))
    , input_positions(std::move(input_positions_))
    , result_positions(std::move(result_positions_))
{
}

void InterpolateDescription::rebind(const Block & old_header, const Block & new_header)
{
    for (auto * positions : {&input_positions, &result_positions})
        for (auto & position : *positions)
            position = new_header.getPositionByName(old_header.getByPosition(position).name);
}

}
