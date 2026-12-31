#include <Core/Block.h>
#include <IO/Operators.h>
#include <Common/JSONBuilder.h>
#include <Core/InterpolateDescription.h>
#include <Interpreters/convertFieldToType.h>
#include <Core/SettingsEnums.h>
#include <Common/IntervalKind.h>
#include <Parsers/ASTOrderByElement.h>
#include <Parsers/ASTInterpolateElement.h>
#include <Interpreters/Aliases.h>
#include <Interpreters/ActionsDAG.h>

#include <string_view>


namespace DB
{
    namespace ErrorCodes
    {
        extern const int LOGICAL_ERROR;
    }

    InterpolateDescription::InterpolateDescription(ActionsDAG actions_, const Aliases & aliases)
        : actions(std::move(actions_))
    {
        for (const auto & name_type : actions.getRequiredColumns())
        {
            if (const auto & p = aliases.find(name_type.name); p != aliases.end())
                required_columns_map[p->second->getColumnName()] = name_type;
            else
                required_columns_map[name_type.name] = name_type;
        }

        for (const ColumnWithTypeAndName & column : actions.getResultColumns())
        {
            std::string name = column.name;
            if (const auto & p = aliases.find(name); p != aliases.end())
                name = p->second->getColumnName();

            result_columns_set.insert(name);
            result_columns_order.push_back(name);
        }
    }

    InterpolateDescription::InterpolateDescription(
        ActionsDAG actions_,
        UnorderedMapWithMemoryTracking<std::string, NameAndTypePair> required_columns_map_,
        VectorWithMemoryTracking<std::string> result_columns_order_)
        : actions(std::move(actions_))
        , required_columns_map(std::move(required_columns_map_))
        , result_columns_order(std::move(result_columns_order_))
    {
        /// The set is just the membership view of the order, so it is not carried separately.
        for (const auto & name : result_columns_order)
            result_columns_set.insert(name);
    }

    PositionalInterpolateDescription::PositionalInterpolateDescription(const InterpolateDescriptionPtr & description, const Block & header)
        : actions(description, &description->actions)
    {
        UnorderedMapWithMemoryTracking<std::string_view, size_t> position_by_input_name;
        for (const auto & [column_name, input] : description->required_columns_map)
            position_by_input_name.emplace(input.name, header.getPositionByName(column_name));

        input_positions.reserve(actions->getInputs().size());
        for (const auto * input : actions->getInputs())
        {
            const auto it = position_by_input_name.find(input->result_name);
            if (it == position_by_input_name.end())
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Interpolate description has no source column for the input '{}' of its expression", input->result_name);
            input_positions.push_back(it->second);
        }

        result_positions.reserve(description->result_columns_order.size());
        for (const auto & column_name : description->result_columns_order)
            result_positions.push_back(header.getPositionByName(column_name));

        if (result_positions.size() != actions->getOutputs().size())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Interpolate description has {} result columns, but its expression produces {}",
                result_positions.size(), actions->getOutputs().size());
    }

    void PositionalInterpolateDescription::rebind(const Block & old_header, const Block & new_header)
    {
        for (auto * positions : {&input_positions, &result_positions})
            for (auto & position : *positions)
                position = new_header.getPositionByName(old_header.getByPosition(position).name);
    }
}
