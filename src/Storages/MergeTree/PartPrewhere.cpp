#include <Storages/MergeTree/PartPrewhere.h>

#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <Functions/IFunction.h>
#include <Functions/logical.h>

#include <algorithm>

namespace DB
{

namespace
{

bool isAndFunction(const ActionsDAG::Node & node)
{
    return node.type == ActionsDAG::ActionType::FUNCTION && node.function_base && node.function_base->getName() == "and";
}

void flattenConjunction(const ActionsDAG::Node & conjunction, ActionsDAG::NodeRawConstPtrs & conjuncts)
{
    for (const auto * child : conjunction.children)
    {
        if (isAndFunction(*child))
            flattenConjunction(*child, conjuncts);
        else
            conjuncts.push_back(child);
    }
}

}

ActionsDAG::NodeRawConstPtrs getPrewhereConjuncts(const ActionsDAG::Node & root)
{
    ActionsDAG::NodeRawConstPtrs conjuncts;
    if (const auto * condition = root.getWithoutAlias(); isAndFunction(*condition))
        flattenConjunction(*condition, conjuncts);
    else
        conjuncts.push_back(&root);
    return conjuncts;
}

ActionsDAG::NodeMapping replaceInput(ActionsDAG & dag, const String & name, const ActionsDAG & expression)
{
    if (!std::ranges::contains(dag.getInputs(), name, &ActionsDAG::Node::result_name))
        return {};

    const size_t num_outputs = dag.getOutputs().size();

    /// `mergeInplace` connects the inputs of `dag` to the outputs of `expression` by name. So the inputs of the
    /// expression are its outputs too, then `dag` shares them instead of having the same inputs twice.
    auto result = expression.clone();
    for (const auto * expression_input : result.getInputs())
        result.getOutputs().push_back(expression_input);

    ActionsDAG::NodeMapping replaced_inputs;
    result.mergeInplace(std::move(dag), replaced_inputs, /*remove_dangling_inputs=*/ true);
    dag = std::move(result);

    /// The outputs of the expression that `dag` does not use are appended.
    dag.getOutputs().resize(num_outputs);
    return replaced_inputs;
}

PartPrewhereRewriter::PartPrewhereRewriter(const PrewhereInfo & query_prewhere_info_)
    : query_prewhere_info(query_prewhere_info_)
    , actions(query_prewhere_info.prewhere_actions.clone())
    , root(&actions.findInOutputs(query_prewhere_info.prewhere_column_name))
    , conjuncts(getPrewhereConjuncts(*root))
{
}

void PartPrewhereRewriter::replaceInput(const String & name, const ActionsDAG & expression)
{
    const auto replaced_inputs = DB::replaceInput(actions, name, expression);
    auto update = [&](const ActionsDAG::Node *& node)
    {
        if (auto it = replaced_inputs.find(node); it != replaced_inputs.end())
            node = it->second;
    };

    update(root);
    std::ranges::for_each(conjuncts, update);
}

std::optional<PartPrewhereRewriter::Result> PartPrewhereRewriter::build(const ContextPtr & context) &&
{
    Result result;
    NameSet remaining_inputs;
    auto & outputs = actions.getOutputs();

    if (conjuncts.empty())
    {
        if (!query_prewhere_info.remove_prewhere_column)
            return {};

        for (const auto * output : outputs)
        {
            if (output == root)
                continue;
            if (output->type != ActionsDAG::ActionType::INPUT)
                return {};
            remaining_inputs.insert(output->result_name);
        }
    }
    else
    {
        /// Only a PREWHERE column that is not removed has to keep its type and the values 0 and 1 that `and` returns.
        const bool keep_column = !query_prewhere_info.remove_prewhere_column;
        const ActionsDAG::Node * new_root = conjuncts.front();
        if (conjuncts.size() > 1)
        {
            /// Not under a new alias or a cast if possible, because then the condition may be not split into steps.
            const auto * condition = root->getWithoutAlias();
            new_root = &actions.addFunction(createInternalFunctionAndOverloadResolver(), conjuncts, condition->result_name);
            if (keep_column && !new_root->result_type->equals(*root->result_type))
                new_root = &actions.addCast(*new_root, root->result_type, {}, context);
        }
        else if (keep_column || !isUInt8(removeLowCardinalityAndNullable(new_root->result_type)))
        {
            new_root = &actions.addBooleanCondition(*new_root, root->result_type, context);
        }

        if (new_root != root && (new_root->result_name != root->result_name || root->type == ActionsDAG::ActionType::ALIAS))
            new_root = &actions.addAlias(*new_root, root->result_name);

        std::ranges::replace(outputs, root, new_root);
        actions.removeUnusedActions(/*allow_remove_inputs=*/ true, /*allow_constant_folding=*/ false);

        for (const auto * input : actions.getInputs())
            remaining_inputs.insert(input->result_name);

        result.prewhere_info = std::make_shared<PrewhereInfo>(std::move(actions), query_prewhere_info.prewhere_column_name);
        result.prewhere_info->remove_prewhere_column = query_prewhere_info.remove_prewhere_column;
        result.prewhere_info->need_filter = query_prewhere_info.need_filter;
    }

    NameSet query_inputs;
    for (const auto * input : query_prewhere_info.prewhere_actions.getInputs())
    {
        query_inputs.insert(input->result_name);
        if (!remaining_inputs.contains(input->result_name))
            result.removed_inputs.insert(input->result_name);
    }

    if (result.prewhere_info)
        for (const auto * input : result.prewhere_info->prewhere_actions.getInputs())
            if (!query_inputs.contains(input->result_name))
                result.added_inputs.push_back(input->result_name);
    return result;
}

}
