#pragma once

#include <Common/AbslFlatHashMap.h>
#include <Interpreters/ActionsDAG.h>
#include <Storages/MergeTree/MergeTreeIndices.h>

namespace DB::QueryPlanOptimizations
{

using NodesReplacementMap = AbslFlatHashMap<const ActionsDAG::Node *, const ActionsDAG::Node *>;

struct TextIndexReadInfo
{
    MergeTreeIndexConditionPtr condition;
    const MergeTreeIndexWithCondition * index = nullptr;
    /// Keeps the index helper alive, `condition` holds a non-owning pointer into its tokenizer.
    MergeTreeIndexPtr index_helper = nullptr;
    bool is_materialized = false;
    bool is_fully_materialized = false;
};

using TextIndexReadInfos = AbslFlatHashMap<String, TextIndexReadInfo>;

/// A rebuilt node keeps its name, because the steps above look it up by name.
const ActionsDAG::Node * replaceNodes(ActionsDAG & dag, const ActionsDAG::Node * node, NodesReplacementMap & replacements);

}
