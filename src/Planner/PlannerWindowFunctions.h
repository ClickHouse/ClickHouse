#pragma once

#include <Analyzer/QueryNode.h>
#include <Analyzer/WindowNode.h>
#include <Core/SortDescription.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/WindowDescription.h>
#include <Planner/PlannerContext.h>

namespace DB
{

/// Extract window descriptions from window function nodes
std::vector<WindowDescription> extractWindowDescriptions(const QueryTreeNodes & window_function_nodes, const PlannerContext & planner_context);

/** Try to sort window descriptions in such an order that the window with the longest
  * sort description goes first, and all window that use its prefixes follow.
  */
void sortWindowDescriptions(std::vector<WindowDescription> & window_descriptions);

/// Add the bound columns of the RANGE OFFSET frame of a window to the actions before the window.
/// A bound column is the ORDER BY key shifted by the offset constant, which is taken from the window node.
void addRangeBounds(ActionsDAG & before_window_actions, const WindowDescription & window_description, const WindowNode & window_node, const ContextPtr & context);

}
