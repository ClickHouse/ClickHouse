#pragma once

#include <Interpreters/ActionsMatcher.h>
#include <Parsers/InDepthNodeVisitor.h>

namespace DB
{

using ActionsVisitor = ConstInDepthNodeVisitor<ActionsMatcher, true>;

}
