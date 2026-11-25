#pragma once

#include <Interpreters/InDepthNodeVisitor.h>

namespace DB
{

class ActionsMatcher;

}


namespace DB
{

using ActionsVisitor = ConstInDepthNodeVisitor<ActionsMatcher, true>;

}
