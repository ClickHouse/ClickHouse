#pragma once

#include <Core/Names.h>


namespace DB
{

class IFunctionBase;

/// The names `formatRow` and `formatRowNoNewline` write for their arguments, nullptr for any other function.
const Names * tryGetFormatRowArgumentNames(const IFunctionBase & function);

}
