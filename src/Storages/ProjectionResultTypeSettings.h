#pragma once

#include <Interpreters/Context_fwd.h>

namespace DB
{

/// Sets the server values of the settings that change the result type of a function, which a projection is analyzed with.
void setServerSettingsOfResultTypes(const ContextMutablePtr & context);

}
