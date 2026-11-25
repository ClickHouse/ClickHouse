#pragma once

#include <Interpreters/Context_fwd.h>

namespace DB
{

class IWorkloadEntityStorage;

}


namespace DB
{

std::unique_ptr<IWorkloadEntityStorage> createWorkloadEntityStorage(const ContextMutablePtr & global_context);

}
