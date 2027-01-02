#pragma once

#include <IO/StorageCredentials.h>
#include <Parsers/IAST_fwd.h>

namespace DataLake
{

/// Adds the credentials to the arguments of a table engine, which must have only the location of the table.
void addCredentialsToEngineArgs(DB::ASTs & engine_args, const DB::StorageCredentials & credentials);

}
