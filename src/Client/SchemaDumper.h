#pragma once

#include <base/types.h>
#include <Interpreters/Context_fwd.h>

namespace DB
{

class IServerConnection;
struct ConnectionTimeouts;
class ClientInfo;
class WriteBuffer;

/// Writes dependency-ordered CREATE statements to `out` or one file per database in `output_dir`.
/// Empty `databases` selects every non-predefined database except `exclude_databases`.
void dumpDatabaseSchema(
    IServerConnection & connection,
    const ConnectionTimeouts & timeouts,
    const ClientInfo & client_info,
    ContextPtr context,
    const String & databases,
    const String & exclude_databases,
    const String & output_dir,
    WriteBuffer & out,
    WriteBuffer & err);

}
