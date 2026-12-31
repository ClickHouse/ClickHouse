#pragma once

#include <string>
#include <string_view>

namespace DataLake
{

/// Whether a catalog property or response field with this name may hold a credential, such as the
/// vended storage credentials of an Iceberg REST LoadTableResponse (`s3.secret-access-key`,
/// `s3.session-token`, `gcs.oauth2.token`, `adls.sas-token.<account>`, `adls.auth.shared-key.account.key`,
/// `adls.connection-string.<account>`, `s3.sse.key`). Case-insensitive, and
/// deliberately broad: hiding a value that was not secret only makes a log line less detailed.
bool isSecretCatalogPropertyName(std::string_view name);

/// Returns a JSON catalog response with the value of every field for which
/// `isSecretCatalogPropertyName` is true replaced by "[HIDDEN]", at any depth of objects and
/// arrays, for writing the response to a log. A response that is not valid JSON is never echoed:
/// the result then only states its size.
std::string redactCatalogResponseForLog(const std::string & json_str);

}
