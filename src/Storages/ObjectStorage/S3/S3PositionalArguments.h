#pragma once

#include <Core/Types.h>
#include <Parsers/IAST_fwd.h>

namespace DB
{

/// Whether the positional S3 arguments read this value as `NOSIGN`.
bool isS3NoSignArgument(const String & value);

/// Whether the positional S3 arguments read this value as a format.
bool isS3FormatArgument(const String & value);

/// Appends the credentials to the S3 arguments `args`, which hold only the URL. When the short form
/// `url, access_key_id, secret_access_key[, session_token]` would read a value as `NOSIGN` or a format, which would
/// lose the credentials and show the secret, the long form that reads no value is written instead:
/// `url, access_key_id, secret_access_key, session_token, 'auto', 'auto'[, 'auto']`.
void addS3CredentialArguments(
    ASTs & args, const String & access_key_id, const String & secret_access_key, const String & session_token, bool with_structure);

}
