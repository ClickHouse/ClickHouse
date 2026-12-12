#pragma once

#include <base/types.h>

namespace DB::MongoDB
{

/// Prepares a password for SCRAM-SHA-256 with the SASLprep profile of stringprep (RFC 4013), for a stored string:
/// maps the non-ASCII spaces to the space, removes the characters that are "commonly mapped to nothing",
/// rejects prohibited and unassigned characters and wrong mixes of text directions, and normalizes to the form KC.
///
/// Printable ASCII is returned as is. Anything else needs Unicode normalization, which is done by ICU.
/// Throws `BAD_ARGUMENTS` if the password cannot be prepared, and `SUPPORT_IS_DISABLED` if it is not
/// printable ASCII and ClickHouse is built without ICU.
String saslPrep(const String & password);

}
