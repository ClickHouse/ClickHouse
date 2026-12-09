#pragma once

#include <Core/Types.h>

#include <functional>
#include <string>
#include <string_view>
#include <vector>


namespace DB
{

/// Redacts the values of sensitive HTTP query-string parameters in a request URI so they are
/// safe to write to logs (system.text_log), OpenTelemetry spans and similar sinks.
///
/// A parameter is considered sensitive when its name contains (case-insensitively) any of:
/// "secret", "password", "passwd", "token", "credential", "signature", "sig", "key".
/// This covers the `param_*` query-parameter binding mechanism (e.g. `param_secret_key`,
/// `param_aws_secret_access_key`), the `password` HTTP parameter, and S3-style
/// `x-amz-*`/`signature` parameters. The value of every matching parameter is replaced with
/// "[HIDDEN]", while names, ordering and all other parameters are preserved so the URI stays
/// useful for debugging. The values of parameters whose percent-decoded name satisfies
/// `is_hidden_parameter` are hidden as well.
///
/// Only the query-string part (after the first '?') is processed; the path is left untouched.
/// If the URI has no query string, the original string is returned unchanged.
String maskSensitiveQueryParametersInURI(
    const String & uri, const std::function<bool(const String &)> & is_hidden_parameter = {});

/// Also accepts strings containing a URI; the first '?' starts the query string and any suffix belongs to it.
std::string maskCredentialsInURI(const std::string & uri);

/// Applies `maskCredentialsInURI` to every string of a JSON text; the bytes of the unchanged strings and of the rest are kept as is.
std::string maskCredentialsInJSONStrings(std::string_view json);

/// Decode a query-string component (a parameter name or value) the same way the server interprets it:
/// HTMLForm::readQuery turns '+' into a space and percent-decodes ('%XX'). A name is classified on
/// this decoded form, otherwise an encoded name like "pass%77ord" (which the server accepts as
/// "password") would slip past the match and leak its value. Tolerant by design: a malformed escape
/// is copied through verbatim and nothing throws, since the result is only matched against, never logged.
String decodeQueryComponent(std::string_view name);

/// Whether a percent-decoded query parameter name belongs to an S3 or GCS presigned URL: `AWSAccessKeyId`, `Signature`,
/// `Expires`, `GoogleAccessId`, or `X-Amz-*`/`X-Goog-*` in any case. `S3::URI` then reads no key from the query.
bool isPresignedURLParameterName(std::string_view name);

/// Returns the credentials in the query string of a URL, each as sent and percent-decoded, so that a text echoing them
/// back can be scrubbed: those of a presigned S3, GCS or Azure SAS URL (SigV4 and SigV2: the signature, the session token
/// and the access key id) and the values of the parameters with a common credential name, the ones
/// `maskSensitiveQueryParametersInURI` hides. Names are matched percent-decoded and case-insensitively. URL metadata such
/// as `X-Amz-Date` is not included. Also returns the userinfo, the user name and the password of the URL, those at least
/// 8 bytes long, as sent and percent-decoded: the userinfo can be a token, and a peer can echo the user name on its own.
Strings urlCredentials(std::string_view uri);

}
