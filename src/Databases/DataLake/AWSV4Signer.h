#pragma once

#include "config.h"

#if USE_AVRO && USE_SSL && USE_AWS_S3

#include <Core/Types.h>
#include <IO/AWS/Credentials.h>
#include <IO/HTTPHeaderEntries.h>
#include <Poco/URI.h>

namespace DataLake
{

/// Signs a request, which is going to be sent with `ReadWriteBufferFromHTTP`, with the Signature Version 4 of AWS.
/// The headers of the request, `extra_headers`, are signed together with `host` and with the hash of `payload`.
/// `out_headers` gets the headers of the signed request: `extra_headers` and the ones of the signature
/// (`authorization`, `x-amz-date`, `x-amz-content-sha256`, and `x-amz-security-token` of temporary credentials),
/// without `host`, which `ReadWriteBufferFromHTTP` sets from the URI.
void signRequestWithAWSV4(
    const String & method,
    const Poco::URI & uri,
    const DB::HTTPHeaderEntries & extra_headers,
    const String & payload,
    const DB::AWS::Credentials & credentials,
    const String & region,
    const String & service,
    DB::HTTPHeaderEntries & out_headers);

}

#endif
