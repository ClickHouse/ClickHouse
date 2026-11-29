#pragma once

#include <IO/LZMA/LZMA.h>

#include <string>

namespace DB
{

/// bzip2 has no counterpart of zlib's zError() for its return codes.
std::string bzip2ErrorToString(int code);
/// The data error and the buffer error have different meanings in encoders and decoders.
/// The messages contain the names of the corresponding errors of liblzma, because they are widely known.
std::string lzmaErrorToString(LZMA::Status status, bool is_encoder);

}
