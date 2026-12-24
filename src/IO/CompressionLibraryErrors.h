#pragma once

#include <IO/Bzip2/Bzip2.h>
#include <IO/LZMA/LZMA.h>

#include <string>

namespace DB
{

/// The messages contain the names of the corresponding errors of libbzip2, because they are widely known.
std::string bzip2ErrorToString(Bzip2::Status status);
/// The data error and the buffer error have different meanings in encoders and decoders.
/// The messages contain the names of the corresponding errors of liblzma, because they are widely known.
std::string lzmaErrorToString(LZMA::Status status, bool is_encoder);

}
