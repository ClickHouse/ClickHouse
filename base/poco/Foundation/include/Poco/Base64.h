//
// Base64.h
//
// Library: Foundation
// Package: Streams
// Module:  Base64
//
// Base64 encoding and decoding of strings.
//
// SPDX-License-Identifier:	BSL-1.0
//


#ifndef Foundation_Base64_INCLUDED
#define Foundation_Base64_INCLUDED


#include <optional>
#include <string>
#include <string_view>
#include "Poco/Foundation.h"


namespace Poco
{


enum Base64EncodingOptions
{
    BASE64_URL_ENCODING = 0x01,
    /// Use the URL and filename-safe alphabet,
    /// replacing '+' with '-' and '/' with '_'.

    BASE64_NO_PADDING = 0x02,
    /// Do not append padding characters ('=') at end.

    BASE64_STRICT = 0x04
    /// Require canonical input. Reject whitespace, misplaced or incomplete padding,
    /// a one-character trailing group, and nonzero unused bits.
    /// With BASE64_NO_PADDING either canonical padded or unpadded input is accepted.
};


Foundation_API std::string base64Encode(std::string_view decoded, int options = 0);
/// Returns the Base64 encoding of the given bytes, in one line.
///
/// With BASE64_NO_PADDING the result has no padding characters at its end.

Foundation_API std::string base64Decode(std::string_view encoded, int options = 0);
/// Decodes Base64 text, which is read in groups of four characters.
///
/// Whitespace between the characters is skipped, unless BASE64_URL_ENCODING is given.
/// A trailing group of fewer than two characters is ignored. A trailing group of two
/// or three characters is accepted only with BASE64_NO_PADDING. Decoding does not stop
/// at a group that ends with padding.
///
/// Throws a DataFormatException for a character that is not in the alphabet,
/// and for an incomplete trailing group without BASE64_NO_PADDING.
/// With BASE64_STRICT, throws a DataFormatException for noncanonical input.

Foundation_API std::optional<std::string> tryBase64Decode(std::string_view encoded, int options = 0);
/// Like base64Decode, but returns an empty optional for malformed input.


} // namespace Poco


#endif // Foundation_Base64_INCLUDED
