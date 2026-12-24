#pragma once

#include <base/types.h>


namespace DB::Bzip2
{

/** The lengths of the codes of a Huffman code for the given frequencies of the symbols, not longer than `max_length`.
  *
  * The result is the same as that of the function `BZ2_hbMakeCodeLengths` of libbzip2, which matters when there are
  * several optimal codes: the ties are resolved by the order of the operations on the heap, and the limit of the length
  * is reached by halving the frequencies and building the code again.
  * A symbol with zero frequency is counted as if it had the frequency one.
  */
void makeCodeLengths(UInt8 * lengths, const UInt32 * frequencies, UInt32 alphabet_size, UInt32 max_length);

}
