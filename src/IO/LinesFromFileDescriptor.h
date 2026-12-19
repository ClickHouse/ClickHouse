#pragma once

#include <IO/ReadBufferFromFileDescriptor.h>
#include <base/types.h>


namespace DB
{

/// Reads a descriptor (usually the standard input) line by line, the way `std::getline` reads `std::cin`:
/// - a line ends with a line feed, which is not stored; a carriage return before it is left in the line;
/// - the last line may have no line feed;
/// - zero bytes are kept;
/// - the end of the input is remembered: once it is reached, the descriptor is not read again,
///   so a terminal does not wait for more input after it.
///
/// The descriptor is read in portions, so more than one line can be taken from it at once:
/// do not read the same descriptor in another way after that.
class LinesFromFileDescriptor
{
public:
    explicit LinesFromFileDescriptor(int fd_);

    /// Returns false if there are no more lines.
    bool readLine(String & line);

private:
    ReadBufferFromFileDescriptor in;
    bool ended = false;
};

}
