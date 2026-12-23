#include <IO/LinesFromFileDescriptor.h>

#include <base/find_symbols.h>


namespace DB
{

namespace
{

/// The lines are short and are usually read one at a time, when they are typed or sent by another program.
constexpr size_t buffer_size = 4096;

}

LinesFromFileDescriptor::LinesFromFileDescriptor(int fd_)
    : in(fd_, buffer_size)
{
}

bool LinesFromFileDescriptor::readLine(String & line)
{
    line.clear();

    if (ended)
        return false;

    while (!in.eof())
    {
        char * line_end = find_first_symbols<'\n'>(in.position(), in.buffer().end());
        line.append(in.position(), line_end);
        in.position() = line_end;

        if (in.hasPendingData())
        {
            /// The line feed.
            ++in.position();
            return true;
        }
    }

    ended = true;
    return !line.empty();
}

}
