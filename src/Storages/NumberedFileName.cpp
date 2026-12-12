#include <Storages/NumberedFileName.h>

namespace DB
{

size_t getSequenceNumberPositionInFileName(const std::string & path)
{
    /// The name of the file ends at the first dot after the last slash.
    /// When there is no slash (a top-level object key), the whole string is the name.
    size_t last_slash_pos = path.find_last_of('/');
    size_t name_pos = last_slash_pos == std::string::npos ? 0 : last_slash_pos + 1;
    size_t pos = path.find_first_of('.', name_pos);
    if (pos == std::string::npos)
        return path.size();
    return pos;
}

std::string addSequenceNumberToFileName(const std::string & path, size_t sequence_number)
{
    size_t pos = getSequenceNumberPositionInFileName(path);
    return path.substr(0, pos) + "." + std::to_string(sequence_number) + path.substr(pos);
}

NumberedFileNames getNumberedFileNames(const std::string & path)
{
    return {
        .getName = [path](size_t sequence_number) { return addSequenceNumberToFileName(path, sequence_number); },
    };
}

}
