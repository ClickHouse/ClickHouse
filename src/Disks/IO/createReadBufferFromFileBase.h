#pragma once

#include <memory>
#include <string>
#include <IO/ReadBufferFromFileBase.h>


namespace DB
{
struct ReadSettings;
class PageCache;
using PageCachePtr = std::shared_ptr<PageCache>;

/** Create an object to read data from a file.
  *
  * @param read_hint - the number of bytes to read hint
  * @param file_size - size of the file if known. Only a hint: the file can be replaced before it is opened.
  */
std::unique_ptr<ReadBufferFromFileBase> createReadBufferFromFileBase(
    const std::string & filename,
    const ReadSettings & settings,
    std::optional<size_t> read_hint = {},
    std::optional<size_t> file_size = {},
    int flags_ = -1,
    char * existing_memory = nullptr);
}
