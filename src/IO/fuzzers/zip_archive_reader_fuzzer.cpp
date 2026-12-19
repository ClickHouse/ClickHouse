#include <IO/Archives/ZipArchiveReader.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/SeekableReadBuffer.h>
#include <Common/CurrentThread.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>
#include <base/unit.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <string_view>


/** Reads arbitrary data as a zip archive with `ZipArchiveReader`: the central directory, then every file in it,
  * through the same chain of buffers (a range of the archive, decryption, decompression) that `file`, `s3`
  * and `RESTORE` use for `.zip` archives.
  *
  * The first byte of the input is not a part of the archive:
  * bit 0 sets the password `password`, so the traditional PKWARE and the AES decryption are reached;
  * bit 1 reads every file a second time after a seek to its middle and a seek back to its beginning.
  */

using namespace DB;

extern "C" int LLVMFuzzerInitialize(int *, char ***);
extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

extern "C" int LLVMFuzzerInitialize(int *, char ***)
{
    MainThreadStatus::getInstance();
    return 0;
}

namespace
{

/// A small archive can describe a lot of output.
constexpr size_t max_output = 64_MiB;
constexpr size_t max_files = 64;

/// Reads the buffer to the end or until the whole input has produced `max_output` bytes.
void readToEnd(ReadBuffer & in, size_t & total_output)
{
    while (total_output < max_output && !in.eof())
    {
        total_output += in.available();
        in.position() = in.buffer().end();
    }
}

}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    if (size < 1)
        return 0;

    const bool with_password = data[0] & 1;
    const bool with_seeks = data[0] & 2;
    const std::string_view archive(reinterpret_cast<const char *>(data + 1), size - 1);

    total_memory_tracker.resetCounters();
    total_memory_tracker.setHardLimit(1_GiB);
    CurrentThread::get().memory_tracker.resetCounters();
    CurrentThread::get().memory_tracker.setHardLimit(1_GiB);

    try
    {
        auto read_function = [archive]() -> std::unique_ptr<SeekableReadBuffer>
        {
            return std::make_unique<ReadBufferFromMemory>(archive.data(), archive.size());
        };

        auto reader = std::make_shared<ZipArchiveReader>("fuzz.zip", read_function, archive.size());
        if (with_password)
            reader->setPassword("password");

        /// The files are opened by their positions in the central directory, so the files with the same names are read too,
        /// and an error in one file does not stop the reading of the next ones.
        const size_t num_files = std::min(reader->getAllFiles().size(), max_files);
        size_t total_output = 0;

        for (size_t file_index = 0; file_index < num_files && total_output < max_output; ++file_index)
        {
            try
            {
                size_t current_index = 0;
                auto in = reader->readFile([&](const std::string &)
                {
                    const bool res = current_index == file_index;
                    ++current_index;
                    return res;
                }, /* throw_on_not_found= */ true);

                if (with_seeks)
                {
                    const auto file_size = in->tryGetFileSize();
                    if (file_size && *file_size > 1 && in->checkIfActuallySeekable())
                    {
                        in->seek(static_cast<off_t>(*file_size / 2), SEEK_SET);
                        readToEnd(*in, total_output);
                    }
                    else
                    {
                        /// A compressed file: read a part of it, then start anew.
                        if (!in->eof())
                            in->position() += in->available() / 2;
                    }
                    in->seek(0, SEEK_SET);
                }

                readToEnd(*in, total_output);
            }
            catch (...) // NOLINT(bugprone-empty-catch) Ok: an exception is the expected result for an invalid file.
            {
            }
        }
    }
    catch (...) // NOLINT(bugprone-empty-catch) Ok: an exception is the expected result for an invalid archive.
    {
    }

    return 0;
}
