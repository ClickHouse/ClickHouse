
#include <IO/ReadBufferFromMemory.h>
#include <IO/WriteBufferFromFileDescriptor.h>
#include <Storages/MergeTree/MergeTreeDataPartChecksum.h>
#include <unistd.h>

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    try
    {
        DB::ReadBufferFromMemory in(data, size);
        DB::MergeTreeDataPartChecksums res;
        DB::WriteBufferFromFileDescriptor out(STDOUT_FILENO);

        if (!res.read(in))
            return 0;
        res.write(out);

        out.finalize();
    }
    catch (...)
    {
        // Ok
    }

    return 0;
}
