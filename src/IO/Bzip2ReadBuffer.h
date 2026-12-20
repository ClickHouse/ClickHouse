#pragma once

#include <IO/Bzip2/Bzip2.h>
#include <IO/CompressedReadBufferWrapper.h>
#include <IO/ReadBuffer.h>


namespace DB
{

/// Decompresses the data in the bzip2 format, see `IO/Bzip2/Bzip2.h`. Several concatenated streams are read as one.
class Bzip2ReadBuffer : public CompressedReadBufferWrapper
{
public:
    explicit Bzip2ReadBuffer(
            std::unique_ptr<ReadBuffer> in_,
            size_t buf_size = DBMS_DEFAULT_BUFFER_SIZE,
            char * existing_memory = nullptr,
            size_t alignment = 0);

    ~Bzip2ReadBuffer() override;

private:
    bool nextImpl() override;

    Bzip2::Decoder decoder;
    bool has_read_input = false;
    bool eof_flag = false;
};

}
