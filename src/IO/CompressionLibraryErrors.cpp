#include <IO/CompressionLibraryErrors.h>

#include <fmt/format.h>

namespace DB
{

std::string bzip2ErrorToString(Bzip2::Status status)
{
    switch (status)
    {
        case Bzip2::Status::Ok: return "No error (BZ_OK)";
        case Bzip2::Status::StreamEnd: return "End of stream (BZ_STREAM_END)";
        case Bzip2::Status::DataError: return "Compressed data is corrupt (BZ_DATA_ERROR)";
        case Bzip2::Status::MagicError: return "Not a bzip2 stream (BZ_DATA_ERROR_MAGIC)";
        case Bzip2::Status::SequenceError: return "Functions called in a wrong order (BZ_SEQUENCE_ERROR)";
    }
    return fmt::format("Unknown error code {}", static_cast<int>(status));
}

std::string lzmaErrorToString(LZMA::Status status, bool is_encoder)
{
    switch (status)
    {
        case LZMA::Status::Ok: return "No error (LZMA_OK)";
        case LZMA::Status::StreamEnd: return "End of stream (LZMA_STREAM_END)";
        case LZMA::Status::MemoryLimitError: return "Memory usage limit reached (LZMA_MEMLIMIT_ERROR)";
        case LZMA::Status::FormatError: return "Not an xz stream (LZMA_FORMAT_ERROR)";
        case LZMA::Status::OptionsError: return "Unsupported options (LZMA_OPTIONS_ERROR)";
        case LZMA::Status::DataError:
            return is_encoder ? "Data exceeds the size limits of the xz format (LZMA_DATA_ERROR)"
                              : "Compressed data is corrupt (LZMA_DATA_ERROR)";
        case LZMA::Status::BufferError:
            return is_encoder ? "No progress is possible (LZMA_BUF_ERROR)" : "Unexpected end of input (LZMA_BUF_ERROR)";
        case LZMA::Status::ProgramError: return "Invalid arguments (LZMA_PROG_ERROR)";
    }
    return fmt::format("Unknown error code {}", static_cast<int>(status));
}

}
