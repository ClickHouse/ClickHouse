#pragma once

#include <Client/ClientOutputBuffer.h>
#include <Common/Exception.h>


namespace DB
{

/// The buffer for the messages that a command line program writes to its standard output or to its standard error
/// stream (or to the descriptors that stand for them), as opposed to the data that it outputs.
/// It is what `std::cout` and `std::cerr` were used for.
///
/// - A message that cannot be written is dropped, and the next ones are still attempted. Writing never throws,
///   so a closed or a full descriptor does not turn a message into an exception.
/// - What is left in the buffer is written when the buffer is destroyed, also while an exception unwinds the stack.
///   But `exit` and a signal do not destroy it, so every message is flushed as soon as it is complete:
///   `out << "Cannot do that\n" << flush;`, see the rule in `ClientBase.h`.
/// - It is not synchronized. A thread that writes messages on its own makes its own buffer for the descriptor:
///   a short message that is flushed at once is a single `write`, so the messages of the threads do not mix.
class MessageWriteBuffer final : public ClientOutputBuffer
{
public:
    /// Enough for a message to be written at once, and small enough for a session of the embedded client.
    static constexpr size_t buffer_size = 64 * 1024;

    explicit MessageWriteBuffer(int fd_, QueryInterruptHandler * interrupt_ = nullptr)
        : ClientOutputBuffer(fd_, interrupt_, Mode::Message, buffer_size)
    {
    }

    ~MessageWriteBuffer() override
    {
        try
        {
            if (!finalized && !canceled)
                finalize();
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    }
};

}
