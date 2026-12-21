#pragma once

#include <Server/ClientEmbedded/IClientDescriptorSet.h>
#include <Poco/Pipe.h>
#include <base/types.h>

namespace DB
{

class PtyClientDescriptorSet : public IClientDescriptorSet
{
public:
    PtyClientDescriptorSet(const String & term_name, int width, int height, int width_pixels, int height_pixels);
    ~PtyClientDescriptorSet() override;

    DescriptorSet getDescriptorsForClient() override
    {
        return DescriptorSet{.in = pty_slave.get(), .out = pty_slave.get(), .err = pty_slave.get()};
    }

    DescriptorSet getDescriptorsForServer() override { return DescriptorSet{.in = pty_master.get(), .out = pty_master.get(), .err = -1}; }
    void changeWindowSize(int width, int height, int width_pixels, int height_pixels) const;
    void closeServerDescriptors() override { pty_master.close(); }
    void closeStdIn() override {}
    [[nodiscard]] bool isPty() const override { return true; }

private:
    class FileDescriptorWrapper
    {
    public:
        FileDescriptorWrapper() = default;

        void capture(int fd_)
        {
            close();
            fd = fd_;
        }

        [[nodiscard]] int get() const { return fd; }

        void close();

        /// Destructor must not throw: a thrown ErrnoException during stack
        /// unwinding (e.g. on session teardown for `/webterminal`) would call
        /// `std::terminate` and bring the server down. Swallow and log instead.
        ~FileDescriptorWrapper();

    private:
        int fd = -1;
    };

    String term_name;
    FileDescriptorWrapper pty_master;
    FileDescriptorWrapper pty_slave;
};

}
