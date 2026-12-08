#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <boost/core/noncopyable.hpp>


#include <mysqlxx/Exception.h>
#include <mysqlxx/SSLParams.h>


namespace mysqlxx
{

/// A failure of the connection itself: the peer closed it, a timeout, a system error or a TLS failure.
/// The message describes the cause, the code is the client error number it belongs to.
struct TransportError : public Exception
{
    TransportError(const std::string & msg, int code, int system_error_) : Exception(msg, code), system_error(system_error_) {}
    [[nodiscard]] const char * name() const noexcept override { return "mysqlxx::TransportError"; }
    [[nodiscard]] const char * className() const noexcept override { return "mysqlxx::TransportError"; }

    [[nodiscard]] TransportError * clone() const override { return new TransportError(*this); }
    void rethrow() const override { throw *this; } /// NOLINT(bugprone-exception-copy-constructor-throws,cert-err60-cpp)

    /// The value of `errno`, or zero if the failure is not a system error.
    int system_error;
};


/** A stream socket to a MySQL server: TCP or a Unix domain socket, optionally upgraded to TLS in the middle
  * of the session, which is how the MySQL protocol starts TLS.
  *
  * The socket is non-blocking. Every wait for it is bounded by the timeout, and when the transport is
  * cancellable the wait also ends once the query of the current thread is cancelled.
  */
class Transport : private boost::noncopyable
{
public:
    Transport();
    ~Transport();

    /// Connects over TCP, trying every address the host resolves to. Throws `ConnectionFailed`.
    void connectTCP(const std::string & host, uint16_t port);

    /// Connects to a Unix domain socket. On Linux a path which starts with `@` is a name in the abstract namespace.
    /// Throws `ConnectionFailed`.
    void connectUnixSocket(const std::string & path);

    /// Performs the TLS handshake over the connected socket. `host` is the name the server is known by.
    /// The certificate of the server is verified if and only if a certificate authority is set in `params`;
    /// with `verify_host` it also has to be issued for `host`.
    void startTLS(const SSLParams & params, const std::string & host, bool verify_host);

    /// Reads at least one byte and at most `max_size`. Throws `TransportError`, also at the end of the stream.
    size_t read(char * to, size_t max_size);

    /// Writes all the bytes. Throws `TransportError`.
    void write(const char * from, size_t size);

    /// Zero means no timeout.
    void setTimeout(unsigned seconds) { timeout_ms = static_cast<int64_t>(seconds) * 1000; }
    void setCancellable(bool value) { cancellable = value; }

    [[nodiscard]] bool isOpen() const { return fd != -1; }
    [[nodiscard]] bool isEncrypted() const { return tls != nullptr; }
    [[nodiscard]] bool isUnixSocket() const { return is_unix_socket; }

    /// True if there is something to read: data, or the end of the stream. Between commands the server
    /// sends nothing, so either one means that the connection cannot be used anymore.
    [[nodiscard]] bool hasPendingInput() const;

    void close() noexcept;

private:
    struct TLS;

    /// Waits until the socket is readable or writable. Returns false on a timeout (with `errno` set to
    /// `ETIMEDOUT`) or on the cancellation of the query.
    [[nodiscard]] bool wait(bool for_read) const;

    size_t readFromSocket(char * to, size_t max_size);
    void writeToSocket(const char * from, size_t size);

    /// Sends what the TLS engine has produced.
    void flushTLSOutput();
    /// Feeds the TLS engine with more data from the socket.
    void fillTLSInput();
    /// Runs a TLS operation until it stops asking for more input or for its output to be sent.
    template <typename Operation>
    int runTLSOperation(Operation && operation, const char * what);

    void connectSocket(int family, int type, int protocol, const void * address, unsigned address_size);
    /// Connects a Unix socket, waiting until the listener has a place in its queue.
    void waitForLocalConnection(const void * address, unsigned address_size);

    [[nodiscard]] bool isCancelled() const;

    int fd = -1;
    bool is_unix_socket = false;
    int64_t timeout_ms = 0;
    bool cancellable = false;
    std::unique_ptr<TLS> tls;
};

}
