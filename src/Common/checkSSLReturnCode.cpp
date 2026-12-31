#include <Common/checkSSLReturnCode.h>

#include <Poco/Net/SecureStreamSocket.h>
#include <Poco/Net/SecureStreamSocketImpl.h>

namespace DB
{

bool checkSSLWantRead(ssize_t ret)
{
    return ret == Poco::Net::SecureStreamSocket::ERR_SSL_WANT_READ;
}

bool checkSSLWantWrite(ssize_t ret)
{
    return ret == Poco::Net::SecureStreamSocket::ERR_SSL_WANT_WRITE;
}

bool secureHandshakePending(const Poco::Net::SocketImpl * socket)
{
    const auto * secure_socket = dynamic_cast<const Poco::Net::SecureStreamSocketImpl *>(socket);
    return secure_socket && secure_socket->needHandshake();
}

}
