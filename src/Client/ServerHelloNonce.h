#pragma once

#include <base/types.h>

#include <boost/noncopyable.hpp>


namespace DB
{

/// A nonce that a native-protocol server of this process has sent in the `Hello` packet of a connection, kept
/// registered while the object lives, that is, while the connection is open. A `Connection` that receives a
/// registered nonce from its peer is connected to this very process, whatever address it connected to and
/// whatever lies in between (a load balancer, a NAT, a host name that resolves to this host).
///
/// A nonce is random, so another server learns one only by connecting to this one. A server that repeats it
/// makes this process take it for itself, which can only make it refuse a query (see `Connection::sendQuery`),
/// never send one that it would refuse otherwise.
class ServerHelloNonce : private boost::noncopyable
{
public:
    explicit ServerHelloNonce(UInt64 nonce_);
    ~ServerHelloNonce();

    /// Whether a live `ServerHelloNonce` holds this value.
    static bool isRegistered(UInt64 nonce);

private:
    const UInt64 nonce;
};

}
