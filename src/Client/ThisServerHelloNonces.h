#pragma once

#include <base/types.h>

#include <boost/noncopyable.hpp>


namespace DB
{

/// The nonces that the native-protocol servers of this process have sent in the `Hello` packets of the
/// connections that are still open. A `Connection` that receives one of them from its peer is connected to
/// this very process, whatever address it connected to and whatever lies in between (a load balancer, a NAT,
/// a host name that resolves to this host).
///
/// A nonce is random, so another server learns one only by connecting to this one. A server that repeats it
/// makes this process take it for itself, which can only make it refuse a query (see `Connection::sendQuery`),
/// never send one that it would refuse otherwise.
class ThisServerHelloNonces
{
public:
    /// Keeps a nonce registered while it lives.
    class Registration : private boost::noncopyable
    {
    public:
        explicit Registration(UInt64 nonce_);
        ~Registration();

    private:
        const UInt64 nonce;
    };

    static bool contains(UInt64 nonce);
};

}
