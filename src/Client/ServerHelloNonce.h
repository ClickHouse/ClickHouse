#pragma once

#include <base/types.h>

#include <boost/noncopyable.hpp>


namespace DB
{

/// Registers a nonce sent in `Hello` by this process while its connection is open: a `Connection` that receives it is
/// connected to this process whatever address or proxy it went through. A peer repeating a nonce can only cause a refusal.
class ServerHelloNonce : private boost::noncopyable
{
public:
    explicit ServerHelloNonce(UInt64 nonce_);
    ~ServerHelloNonce();

    static bool isRegistered(UInt64 nonce);

private:
    const UInt64 nonce;
};

}
