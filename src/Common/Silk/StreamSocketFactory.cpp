#include <Common/Silk/StreamSocketFactory.h>

#if USE_SILK

#include <Common/Silk/FiberStreamSocketImpl.h>
#include <Common/Silk/SecureFiberStreamSocketImpl.h>
#include <Poco/Net/SSLManager.h>
#include <Poco/Net/SecureStreamSocket.h>

namespace Silk
{

std::function<std::unique_ptr<Poco::Net::StreamSocket>(bool secure)> streamSocketFactory()
{
    return [](bool secure) -> std::unique_ptr<Poco::Net::StreamSocket>
    {
        if (secure)
        {
            auto context = Poco::Net::SSLManager::instance().defaultClientContext();
            Poco::Net::StreamSocket socket(new SecureFiberStreamSocketImpl(context));
            return std::make_unique<Poco::Net::SecureStreamSocket>(socket);
        }
        return std::make_unique<Poco::Net::StreamSocket>(new FiberStreamSocketImpl);
    };
}

}

#endif
