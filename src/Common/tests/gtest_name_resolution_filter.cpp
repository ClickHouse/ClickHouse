#include <Common/DNSResolver.h>
#include <Common/Exception.h>
#include <Common/NameResolutionFilter.h>

#include <Poco/AutoPtr.h>
#include <Poco/DOM/DOMParser.h>
#include <Poco/Util/XMLConfiguration.h>

#include <gtest/gtest.h>

#include <fmt/format.h>

#include <netdb.h>
#include <sys/socket.h>

#include "config.h"

#if USE_SILK
#    include <Common/Silk/FiberScheduler.h>
#    include <Common/Silk/tests/gtest_fiber_barrier.h>
#    include <Common/Silk/tests/gtest_silk_scheduler.h>

#    include <silk/fibers/event.h>
#    include <silk/fibers/future.h>

#    include <functional>
#    include <thread>
#    include <vector>
#endif

namespace DB::ErrorCodes
{
extern const int UNACCEPTABLE_URL;
}

namespace
{

Poco::AutoPtr<Poco::Util::XMLConfiguration> parseConfig(const std::string & xml)
{
    Poco::XML::DOMParser dom_parser;
    Poco::AutoPtr<Poco::XML::Document> document = dom_parser.parseString(xml);
    return new Poco::Util::XMLConfiguration(document);
}

void configure(bool check_name_resolution)
{
    auto config = parseConfig(fmt::format(R"CONFIG(<clickhouse>
    <remote_url_allow_hosts>
        <host>127.0.0.1:9000</host>
        <host_regexp>^allowed\.test$</host_regexp>
        <check_name_resolution>{}</check_name_resolution>
    </remote_url_allow_hosts>
</clickhouse>)CONFIG", check_name_resolution));
    DB::NameResolutionFilter::setValuesFromConfig(*config);
}

/// Resolves a host as a client library does: through `getaddrinfo` of the C library. Only literal addresses are
/// used, so nothing goes to DNS. The checks of the C library run only on Linux.
#if defined(OS_LINUX)
int resolveWithCLibrary(const char * host, const char * port = "9000")
{
    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_NUMERICHOST;

    addrinfo * result = nullptr;
    const int error = getaddrinfo(host, port, &hints, &result);
    if (result)
        freeaddrinfo(result);
    return error;
}
#endif

class NameResolutionFilterTest : public ::testing::Test
{
protected:
    void TearDown() override
    {
        DB::NameResolutionFilter::setValuesFromConfig(*parseConfig("<clickhouse/>"));
    }
};

}

TEST_F(NameResolutionFilterTest, DisabledByDefault)
{
    configure(false);
    EXPECT_FALSE(DB::NameResolutionFilter::isEnabled());
    EXPECT_TRUE(DB::NameResolutionFilter::isAllowed("127.0.0.2"));
    EXPECT_NO_THROW(DB::DNSResolver::instance().resolveHost("127.0.0.2"));
#if defined(OS_LINUX)
    EXPECT_EQ(resolveWithCLibrary("127.0.0.2"), 0);
#endif
}

TEST_F(NameResolutionFilterTest, Check)
{
    configure(true);
    EXPECT_TRUE(DB::NameResolutionFilter::isEnabled());

    EXPECT_TRUE(DB::NameResolutionFilter::isAllowed("127.0.0.1"));
    EXPECT_TRUE(DB::NameResolutionFilter::isAllowed("allowed.test"));
    EXPECT_TRUE(DB::NameResolutionFilter::isAllowed("ALLOWED.test"));
    EXPECT_FALSE(DB::NameResolutionFilter::isAllowed("127.0.0.2"));
    EXPECT_FALSE(DB::NameResolutionFilter::isAllowed("allowed.test.evil"));

    /// Literal addresses do not reach `getaddrinfo` in `DNSResolver`, and its cache is not trusted either.
    EXPECT_NO_THROW(DB::DNSResolver::instance().resolveHost("127.0.0.1"));
    try
    {
        DB::DNSResolver::instance().resolveHost("127.0.0.2");
        FAIL() << "Expected UNACCEPTABLE_URL";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::UNACCEPTABLE_URL);
    }
    EXPECT_THROW(DB::DNSResolver::instance().resolveAddress("[::1]", 9000), DB::Exception);
}

/// The check of a connection, made by the HTTP connection pool, applies the port of a `<host>` entry.
TEST_F(NameResolutionFilterTest, CheckWithPort)
{
    configure(true);
    EXPECT_NO_THROW(DB::NameResolutionFilter::check("127.0.0.1"));
    EXPECT_NO_THROW(DB::NameResolutionFilter::check("127.0.0.1", 9000));
    EXPECT_THROW(DB::NameResolutionFilter::check("127.0.0.1", 8000), DB::Exception);
    EXPECT_NO_THROW(DB::NameResolutionFilter::check("allowed.test", 8000));
    EXPECT_THROW(DB::NameResolutionFilter::check("127.0.0.2", 9000), DB::Exception);

    /// An internal host is exempt on every port.
    DB::NameResolutionFilter::addInternalHost("127.0.0.7");
    EXPECT_NO_THROW(DB::NameResolutionFilter::check("127.0.0.7", 8000));
}

#if defined(OS_LINUX)
TEST_F(NameResolutionFilterTest, CLibrary)
{
    configure(true);
    EXPECT_EQ(resolveWithCLibrary("127.0.0.1"), 0);
    EXPECT_EQ(resolveWithCLibrary("127.0.0.2"), EAI_NONAME);
    EXPECT_EQ(resolveWithCLibrary("::1"), EAI_NONAME);
}
#endif

/// A library asks for the port together with the host, and the port of a `<host>` entry is applied then:
/// a peer that the library has discovered on another port of an allowed host, such as a broker advertised
/// by an allowed bootstrap server, is not resolved.
TEST_F(NameResolutionFilterTest, PortOfLibrary)
{
    configure(true);
    EXPECT_TRUE(DB::NameResolutionFilter::isAllowed("127.0.0.1", "9000"));
    EXPECT_FALSE(DB::NameResolutionFilter::isAllowed("127.0.0.1", "4222"));
    EXPECT_FALSE(DB::NameResolutionFilter::isAllowed("127.0.0.1", "0"));
    EXPECT_FALSE(DB::NameResolutionFilter::isAllowed("127.0.0.2", "9000"));

    /// An entry without a port allows every port.
    EXPECT_TRUE(DB::NameResolutionFilter::isAllowed("allowed.test", "4222"));
    EXPECT_TRUE(DB::NameResolutionFilter::isAllowed("ALLOWED.test", "4222"));

    /// Without a port, or with a service name, the port is not known, and only the host is checked.
    EXPECT_TRUE(DB::NameResolutionFilter::isAllowed("127.0.0.1"));
    EXPECT_TRUE(DB::NameResolutionFilter::isAllowed("127.0.0.1", "http"));
    EXPECT_FALSE(DB::NameResolutionFilter::isAllowed("127.0.0.2", "http"));

    /// The C library reads these as the port 9000 as well: `strtoul` skips spaces and accepts a sign, and glibc
    /// keeps the low 16 bits of 74536. Only the plain form of a port is accepted, even for a host that is
    /// allowed on every port.
    EXPECT_TRUE(DB::NameResolutionFilter::isAllowed("127.0.0.1", "09000"));
    EXPECT_FALSE(DB::NameResolutionFilter::isAllowed("127.0.0.1", " 9000"));
    EXPECT_FALSE(DB::NameResolutionFilter::isAllowed("127.0.0.1", "+9000"));
    EXPECT_FALSE(DB::NameResolutionFilter::isAllowed("127.0.0.1", "74536"));
    EXPECT_FALSE(DB::NameResolutionFilter::isAllowed("allowed.test", "+9000"));

#if defined(OS_LINUX)
    EXPECT_EQ(resolveWithCLibrary("127.0.0.1", "9000"), 0);
    EXPECT_EQ(resolveWithCLibrary("127.0.0.1", "4222"), EAI_NONAME);
    EXPECT_EQ(resolveWithCLibrary("127.0.0.1", "+9000"), EAI_NONAME);
#endif
}

TEST_F(NameResolutionFilterTest, InternalScope)
{
    configure(true);
    {
        DB::NameResolutionFilter::InternalScope internal_scope;
        EXPECT_TRUE(DB::NameResolutionFilter::isAllowed("127.0.0.2"));
        EXPECT_NO_THROW(DB::DNSResolver::instance().resolveHost("127.0.0.2"));
#if defined(OS_LINUX)
        EXPECT_EQ(resolveWithCLibrary("127.0.0.2"), 0);
#endif
    }
    /// The address resolved inside the scope is in the cache of `DNSResolver` now, which must not let it through.
    EXPECT_FALSE(DB::NameResolutionFilter::isAllowed("127.0.0.2"));
    EXPECT_THROW(DB::DNSResolver::instance().resolveHost("127.0.0.2"), DB::Exception);
#if defined(OS_LINUX)
    EXPECT_EQ(resolveWithCLibrary("127.0.0.2"), EAI_NONAME);
#endif
}

/// A host registered as internal is exempt in the resolver of the server only. A library that is pointed at it,
/// such as a NATS client whose allowed bootstrap server advertises the host, does not get it resolved.
TEST_F(NameResolutionFilterTest, InternalHost)
{
    configure(true);
    EXPECT_THROW(DB::NameResolutionFilter::check("127.0.0.3"), DB::Exception);
    DB::NameResolutionFilter::addInternalHost("127.0.0.3");

    EXPECT_NO_THROW(DB::NameResolutionFilter::check("127.0.0.3"));
    EXPECT_NO_THROW(DB::NameResolutionFilter::check("[127.0.0.3]"));
    EXPECT_NO_THROW(DB::DNSResolver::instance().resolveHost("127.0.0.3"));

    EXPECT_FALSE(DB::NameResolutionFilter::isAllowed("127.0.0.3"));
    EXPECT_FALSE(DB::NameResolutionFilter::isAllowed("127.0.0.3", "9000"));
#if defined(OS_LINUX)
    EXPECT_EQ(resolveWithCLibrary("127.0.0.3"), EAI_NONAME);
#endif
}

/// An internal endpoint is for a host that a library resolves in a thread of its own, such as a raft peer:
/// it is exempt in `getaddrinfo` too, but only with its port.
TEST_F(NameResolutionFilterTest, InternalEndpoint)
{
    configure(true);
    DB::NameResolutionFilter::addInternalEndpoint("127.0.0.4:9000");
    DB::NameResolutionFilter::addInternalEndpoint("[::ffff:127.0.0.5]:9000");
    /// Not an endpoint: nothing is registered.
    DB::NameResolutionFilter::addInternalEndpoint("127.0.0.6");
    DB::NameResolutionFilter::addInternalEndpoint("127.0.0.6:port");

    EXPECT_TRUE(DB::NameResolutionFilter::isAllowed("127.0.0.4", "9000"));
    EXPECT_TRUE(DB::NameResolutionFilter::isAllowed("::ffff:127.0.0.5", "9000"));
    EXPECT_FALSE(DB::NameResolutionFilter::isAllowed("127.0.0.4", "9001"));
    EXPECT_FALSE(DB::NameResolutionFilter::isAllowed("127.0.0.4"));
    EXPECT_FALSE(DB::NameResolutionFilter::isAllowed("127.0.0.6", "port"));
    EXPECT_THROW(DB::NameResolutionFilter::check("127.0.0.6"), DB::Exception);

    /// The server resolves the host as well, e.g. to find out whether a raft peer is the server itself.
    EXPECT_NO_THROW(DB::NameResolutionFilter::check("127.0.0.4"));
    EXPECT_NO_THROW(DB::DNSResolver::instance().resolveHost("127.0.0.4"));
#if defined(OS_LINUX)
    /// `resolveWithCLibrary` asks for the port 9000.
    EXPECT_EQ(resolveWithCLibrary("127.0.0.4"), 0);
#endif
}

/// An endpoint registered without its host, such as the name node of an HDFS disk, is exempt only together with
/// its port, in the resolver of the server too: a data node on the same host stays subject to the filter.
TEST_F(NameResolutionFilterTest, InternalEndpointWithoutHost)
{
    configure(true);
    DB::NameResolutionFilter::addInternalEndpointWithoutHost("127.0.0.8", 8020);

    EXPECT_NO_THROW(DB::NameResolutionFilter::check("127.0.0.8", 8020));
    EXPECT_NO_THROW(DB::DNSResolver::instance().resolveAddress("127.0.0.8", 8020));
    EXPECT_NO_THROW(DB::DNSResolver::instance().resolveAddress("127.0.0.8:8020"));
    EXPECT_NO_THROW(DB::DNSResolver::instance().resolveAddressList("127.0.0.8", 8020));

    EXPECT_THROW(DB::NameResolutionFilter::check("127.0.0.8"), DB::Exception);
    EXPECT_THROW(DB::NameResolutionFilter::check("127.0.0.8", 50010), DB::Exception);
    EXPECT_THROW(DB::DNSResolver::instance().resolveAddress("127.0.0.8", 50010), DB::Exception);
    EXPECT_THROW(DB::DNSResolver::instance().resolveAddressList("127.0.0.8", 50010), DB::Exception);
    EXPECT_THROW(DB::DNSResolver::instance().resolveHost("127.0.0.8"), DB::Exception);
}

#if USE_SILK
namespace
{

/// A Silk fiber that is not started by `Silk::spawn`, as a library that uses Silk directly starts it:
/// `FiberLocal` is not swapped for it, so `InternalScope` keeps its depth by the id of the fiber.
struct ForeignFiber
{
    std::function<void()> task;

    static int main(ForeignFiber * fiber) noexcept
    {
        fiber->task();
        return 0;
    }
};

int runForeignFiber(std::function<void()> task, silk::FiberFuture & future)
{
    return silk::FiberScheduler::run(&ForeignFiber::main, ForeignFiber{.task = std::move(task)}, /* category = */ 0, &future);
}

}

/// The scope of a foreign fiber exempts that fiber only, across its suspension and wherever it resumes, and the
/// exemption ends with the scope. The other fibers outnumber the threads, so some of them run on the thread
/// where the owner entered the scope (and where it may resume), and they must not be exempted by it.
TEST_F(NameResolutionFilterTest, InternalScopeOfForeignFiber)
{
    initializeFiberSchedulerForTests();
    configure(true);

    const size_t other_count = 4 * std::max(1U, std::thread::hardware_concurrency()) + 1;

    silk::FiberEvent scope_entered;
    /// The owner and the other fibers: the owner resumes after all other fibers have checked the host.
    SilkTests::FiberBarrier others_checked(other_count + 1);

    bool owner_is_foreign = false;
    bool owner_allowed_before_suspension = false;
    bool owner_allowed_after_resumption = false;
    bool owner_has_same_id_after_resumption = false;
    bool owner_allowed_after_scope = true;
    std::vector<char> other_allowed(other_count, 1);
    std::vector<char> other_is_foreign(other_count, 0);

    std::vector<silk::FiberFuture> futures(other_count + 1);

    /// The started fibers use the locals above, so they finish before the test returns, also when a start fails.
    size_t started = 0;
    if (runForeignFiber([&]
        {
            const auto id = Silk::getCurrentForeignFiberId();
            owner_is_foreign = id.has_value();
            {
                DB::NameResolutionFilter::InternalScope internal_scope;
                owner_allowed_before_suspension = DB::NameResolutionFilter::isAllowed("127.0.0.2");
                scope_entered.set();
                others_checked.arriveAndWait();
                owner_has_same_id_after_resumption = Silk::getCurrentForeignFiberId() == id;
                owner_allowed_after_resumption = DB::NameResolutionFilter::isAllowed("127.0.0.2");
            }
            owner_allowed_after_scope = DB::NameResolutionFilter::isAllowed("127.0.0.2");
        }, futures[0]) == 0)
    {
        ++started;
        while (started < other_count + 1 && runForeignFiber([&, i = started - 1]
            {
                scope_entered.wait();
                other_is_foreign[i] = Silk::getCurrentForeignFiberId().has_value();
                other_allowed[i] = DB::NameResolutionFilter::isAllowed("127.0.0.2");
                others_checked.arriveAndWait();
            }, futures[started]) == 0)
            ++started;
    }

    /// The participants that did not start must not leave the started ones waiting.
    others_checked.dropParticipants(other_count + 1 - started);

    for (size_t i = 0; i < started; ++i)
        futures[i].wait();
    ASSERT_EQ(started, other_count + 1);

    EXPECT_TRUE(owner_is_foreign);
    EXPECT_TRUE(owner_allowed_before_suspension);
    EXPECT_TRUE(owner_has_same_id_after_resumption);
    EXPECT_TRUE(owner_allowed_after_resumption);
    EXPECT_FALSE(owner_allowed_after_scope);
    for (size_t i = 0; i < other_count; ++i)
    {
        EXPECT_TRUE(other_is_foreign[i]) << "fiber " << i;
        EXPECT_FALSE(other_allowed[i]) << "fiber " << i;
    }

    /// Nothing is left exempted on any thread: neither on this one nor on the threads that ran the fibers.
    EXPECT_FALSE(DB::NameResolutionFilter::isAllowed("127.0.0.2"));
    std::vector<silk::FiberFuture> checks(other_count);
    std::vector<char> allowed_after(other_count, 1);
    size_t checks_started = 0;
    while (checks_started < other_count && runForeignFiber([&, i = checks_started]
        {
            allowed_after[i] = DB::NameResolutionFilter::isAllowed("127.0.0.2");
        }, checks[checks_started]) == 0)
        ++checks_started;
    for (size_t i = 0; i < checks_started; ++i)
        checks[i].wait();
    ASSERT_EQ(checks_started, other_count);
    for (size_t i = 0; i < other_count; ++i)
        EXPECT_FALSE(allowed_after[i]) << "fiber " << i;
}
#endif
