#include "config.h"

#if USE_WASMTIME

#include <Common/Exception.h>
#include <Common/SignalHandlers.h>
#include <Interpreters/WebAssembly/WasmTimeRuntime.h>

#include <base/defines.h>

#include <gtest/gtest.h>

#include <csignal>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <iostream>
#include <string_view>
#include <thread>

#include <poll.h>
#include <sys/mman.h>
#include <unistd.h>

using namespace DB;
using namespace DB::WebAssembly;

namespace DB::ErrorCodes
{
extern const int WASM_ERROR;
}

namespace
{

/// (module
///   (memory (export "memory") 1)
///   (func (export "load") (param i32) (result i32) local.get 0 i32.load)
///   (func (export "store") (param i32) local.get 0 i32.const 1 i32.store)
///   (func $rec (export "recurse") (param i32) (result i32) local.get 0 i32.const 1 i32.add call $rec))
constexpr unsigned char faulting_module[] = {
  0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00, 0x01, 0x0a, 0x02, 0x60,
  0x01, 0x7f, 0x01, 0x7f, 0x60, 0x01, 0x7f, 0x00, 0x03, 0x04, 0x03, 0x00,
  0x01, 0x00, 0x05, 0x03, 0x01, 0x00, 0x01, 0x07, 0x23, 0x04, 0x06, 0x6d,
  0x65, 0x6d, 0x6f, 0x72, 0x79, 0x02, 0x00, 0x04, 0x6c, 0x6f, 0x61, 0x64,
  0x00, 0x00, 0x05, 0x73, 0x74, 0x6f, 0x72, 0x65, 0x00, 0x01, 0x07, 0x72,
  0x65, 0x63, 0x75, 0x72, 0x73, 0x65, 0x00, 0x02, 0x0a, 0x1d, 0x03, 0x07,
  0x00, 0x20, 0x00, 0x28, 0x02, 0x00, 0x0b, 0x09, 0x00, 0x20, 0x00, 0x41,
  0x01, 0x36, 0x02, 0x00, 0x0b, 0x09, 0x00, 0x20, 0x00, 0x41, 0x01, 0x6a,
  0x10, 0x02, 0x0b};

constexpr uint32_t page_size = 65536;

void expectWasmError(const std::function<void()> & call)
{
    try
    {
        call();
        FAIL() << "the call was expected to trap";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::WASM_ERROR) << e.message();
    }
}

void checkGuestFaultsAreErrors(bool signals_based_traps)
{
    WasmTimeRuntime engine(/* signals_based_traps */ signals_based_traps);
    const std::string_view code(reinterpret_cast<const char *>(faulting_module), sizeof(faulting_module));
    auto module = engine.compileModule("faulting", code, FuelMode::Disabled);

    WasmModule::Config cfg(FuelMode::Disabled);
    cfg.memory_limit = 16 * page_size;
    auto compartment = module->instantiate(cfg, StopToken{});

    compartment->invoke<void>("store", {page_size - 4}, StopToken{});
    EXPECT_EQ(compartment->invoke<uint32_t>("load", {page_size - 4}, StopToken{}), 1u);

    expectWasmError([&] { compartment->invoke<uint32_t>("load", {page_size - 2}, StopToken{}); });
    expectWasmError([&] { compartment->invoke<uint32_t>("load", {0xFFFFFFF0u}, StopToken{}); });
    expectWasmError([&] { compartment->invoke<void>("store", {page_size}, StopToken{}); });
    expectWasmError([&] { compartment->invoke<uint32_t>("recurse", {0u}, StopToken{}); });

    /// The compartment stays usable after its calls trapped.
    EXPECT_EQ(compartment->invoke<uint32_t>("load", {page_size - 4}, StopToken{}), 1u);
}

#if defined(OS_LINUX)

/// A failed gtest assertion in the child would not reach the parent, which sees only the exit code.
void require(bool condition, std::string_view what)
{
    if (!condition)
    {
        std::cerr << "failed: " << what << '\n';
        std::_Exit(1);
    }
}

bool waitForFaultRecord(int timeout_ms)
{
    pollfd descriptor{.fd = HandledSignals::instance().signal_pipe.fds_rw[0], .events = POLLIN, .revents = 0};
    return ::poll(&descriptor, 1, timeout_ms) == 1;
}

[[noreturn]] void checkTrapsWithServerSignalHandlers()
{
    /// The order of the server: its own handlers first, the engine installs its handlers over them.
    HandledSignals::instance().setupCommonDeadlySignalHandlers();

    checkGuestFaultsAreErrors(/* signals_based_traps */ true);
    require(!::testing::Test::HasFailure(), "guest faults are errors");
    require(!waitForFaultRecord(/* timeout_ms */ 0), "guest faults are not reported as crashes");
    require(!isCrashed(), "guest faults do not mark the server as crashed");

    void * inaccessible = mmap(nullptr, page_size, PROT_NONE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    require(inaccessible != MAP_FAILED, "mapping the inaccessible page");

    /// The handler of the server does not return from a fault, so another thread checks its report.
    std::thread listener([inaccessible]
    {
        require(waitForFaultRecord(/* timeout_ms */ 60000), "a host fault is reported");

        char report[signal_pipe_buf_size];
        const ssize_t size = ::read(HandledSignals::instance().signal_pipe.fds_rw[0], report, sizeof(report));
        int sig = 0;
        siginfo_t info{};
        require(size >= static_cast<ssize_t>(sizeof(sig) + sizeof(info)), "the report is complete");
        memcpy(&sig, report, sizeof(sig));
        memcpy(&info, report + sizeof(sig), sizeof(info));
        require(sig == SIGSEGV, "the report is about SIGSEGV");
        require(info.si_addr == inaccessible, "the report has the address of the host fault");
        std::_Exit(0);
    });

    *static_cast<volatile char *>(inaccessible) = 1;
    require(false, "a host fault does not return");
    std::_Exit(1);
}

#endif

}

/// A guest fault is a query error under both ways of catching it: explicit bounds checks in the
/// generated code, or guard pages and the signal handlers of the engine.
class WasmTimeTraps : public ::testing::TestWithParam<bool>
{
};

TEST_P(WasmTimeTraps, GuestFaultsAreErrors)
{
    checkGuestFaultsAreErrors(GetParam());
}

INSTANTIATE_TEST_SUITE_P(SignalsBasedTraps, WasmTimeTraps, ::testing::Bool());

#if defined(OS_LINUX)
/// The engine takes only the faults of the guest, everything else still reaches the handlers of the server.
/// Runs in a child process: it installs the real handlers, which must not survive into the rest of
/// the test binary.
TEST(WasmTimeTrapsDeathTest, CoexistWithServerSignalHandlers)
{
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    EXPECT_EXIT(checkTrapsWithServerSignalHandlers(), ::testing::ExitedWithCode(0), ".*");
}
#endif

#endif
