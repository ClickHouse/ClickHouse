#include "config.h"

#if USE_WASMTIME

#include <Common/Exception.h>
#include <Interpreters/WebAssembly/WasmTimeRuntime.h>

#include <gtest/gtest.h>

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

}

/// A guest fault is a query error under both ways of catching it: explicit bounds checks in the
/// generated code, or guard pages and the signal handlers of the engine.
class WasmTimeTraps : public ::testing::TestWithParam<bool>
{
};

TEST_P(WasmTimeTraps, GuestFaultsAreErrors)
{
    WasmTimeRuntime engine(/* signals_based_traps */ GetParam());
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

INSTANTIATE_TEST_SUITE_P(SignalsBasedTraps, WasmTimeTraps, ::testing::Bool());

#endif
