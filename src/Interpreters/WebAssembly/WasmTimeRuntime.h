#pragma once

#include <Core/LogsLevel.h>
#include <Interpreters/WebAssembly/WasmEngine.h>

namespace DB::WebAssembly
{

/// WasmTimeRuntime is a specific implementation of WasmModule using the wasmtime runtime.
class WasmTimeRuntime final : public IWasmEngine
{
public:
    /// `signals_based_traps`: see the `webassembly_udf_signals_based_traps` server setting.
    explicit WasmTimeRuntime(bool signals_based_traps = false);

    [[nodiscard]] std::unique_ptr<WasmModule> compileModule(std::string_view module_name, std::string_view wasm_code, FuelMode fuel_mode) const override;
    static void setLogLevel(LogsLevel level);

    ~WasmTimeRuntime() override;

private:
    struct Impl;
    std::unique_ptr<Impl> impl;
};

}
