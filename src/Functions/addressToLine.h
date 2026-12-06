#pragma once
#if (defined(__ELF__) && !defined(OS_FREEBSD)) || defined(OS_DARWIN)

#include <Common/Dwarf.h>
#include <Common/SymbolIndex.h>
#include <Common/HashTable/HashMap.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/Arena.h>
#include <Columns/ColumnsNumber.h>
#include <Functions/IFunction.h>
#include <Functions/FunctionFactory.h>
#include <IO/WriteBufferFromArena.h>
#include <Access/Common/AccessFlags.h>
#include <Interpreters/CancellationBudget.h>

#include <mutex>
#include <filesystem>
#include <unordered_map>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

template <typename ResultT, Dwarf::LocationInfoMode locationInfoMode>
class FunctionAddressToLineBase : public IFunction
{
public:

    size_t getNumberOfArguments() const override { return 1; }

    /// Resolved against the executing node's own binary, like `buildId`.
    bool isDeterministic() const override { return false; }
    bool isServerConstant() const override { return true; }

    bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        if (arguments.size() != 1)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "Function {} needs exactly one argument; passed {}.",
                getName(), arguments.size());

        const auto & type = arguments[0].type;

        if (!WhichDataType(type.get()).isUInt64())
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "The only argument for function {} must be UInt64. "
                "Found {} instead.", getName(), type->getName());

        return getDataType();
    }

    bool useDefaultImplementationForConstants() const override { return true; }

    ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        const ColumnPtr & column = arguments[0].column;
        const ColumnUInt64 * column_concrete = checkAndGetColumn<ColumnUInt64>(column.get());

        if (!column_concrete)
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of argument of function {}",
                column->getName(), getName());

        const typename ColumnVector<UInt64>::Container & data = column_concrete->getData();
        const std::function<void()> check_cancellation = makeCancellationCheck(getName());
        return getResultColumn(data, input_rows_count, check_cancellation);
    }

protected:
    virtual DataTypePtr getDataType() const = 0;
    virtual ColumnPtr getResultColumn(
        const typename ColumnVector<UInt64>::Container & data,
        size_t input_rows_count,
        const std::function<void()> & check_cancellation) const = 0;
    virtual void
    setResult(ResultT & result, const Dwarf::LocationInfo & location, const VectorWithMemoryTracking<Dwarf::SymbolizedFrame> & frames) const = 0;

    struct Cache
    {
        std::mutex mutex;
        Arena arena;
        using Map = HashMap<uintptr_t, ResultT>;
        Map map;
        UnorderedMapWithMemoryTracking<std::string, Dwarf> dwarfs;
    };

    mutable Cache cache;

    ResultT impl(uintptr_t addr) const
    {
        /// 0 is the stored form of frames outside the main executable.
        if (!addr)
            return {};

        const SymbolIndex & symbol_index = SymbolIndex::instance();

        if (const auto * object = symbol_index.thisObject())
        {
#if defined(OS_DARWIN)
            if (!object->dsym)
                return {object->name};
            auto dwarf_it = cache.dwarfs.try_emplace(object->name, object->dsym).first;
            /// Convert the offset from the image start to the linked (pre-ASLR) address for DWARF lookup.
            uintptr_t dwarf_addr = addr + uintptr_t(object->address_begin) - object->slide;
#else
            auto dwarf_it = cache.dwarfs.try_emplace(object->name, object->elf).first;
            if (!std::filesystem::exists(object->name))
                return {};
            uintptr_t dwarf_addr = addr;
#endif

            Dwarf::LocationInfo location;
            VectorWithMemoryTracking<Dwarf::SymbolizedFrame> frames; // NOTE: not used in FAST mode.
            ResultT result;
            if (dwarf_it->second.findAddress(dwarf_addr, location, locationInfoMode, frames))
            {
                setResult(result, location, frames);
                return result;
            }
            return {object->name};
        }
        return {};
    }

    ResultT implCached(uintptr_t addr, const std::function<void()> & check_cancellation) const
    {
        std::lock_guard lock(cache.mutex);
        if (auto * found = cache.map.find(addr))
            return found->getMapped();

        /// A miss is a DWARF lookup, and the whole block is symbolized inside one call.
        if (check_cancellation)
            check_cancellation();
        ResultT result = impl(addr);

        typename Cache::Map::LookupResult it;
        bool inserted = false;
        cache.map.emplace(addr, it, inserted);
        it->getMapped() = std::move(result);
        return it->getMapped();
    }
};

}

#endif
