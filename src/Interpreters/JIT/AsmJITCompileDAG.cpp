#include <Interpreters/JIT/AsmJITCompileDAG.h>

#if USE_ASMJIT

#include <Columns/ColumnConst.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <Functions/IFunction.h>
#include <Interpreters/JIT/callJITFunction.h>
#include <Common/Exception.h>
#include <base/clickhouseGetEnv.h>

#include <asmjit/core.h>
#include <asmjit/ujit.h>

#include <algorithm>
#include <array>
#include <bit>
#include <limits>
#include <memory>
#include <cstdlib>
#include <cstring>
#include <optional>
#include <string_view>


namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_COMPILE_CODE;
    extern const int LOGICAL_ERROR;
}

namespace AsmJIT
{

namespace
{

using namespace asmjit;
using namespace asmjit::ujit;

enum class Kind : uint8_t
{
    UInt,
    Int,
    Float,
};

struct NumType
{
    Kind kind = Kind::UInt;
    UInt8 size = 0;

    bool operator==(const NumType &) const = default;
    [[nodiscard]] bool isFloat() const { return kind == Kind::Float; }
    [[nodiscard]] bool isInteger() const { return kind != Kind::Float; }
    /// As `is_signed_v`: floats are signed.
    [[nodiscard]] bool isSigned() const { return kind != Kind::UInt; }
};

std::optional<NumType> toNumType(const IDataType & type)
{
    switch (type.getTypeId())
    {
        case TypeIndex::UInt8: return NumType{Kind::UInt, 1};
        case TypeIndex::UInt16: return NumType{Kind::UInt, 2};
        case TypeIndex::UInt32: return NumType{Kind::UInt, 4};
        case TypeIndex::UInt64: return NumType{Kind::UInt, 8};
        case TypeIndex::Int8: return NumType{Kind::Int, 1};
        case TypeIndex::Int16: return NumType{Kind::Int, 2};
        case TypeIndex::Int32: return NumType{Kind::Int, 4};
        case TypeIndex::Int64: return NumType{Kind::Int, 8};
        case TypeIndex::Float32: return NumType{Kind::Float, 4};
        case TypeIndex::Float64: return NumType{Kind::Float, 8};
        /// Dates are only compared with dates of the same type, see `isCompilableComparison`.
        case TypeIndex::Date: return NumType{Kind::UInt, 2};
        case TypeIndex::Date32: return NumType{Kind::Int, 4};
        case TypeIndex::DateTime: return NumType{Kind::UInt, 4};
        default: return {};
    }
}

/// A conversion to these types makes every non-zero value 1, see `FunctionCast::compile`.
bool isBoolLike(const DataTypePtr & type)
{
    return isBool(type) || isSimpleAggregateFunctionOfBool(*type);
}

bool isDateLike(const IDataType & type)
{
    auto id = type.getTypeId();
    return id == TypeIndex::Date || id == TypeIndex::Date32 || id == TypeIndex::DateTime;
}

/// `NumberTraits::ResultOfIf`, the type that two numbers are compared as.
std::optional<NumType> resultOfIf(NumType a, NumType b)
{
    if (a == b)
        return a;

    const bool has_float = a.isFloat() || b.isFloat();
    const bool has_integer = a.isInteger() || b.isInteger();
    const bool has_signed = a.isSigned() || b.isSigned();
    const bool has_unsigned = !a.isSigned() || !b.isSigned();

    auto size_if = [](bool cond, UInt8 size) { return cond ? size : UInt8(0); };
    const UInt8 max_size_of_unsigned_integer = std::max(size_if(!a.isSigned(), a.size), size_if(!b.isSigned(), b.size));
    const UInt8 max_size_of_signed_integer = std::max(size_if(a.isSigned(), a.size), size_if(b.isSigned(), b.size));
    const UInt8 max_size_of_integer = std::max(size_if(a.isInteger(), a.size), size_if(b.isInteger(), b.size));
    const UInt8 max_size_of_float = std::max(size_if(a.isFloat(), a.size), size_if(b.isFloat(), b.size));

    const bool needs_wider_type = (has_float && has_integer && max_size_of_integer >= max_size_of_float)
        || (has_signed && has_unsigned && max_size_of_unsigned_integer >= max_size_of_signed_integer);

    const UInt8 max_size = std::max(a.size, b.size);
    const UInt8 size = needs_wider_type ? UInt8(max_size * 2) : max_size;

    if (has_float)
    {
        if (size == 4)
            return NumType{Kind::Float, 4};
        if (size == 8)
            return NumType{Kind::Float, 8};
        return {};
    }

    if (size > 8)
        return {};
    return NumType{has_signed ? Kind::Int : Kind::UInt, size};
}

bool canCast(NumType from, NumType to)
{
    if (from == to)
        return true;
    if (from.isInteger() && to.isInteger())
        return true;
    if (from.isInteger() && to.isFloat())
        return from.size <= 4;
    if (from.isFloat() && to.isFloat())
        return true;
    /// Float to integer is not supported.
    return false;
}

enum class Op : uint8_t
{
    Plus,
    Minus,
    Multiply,
    Divide,
    Negate,
    Abs,
    Equals,
    NotEquals,
    Less,
    Greater,
    LessOrEquals,
    GreaterOrEquals,
    And,
    Or,
    Xor,
    Not,
    If,
    MultiIf,
    Convert,
    Cast,
};

std::optional<Op> getOp(std::string_view name)
{
    static constexpr std::pair<std::string_view, Op> ops[] = {
        {"plus", Op::Plus},
        {"minus", Op::Minus},
        {"multiply", Op::Multiply},
        {"divide", Op::Divide},
        {"negate", Op::Negate},
        {"abs", Op::Abs},
        {"equals", Op::Equals},
        {"notEquals", Op::NotEquals},
        {"less", Op::Less},
        {"greater", Op::Greater},
        {"lessOrEquals", Op::LessOrEquals},
        {"greaterOrEquals", Op::GreaterOrEquals},
        {"and", Op::And},
        {"or", Op::Or},
        {"xor", Op::Xor},
        {"not", Op::Not},
        {"if", Op::If},
        {"multiIf", Op::MultiIf},
        {"toUInt8", Op::Convert},
        {"toUInt16", Op::Convert},
        {"toUInt32", Op::Convert},
        {"toUInt64", Op::Convert},
        {"toInt8", Op::Convert},
        {"toInt16", Op::Convert},
        {"toInt32", Op::Convert},
        {"toInt64", Op::Convert},
        {"toFloat32", Op::Convert},
        {"toFloat64", Op::Convert},
        {"_CAST", Op::Cast},
        {"CAST", Op::Cast},
    };

    for (const auto & [op_name, op] : ops)
        if (op_name == name)
            return op;
    return {};
}

bool isComparison(Op op)
{
    return op == Op::Equals || op == Op::NotEquals || op == Op::Less || op == Op::Greater || op == Op::LessOrEquals
        || op == Op::GreaterOrEquals;
}

/// The type that the arguments of a comparison are converted to before they are compared, see `compileComparison`.
std::optional<NumType> comparisonType(const IDataType & left, const IDataType & right)
{
    auto l = toNumType(left);
    auto r = toNumType(right);
    if (!l || !r)
        return {};
    if (isDateLike(left) || isDateLike(right))
    {
        if (!left.equals(right))
            return {};
        return l;
    }
    return resultOfIf(*l, *r);
}

bool isSupportedFunctionImpl(const IFunctionBase & function, const DataTypes & argument_types)
{
    auto op = getOp(function.getName());
    if (!op)
        return false;

    auto result = toNumType(*function.getResultType());
    if (!result)
        return false;

    /// A conversion to `Bool` is compiled as `x != 0`. Other functions with a `Bool` result take `Bool` values.
    if (isBoolLike(function.getResultType()) && *op != Op::Cast && *op != Op::Convert)
    {
        if (*op != Op::If && *op != Op::MultiIf)
            return false;
        for (size_t i = 1; i < argument_types.size(); i += 2)
            if (!isBoolLike(argument_types[i]))
                return false;
        if (!isBoolLike(argument_types.back()))
            return false;
    }

    /// Dates are not converted to numbers here: a conversion between a date and another type, or arithmetic on dates, is
    /// not compiled, as by LLVM. A comparison of dates is checked by `comparisonType`.
    if (!isComparison(*op))
    {
        const DataTypePtr & result_type = function.getResultType();
        const size_t compiled_arguments = *op == Op::Cast ? 1 : argument_types.size();
        for (size_t i = 0; i < compiled_arguments; ++i)
        {
            const bool is_condition = (*op == Op::If || *op == Op::MultiIf) && i % 2 == 0 && i + 1 < argument_types.size();
            if (is_condition)
                continue;
            if ((isDateLike(*argument_types[i]) || isDateLike(*result_type)) && !argument_types[i]->equals(*result_type))
                return false;
        }
        if (isDateLike(*result_type) && *op != Op::If && *op != Op::MultiIf && *op != Op::Cast && *op != Op::Convert)
            return false;
    }

    if (*op == Op::Cast)
    {
        /// The second argument is the name of the type, which is not compiled.
        if (argument_types.size() != 2)
            return false;
        auto from = toNumType(*argument_types[0]);
        return from && canCast(*from, *result);
    }

    std::vector<NumType> args;
    for (const auto & type : argument_types)
    {
        auto arg = toNumType(*type);
        if (!arg)
            return false;
        args.push_back(*arg);
    }

    switch (*op)
    {
        case Op::Plus:
        case Op::Minus:
        case Op::Multiply:
        case Op::Divide:
            if (args.size() != 2 || !canCast(args[0], *result) || !canCast(args[1], *result))
                return false;
            if (*op == Op::Divide)
                return result->isFloat();
            /// There is no vector multiplication of 8-bit integers.
            if (*op == Op::Multiply && result->isInteger() && result->size == 1)
                return false;
            return true;
        case Op::Negate:
            return args.size() == 1 && canCast(args[0], *result);
        case Op::Abs:
            return args.size() == 1 && args[0].size == result->size && args[0].isFloat() == result->isFloat();
        case Op::Equals:
        case Op::NotEquals:
        case Op::Less:
        case Op::Greater:
        case Op::LessOrEquals:
        case Op::GreaterOrEquals:
        {
            if (args.size() != 2)
                return false;
            auto type = comparisonType(*argument_types[0], *argument_types[1]);
            return type && canCast(args[0], *type) && canCast(args[1], *type);
        }
        case Op::And:
        case Op::Or:
        case Op::Xor:
            return args.size() >= 2;
        case Op::Not:
            return args.size() == 1;
        case Op::If:
            return args.size() == 3 && canCast(args[1], *result) && canCast(args[2], *result);
        case Op::MultiIf:
        {
            if (args.size() < 3 || args.size() % 2 == 0)
                return false;
            for (size_t i = 1; i < args.size(); i += 2)
                if (!canCast(args[i], *result))
                    return false;
            return canCast(args.back(), *result);
        }
        case Op::Convert:
            return args.size() == 1 && canCast(args[0], *result);
        case Op::Cast:
            return false;
    }
}

/** The values of the expression for the rows of one block. `rows` values of `t.size` bytes take `rows * t.size / 16`
  * vector registers, or the low bytes of one register if they take less than 16 bytes.
  * A boolean can be held as a mask: each element of `t.size` bytes is all ones or all zeros.
  */
struct Value
{
    std::vector<Vec> parts;
    NumType t;
    bool is_mask = false;
    /// The bits of a constant, so that its casts are computed at compile time.
    std::optional<UInt64> constant;
    /// The value before it was extended to a wider integer type, for a widening multiplication.
    std::shared_ptr<const Value> narrow;

    Value() = default;
    Value(std::vector<Vec> parts_, NumType t_, bool is_mask_ = false)
        : parts(std::move(parts_)), t(t_), is_mask(is_mask_)
    {
    }
};

/// The error of asmjit, which is reported after the code generation: an exception must not be thrown through asmjit.
class RecordingErrorHandler : public ErrorHandler
{
public:
    void handle_error(Error err, const char * message, BaseEmitter *) override
    {
        if (error == Error::kOk)
        {
            error = err;
            error_message = message ? message : "";
        }
    }

    Error error = Error::kOk;
    std::string error_message;
};

UInt64 maskBits(UInt8 size)
{
    return size >= 8 ? ~UInt64(0) : (UInt64(1) << (size * 8)) - 1;
}

/// A constant of type `from` converted to `to`, as the vector code converts it.
UInt64 castConstantBits(UInt64 bits, NumType from, NumType to)
{
    bits &= maskBits(from.size);

    if (from.isFloat())
    {
        double value = 0;
        if (from.size == 4)
            value = static_cast<double>(std::bit_cast<Float32>(static_cast<UInt32>(bits)));
        else
            value = std::bit_cast<Float64>(bits);

        if (to.isInteger())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unsupported cast in the asmjit JIT");
        if (to.size == 4)
            return std::bit_cast<UInt32>(static_cast<Float32>(value));
        return std::bit_cast<UInt64>(value);
    }

    Int64 signed_value = 0;
    if (from.isSigned())
    {
        const UInt32 shift = 64 - from.size * 8;
        signed_value = static_cast<Int64>(bits << shift) >> shift;
    }
    else
        signed_value = static_cast<Int64>(bits);

    if (to.isInteger())
        return static_cast<UInt64>(signed_value) & maskBits(to.size);

    if (to.size == 4)
    {
        Float32 value = from.isSigned() ? static_cast<Float32>(signed_value) : static_cast<Float32>(bits);
        return std::bit_cast<UInt32>(value);
    }
    Float64 value = from.isSigned() ? static_cast<Float64>(signed_value) : static_cast<Float64>(bits);
    return std::bit_cast<UInt64>(value);
}

class Codegen
{
public:
    static constexpr UInt32 vector_bytes = 16;

    Codegen(UniCompiler & uc_, const CompileDAG & dag_)
        : uc(uc_)
        , dag(dag_)
    {
        UInt8 widest = 1;
        UInt8 narrowest = 8;
        auto account = [&](UInt8 size)
        {
            widest = std::max(widest, size);
            narrowest = std::min(narrowest, size);
        };

        for (size_t i = 0; i < dag.getNodesCount(); ++i)
        {
            const auto & node = dag[i];
            if (node.type == CompileDAG::CompileType::CONSTANT && node.skip_compile)
                continue;
            account(getType(*node.result_type).size);
            if (node.type == CompileDAG::CompileType::FUNCTION)
            {
                account(getType(*node.function->getResultType()).size);
                if (isComparison(*getOp(node.function->getName())))
                {
                    const auto & argument_types = node.function->getArgumentTypes();
                    account(comparisonType(*argument_types[0], *argument_types[1])->size);
                }
            }
        }

        /// A block fills the registers of the narrowest type, but the widest type takes at most 4 registers.
        rows = std::min<UInt32>(vector_bytes / narrowest, 4 * vector_bytes / widest);
    }

    [[nodiscard]] UInt32 getRows() const { return rows; }

    /// The constants of the expression, before the loop.
    void prepareConstants()
    {
        constants.resize(dag.getNodesCount());
        for (size_t i = 0; i < dag.getNodesCount(); ++i)
        {
            const auto & node = dag[i];
            if (node.type != CompileDAG::CompileType::CONSTANT || node.skip_compile)
                continue;

            auto type = getType(*node.result_type);
            const auto & data_column = node.column->getDataColumn();
            auto data = data_column.getDataAt(0);
            if (data.size() != type.size)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected size {} of the constant of type {}", data.size(), node.result_type->getName());

            UInt64 bits = 0;
            memcpy(&bits, data.data(), type.size);
            constants[i] = makeConstant(bits, type);
        }
    }

    /// The code for the block `block_index` of rows from `input_ptrs`, which point to the first row of each input of the DAG.
    Value emitBlock(const std::vector<Gp> & input_ptrs, int32_t block_index)
    {
        std::vector<Value> values(dag.getNodesCount());
        size_t input_index = 0;

        for (size_t i = 0; i < dag.getNodesCount(); ++i)
        {
            const auto & node = dag[i];
            switch (node.type)
            {
                case CompileDAG::CompileType::INPUT:
                {
                    auto type = getType(*node.result_type);
                    Value value({}, type);
                    const int32_t offset = block_index * int32_t(rows * type.size);
                    for (UInt32 part = 0; part < partsCount(type.size); ++part)
                    {
                        Vec v = uc.new_vec128();
                        uc.emit_vm(loadOp(partBytes(type.size)), v, mem_ptr(input_ptrs[input_index], offset + int32_t(part * vector_bytes)), Alignment(1));
                        value.parts.push_back(v);
                    }
                    values[i] = std::move(value);
                    ++input_index;
                    break;
                }
                case CompileDAG::CompileType::CONSTANT:
                {
                    values[i] = constants[i];
                    break;
                }
                case CompileDAG::CompileType::FUNCTION:
                {
                    std::vector<Value> args;
                    for (size_t arg : node.arguments)
                        args.push_back(values[arg]);
                    Value result = emitFunction(*node.function, args);
                    auto node_type = getType(*node.result_type);
                    if (result.is_mask ? node_type != NumType{Kind::UInt, 1} : result.t != node_type)
                        result = cast(result, node_type);
                    values[i] = std::move(result);
                    break;
                }
            }
        }

        return values.back();
    }

    /// Stores the result of `emitBlock` as a value of `type`.
    void storeResult(Value result, NumType type, const Gp & result_ptr, int32_t block_index)
    {
        result = cast(result, type);
        if (result.is_mask || result.constant)
            result = Value(materialize(result), type);
        const int32_t offset = block_index * int32_t(rows * type.size);
        for (UInt32 part = 0; part < result.parts.size(); ++part)
            uc.emit_mv(storeOp(partBytes(type.size)), mem_ptr(result_ptr, offset + int32_t(part * vector_bytes)), result.parts[part], Alignment(1));
    }

    static NumType getType(const IDataType & type)
    {
        auto result = toNumType(type);
        if (!result)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Type {} is not supported by the asmjit JIT", type.getName());
        return *result;
    }

private:
    UniCompiler & uc;
    const CompileDAG & dag;
    UInt32 rows = 16;
    std::vector<Value> constants;

    struct BroadcastEntry
    {
        UInt64 bits;
        UInt8 size;
        Vec v;
    };
    std::vector<BroadcastEntry> broadcast_cache;

    struct TableEntry
    {
        std::array<uint8_t, 16> bytes;
        Vec v;
    };
    std::vector<TableEntry> table_cache;

    [[nodiscard]] UInt32 partsCount(UInt8 size) const { return std::max<UInt32>(1, rows * size / vector_bytes); }
    [[nodiscard]] UInt32 partBytes(UInt8 size) const { return std::min<UInt32>(vector_bytes, rows * size); }
    /// Whether a part holds 16 bytes of values of `size` bytes: then extending it gives two parts.
    [[nodiscard]] bool isFull(UInt8 size) const { return rows * size >= vector_bytes; }

    static UniOpVM loadOp(UInt32 bytes)
    {
        switch (bytes)
        {
            case 1: return UniOpVM::kLoad8;
            case 2: return UniOpVM::kLoad16_U16;
            case 4: return UniOpVM::kLoad32_U32;
            case 8: return UniOpVM::kLoad64_U64;
            case 16: return UniOpVM::kLoad128_U64;
            default: throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected size of a load {}", bytes);
        }
    }

    static UniOpMV storeOp(UInt32 bytes)
    {
        switch (bytes)
        {
            case 1: return UniOpMV::kStore8;
            case 2: return UniOpMV::kStore16_U16;
            case 4: return UniOpMV::kStore32_U32;
            case 8: return UniOpMV::kStore64_U64;
            case 16: return UniOpMV::kStore128_U64;
            default: throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected size of a store {}", bytes);
        }
    }

    /// A vector of `bits` in every element of `size` bytes. It is materialized once, at the start of the function.
    Vec broadcast(UInt64 bits, UInt8 size)
    {
        bits &= maskBits(size);

        for (const auto & entry : broadcast_cache)
            if (entry.bits == bits && entry.size == size)
                return entry.v;

        Vec v = uc.new_vec128();
        {
            ScopedInjector inject(uc.cc, &uc._func_init_hook);
            if (bits == 0)
            {
                uc.v_zero_i(v);
            }
            else
            {
                Gp gp = uc.new_gp64();
                uc.mov(gp, Imm(bits));
                UniOpVV op = size == 1 ? UniOpVV::kBroadcastU8 : size == 2 ? UniOpVV::kBroadcastU16 : size == 4 ? UniOpVV::kBroadcastU32 : UniOpVV::kBroadcastU64;
                uc.emit_2v(op, v, gp);
            }
        }
        broadcast_cache.push_back({bits, size, v});
        return v;
    }

    Value makeConstant(UInt64 bits, NumType type)
    {
        bits &= maskBits(type.size);
        Vec v = broadcast(bits, type.size);
        Value r(std::vector<Vec>(partsCount(type.size), v), type);
        r.constant = bits;
        return r;
    }

    Value makeMaskConstant(bool value, UInt8 width)
    {
        Vec v = broadcast(value ? ~UInt64(0) : 0, width);
        return Value(std::vector<Vec>(partsCount(width), v), NumType{Kind::UInt, width}, true);
    }

    /// A 16-byte constant, materialized once, at the start of the function.
    Vec table(const std::array<uint8_t, 16> & bytes)
    {
        for (const auto & entry : table_cache)
            if (entry.bytes == bytes)
                return entry.v;

        Vec v = uc.new_vec128();
        Mem mem = uc.cc->new_const(ConstPoolScope::kLocal, bytes.data(), bytes.size());
        {
            ScopedInjector inject(uc.cc, &uc._func_init_hook);
            uc.emit_vm(UniOpVM::kLoad128_U64, v, mem, Alignment(16));
        }
        table_cache.push_back({bytes, v});
        return v;
    }

    Vec emit3(UniOpVVV op, const Vec & a, const Vec & b)
    {
        Vec r = uc.new_vec128();
        uc.emit_3v(op, r, a, b);
        return r;
    }

    Vec emit2(UniOpVV op, const Vec & a)
    {
        Vec r = uc.new_vec128();
        uc.emit_2v(op, r, a);
        return r;
    }

    std::vector<Vec> map3(UniOpVVV op, const std::vector<Vec> & a, const std::vector<Vec> & b)
    {
        chassert(a.size() == b.size());
        std::vector<Vec> r;
        for (size_t i = 0; i < a.size(); ++i)
            r.push_back(emit3(op, a[i], b[i]));
        return r;
    }

    std::vector<Vec> map2(UniOpVV op, const std::vector<Vec> & a)
    {
        std::vector<Vec> r;
        for (const auto & v : a)
            r.push_back(emit2(op, v));
        return r;
    }

    std::vector<Vec> shiftLeft(const std::vector<Vec> & a, UInt8 size, UInt32 shift)
    {
        UniOpVVI op = size == 2 ? UniOpVVI::kSllU16 : size == 4 ? UniOpVVI::kSllU32 : UniOpVVI::kSllU64;
        std::vector<Vec> r;
        for (const auto & v : a)
        {
            Vec d = uc.new_vec128();
            uc.emit_2vi(op, d, v, shift);
            r.push_back(d);
        }
        return r;
    }

    std::vector<Vec> bitNot(const std::vector<Vec> & a)
    {
        std::vector<Vec> r;
        Vec ones = broadcast(~UInt64(0), 8);
        for (const auto & v : a)
            r.push_back(emit3(UniOpVVV::kXorU64, v, ones));
        return r;
    }

    /// Extends integers of `from` bytes to `2 * from` bytes.
    std::vector<Vec> widenInteger(const std::vector<Vec> & parts, UInt8 from, bool is_signed)
    {
        UniOpVV lo = UniOpVV::kCvtU32LoToU64;
        UniOpVV hi = UniOpVV::kCvtU32HiToU64;
        switch (from)
        {
            case 1: lo = is_signed ? UniOpVV::kCvtI8LoToI16 : UniOpVV::kCvtU8LoToU16; hi = is_signed ? UniOpVV::kCvtI8HiToI16 : UniOpVV::kCvtU8HiToU16; break;
            case 2: lo = is_signed ? UniOpVV::kCvtI16LoToI32 : UniOpVV::kCvtU16LoToU32; hi = is_signed ? UniOpVV::kCvtI16HiToI32 : UniOpVV::kCvtU16HiToU32; break;
            default: lo = is_signed ? UniOpVV::kCvtI32LoToI64 : UniOpVV::kCvtU32LoToU64; hi = is_signed ? UniOpVV::kCvtI32HiToI64 : UniOpVV::kCvtU32HiToU64; break;
        }

        std::vector<Vec> r;
        for (const auto & v : parts)
        {
            r.push_back(emit2(lo, v));
            if (isFull(from))
                r.push_back(emit2(hi, v));
        }
        return r;
    }

    /// Truncates integers of `from` bytes to `from / 2` bytes. A mask is narrowed with signed saturation, which keeps it.
    std::vector<Vec> narrowInteger(const std::vector<Vec> & parts, UInt8 from, bool is_mask)
    {
        const UInt8 to = from / 2;

        std::array<uint8_t, 16> bytes{};
        bytes.fill(0x80);
        for (UInt32 e = 0; e < vector_bytes / from; ++e)
            for (UInt32 k = 0; k < to; ++k)
                bytes[e * to + k] = static_cast<uint8_t>(e * from + k);

        if (is_mask)
        {
            /// All bytes of an element of a mask are the same, so a mask of 64-bit elements is one of 32-bit elements.
            UniOpVVV packs = from == 2 ? UniOpVVV::kPacksI16_I8 : UniOpVVV::kPacksI32_I16;
            if (parts.size() == 1)
                return {emit3(packs, parts[0], parts[0])};
            std::vector<Vec> r;
            for (size_t i = 0; i + 1 < parts.size(); i += 2)
                r.push_back(emit3(packs, parts[i], parts[i + 1]));
            return r;
        }

        if (parts.size() == 1)
            return {emit3(UniOpVVV::kSwizzlev_U8, parts[0], table(bytes))};

        std::vector<Vec> r;
        for (size_t i = 0; i + 1 < parts.size(); i += 2)
        {
            {
                Vec lo = emit3(UniOpVVV::kSwizzlev_U8, parts[i], table(bytes));
                Vec hi = emit3(UniOpVVV::kSwizzlev_U8, parts[i + 1], table(bytes));
                r.push_back(emit3(UniOpVVV::kInterleaveLoU64, lo, hi));
            }
        }
        return r;
    }

    std::vector<Vec> resizeInteger(std::vector<Vec> parts, UInt8 from, UInt8 to, bool is_signed, bool is_mask = false)
    {
        for (; from < to; from *= 2)
            parts = widenInteger(parts, from, is_signed);
        for (; from > to; from /= 2)
            parts = narrowInteger(parts, from, is_mask);
        return parts;
    }

    /// A boolean (a mask or a constant) as `UInt8` 0 or 1, held in elements of its width.
    std::vector<Vec> materialize(const Value & x)
    {
        if (x.is_mask)
            return map3(UniOpVVV::kAndU64, x.parts, std::vector<Vec>(x.parts.size(), broadcast(1, x.t.size)));
        return x.parts;
    }

    /// A mask of `x != 0` in elements of `width` bytes.
    Value toMask(Value x, UInt8 width)
    {
        if (x.constant)
        {
            bool value = false;
            if (x.t.isFloat())
                value = x.t.size == 4 ? std::bit_cast<Float32>(static_cast<UInt32>(*x.constant)) != 0 : std::bit_cast<Float64>(*x.constant) != 0;
            else
                value = *x.constant != 0;
            return makeMaskConstant(value, width);
        }

        if (!x.is_mask)
        {
            std::vector<Vec> mask;
            Vec zero = broadcast(0, x.t.size);
            std::vector<Vec> zeros(x.parts.size(), zero);
            if (x.t.isFloat())
                mask = map3(x.t.size == 4 ? UniOpVVV::kCmpNeF32 : UniOpVVV::kCmpNeF64, x.parts, zeros);
            else
                mask = bitNot(map3(intOp(UniOpVVV::kCmpEqU8, x.t.size), x.parts, zeros));
            x = Value(std::move(mask), NumType{Kind::UInt, x.t.size}, true);
        }

        /// Every byte of a mask element is the same, so it is extended by the sign or narrowed with saturation.
        if (x.t.size != width)
            x = Value(resizeInteger(x.parts, x.t.size, width, true, true), NumType{Kind::UInt, width}, true);
        return x;
    }

    std::vector<Vec> f32ToF64(const std::vector<Vec> & parts)
    {
        std::vector<Vec> r;
        for (const auto & v : parts)
        {
            r.push_back(emit2(UniOpVV::kCvtF32LoToF64, v));
            if (isFull(4))
                r.push_back(emit2(UniOpVV::kCvtF32HiToF64, v));
        }
        return r;
    }

    std::vector<Vec> f64ToF32(const std::vector<Vec> & parts)
    {
        if (parts.size() == 1)
            return {emit2(UniOpVV::kCvtF64ToF32Lo, parts[0])};
        std::vector<Vec> r;
        for (size_t i = 0; i + 1 < parts.size(); i += 2)
            r.push_back(emit3(UniOpVVV::kInterleaveLoU64, emit2(UniOpVV::kCvtF64ToF32Lo, parts[i]), emit2(UniOpVV::kCvtF64ToF32Lo, parts[i + 1])));
        return r;
    }

    Value cast(Value x, NumType to)
    {
        if (x.constant && !x.is_mask)
        {
            if (x.t == to)
                return x;
            return makeConstant(castConstantBits(*x.constant, x.t, to), to);
        }

        if (x.is_mask)
            x = Value(materialize(x), NumType{Kind::UInt, x.t.size});

        if (x.t == to)
            return x;

        if (x.t.isInteger() && to.isInteger())
        {
            Value r(resizeInteger(x.parts, x.t.size, to.size, x.t.isSigned()), to);
            if (to.size > x.t.size)
                r.narrow = x.narrow ? x.narrow : std::make_shared<const Value>(x);
            return r;
        }

        if (x.t.isInteger() && to.isFloat())
        {
            if (x.t.size < 4 || x.t.kind == Kind::Int)
            {
                auto v = resizeInteger(x.parts, x.t.size, 4, x.t.isSigned());
                if (to.size == 4)
                    return Value(map2(UniOpVV::kCvtI32ToF32, v), to);
                std::vector<Vec> r;
                for (const auto & p : v)
                {
                    r.push_back(emit2(UniOpVV::kCvtI32LoToF64, p));
                    if (isFull(4))
                        r.push_back(emit2(UniOpVV::kCvtI32HiToF64, p));
                }
                return Value(std::move(r), to);
            }
            if (x.t.size == 4)
            {
                /// `UInt32` is exact in `Float64`: the bits of the number are put into the mantissa of 2^52.
                auto v = resizeInteger(x.parts, 4, 8, false);
                Vec magic = broadcast(0x4330000000000000ULL, 8);
                std::vector<Vec> magics(v.size(), magic);
                v = map3(UniOpVVV::kSubF64, map3(UniOpVVV::kOrU64, v, magics), magics);
                if (to.size == 4)
                    v = f64ToF32(v);
                return Value(std::move(v), to);
            }
        }

        if (x.t.isFloat() && to.isFloat())
            return Value(to.size == 8 ? f32ToF64(x.parts) : f64ToF32(x.parts), to);

        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unsupported cast in the asmjit JIT");
    }

    static UniOpVVV intOp(UniOpVVV op8, UInt8 size)
    {
        /// The operations for the sizes of 8, 16, 32 and 64 bits are consecutive.
        UInt32 index = size == 1 ? 0 : size == 2 ? 1 : size == 4 ? 2 : 3;
        return static_cast<UniOpVVV>(static_cast<UInt32>(op8) + index);
    }

    static UniOpVVV cmpOp(UniOpVVV op_i8, UInt8 size, bool is_signed)
    {
        /// `kCmpGtI8, kCmpGtU8, kCmpGtI16, ...`: signed and unsigned are interleaved.
        UInt32 index = size == 1 ? 0 : size == 2 ? 1 : size == 4 ? 2 : 3;
        return static_cast<UniOpVVV>(static_cast<UInt32>(op_i8) + index * 2 + (is_signed ? 0 : 1));
    }

    Value emitComparison(Op op, NumType type, Value a, Value b)
    {
        a = cast(a, type);
        b = cast(b, type);

        std::vector<Vec> mask;
        if (type.isFloat())
        {
            const bool f32 = type.size == 4;
            switch (op)
            {
                case Op::Equals: mask = map3(f32 ? UniOpVVV::kCmpEqF32 : UniOpVVV::kCmpEqF64, a.parts, b.parts); break;
                case Op::NotEquals: mask = map3(f32 ? UniOpVVV::kCmpNeF32 : UniOpVVV::kCmpNeF64, a.parts, b.parts); break;
                case Op::Less: mask = map3(f32 ? UniOpVVV::kCmpLtF32 : UniOpVVV::kCmpLtF64, a.parts, b.parts); break;
                case Op::Greater: mask = map3(f32 ? UniOpVVV::kCmpGtF32 : UniOpVVV::kCmpGtF64, a.parts, b.parts); break;
                case Op::LessOrEquals: mask = map3(f32 ? UniOpVVV::kCmpLeF32 : UniOpVVV::kCmpLeF64, a.parts, b.parts); break;
                case Op::GreaterOrEquals: mask = map3(f32 ? UniOpVVV::kCmpGeF32 : UniOpVVV::kCmpGeF64, a.parts, b.parts); break;
                default: throw Exception(ErrorCodes::LOGICAL_ERROR, "Not a comparison");
            }
        }
        else
        {
            const UInt8 s = type.size;
            const bool sig = type.isSigned();
            switch (op)
            {
                case Op::Equals: mask = map3(intOp(UniOpVVV::kCmpEqU8, s), a.parts, b.parts); break;
                case Op::NotEquals: mask = bitNot(map3(intOp(UniOpVVV::kCmpEqU8, s), a.parts, b.parts)); break;
                case Op::Less: mask = map3(cmpOp(UniOpVVV::kCmpLtI8, s, sig), a.parts, b.parts); break;
                case Op::Greater: mask = map3(cmpOp(UniOpVVV::kCmpGtI8, s, sig), a.parts, b.parts); break;
                case Op::LessOrEquals: mask = map3(cmpOp(UniOpVVV::kCmpLeI8, s, sig), a.parts, b.parts); break;
                case Op::GreaterOrEquals: mask = map3(cmpOp(UniOpVVV::kCmpGeI8, s, sig), a.parts, b.parts); break;
                default: throw Exception(ErrorCodes::LOGICAL_ERROR, "Not a comparison");
            }
        }

        return Value(std::move(mask), NumType{Kind::UInt, type.size}, true);
    }

    /// The value as a 32-bit integer, if it was extended from one that fits: for `smull` and `umull`.
    std::optional<Value> narrowTo32(const Value & x, bool is_signed)
    {
        if (x.is_mask)
            return {};
        NumType type32{is_signed ? Kind::Int : Kind::UInt, 4};
        if (x.constant)
        {
            const Int64 value = static_cast<Int64>(*x.constant);
            if (is_signed ? (value < std::numeric_limits<Int32>::min() || value > std::numeric_limits<Int32>::max()) : (*x.constant > std::numeric_limits<UInt32>::max()))
                return {};
            return makeConstant(*x.constant, type32);
        }
        const Value & n = x.narrow ? *x.narrow : x;
        if (n.t.isFloat() || n.t.size > 4)
            return {};
        /// A signed 32-bit multiplication takes unsigned integers of at most 16 bits, an unsigned one takes no signed integers.
        if (is_signed ? (!n.t.isSigned() && n.t.size == 4) : n.t.isSigned())
            return {};
        return cast(n, type32);
    }

    std::optional<Value> emitWideningMultiply(const Value & a, const Value & b)
    {
        for (bool is_signed : {true, false})
        {
            auto a32 = narrowTo32(a, is_signed);
            auto b32 = narrowTo32(b, is_signed);
            if (!a32 || !b32)
                continue;

            UniOpVVV lo = is_signed ? UniOpVVV::kMulwLoI32 : UniOpVVV::kMulwLoU32;
            UniOpVVV hi = is_signed ? UniOpVVV::kMulwHiI32 : UniOpVVV::kMulwHiU32;
            std::vector<Vec> r;
            for (size_t i = 0; i < a32->parts.size(); ++i)
            {
                r.push_back(emit3(lo, a32->parts[i], b32->parts[i]));
                if (isFull(4))
                    r.push_back(emit3(hi, a32->parts[i], b32->parts[i]));
            }
            return Value(std::move(r), NumType{Kind::Int, 8});
        }
        return {};
    }

    /// `mask ? a : b`.
    std::vector<Vec> select(const std::vector<Vec> & mask, const std::vector<Vec> & a, const std::vector<Vec> & b)
    {
        std::vector<Vec> r;
        for (size_t i = 0; i < mask.size(); ++i)
        {
            Vec d = uc.new_vec128();
            uc.emit_4v(UniOpVVVV::kBlendV_U8, d, b[i], a[i], mask[i]);
            r.push_back(d);
        }
        return r;
    }

    Value emitFunction(const IFunctionBase & function, const std::vector<Value> & args)
    {
        const Op op = *getOp(function.getName());
        const NumType result = getType(*function.getResultType());

        switch (op)
        {
            case Op::Plus:
            case Op::Minus:
            case Op::Multiply:
            case Op::Divide:
            {
                if (op == Op::Multiply && result.isInteger())
                {
                    /// Multiplication by a power of two is a shift.
                    for (size_t k = 0; k < 2; ++k)
                    {
                        if (!args[k].constant || args[k].is_mask)
                            continue;
                        const UInt64 c = castConstantBits(*args[k].constant, args[k].t, result);
                        if (c == 0 || (c & (c - 1)) != 0)
                            continue;
                        Value other = cast(args[1 - k], result);
                        const UInt32 shift = static_cast<UInt32>(std::countr_zero(c));
                        if (shift == 0)
                            return other;
                        return Value(shiftLeft(other.parts, result.size, shift), result);
                    }

                    /// There is no vector multiplication of 64-bit integers, but there is a widening one of 32-bit integers.
                    if (result.size == 8)
                    {
                        if (auto product = emitWideningMultiply(args[0], args[1]))
                        {
                            product->t = result;
                            return *product;
                        }
                    }
                }

                Value a = cast(args[0], result);
                Value b = cast(args[1], result);
                UniOpVVV vop = UniOpVVV::kAddU8;
                if (result.isFloat())
                {
                    const bool f32 = result.size == 4;
                    switch (op)
                    {
                        case Op::Plus: vop = f32 ? UniOpVVV::kAddF32 : UniOpVVV::kAddF64; break;
                        case Op::Minus: vop = f32 ? UniOpVVV::kSubF32 : UniOpVVV::kSubF64; break;
                        case Op::Multiply: vop = f32 ? UniOpVVV::kMulF32 : UniOpVVV::kMulF64; break;
                        default: vop = f32 ? UniOpVVV::kDivF32 : UniOpVVV::kDivF64; break;
                    }
                }
                else
                {
                    switch (op)
                    {
                        case Op::Plus: vop = intOp(UniOpVVV::kAddU8, result.size); break;
                        case Op::Minus: vop = intOp(UniOpVVV::kSubU8, result.size); break;
                        default: vop = result.size == 2 ? UniOpVVV::kMulU16 : result.size == 4 ? UniOpVVV::kMulU32 : UniOpVVV::kMulU64; break;
                    }
                }
                return Value(map3(vop, a.parts, b.parts), result);
            }
            case Op::Negate:
            {
                Value a = cast(args[0], result);
                if (result.isFloat())
                    return Value(map2(result.size == 4 ? UniOpVV::kNegF32 : UniOpVV::kNegF64, a.parts), result);
                return Value(map3(intOp(UniOpVVV::kSubU8, result.size), std::vector<Vec>(a.parts.size(), broadcast(0, result.size)), a.parts), result);
            }
            case Op::Abs:
            {
                Value a = cast(args[0], args[0].is_mask ? NumType{Kind::UInt, 1} : args[0].t);
                std::vector<Vec> v = a.parts;
                if (a.t.isFloat())
                    v = map2(a.t.size == 4 ? UniOpVV::kAbsF32 : UniOpVV::kAbsF64, v);
                else if (a.t.isSigned())
                    v = map2(a.t.size == 1 ? UniOpVV::kAbsI8 : a.t.size == 2 ? UniOpVV::kAbsI16 : a.t.size == 4 ? UniOpVV::kAbsI32 : UniOpVV::kAbsI64, v);
                return Value(std::move(v), result);
            }
            case Op::Equals:
            case Op::NotEquals:
            case Op::Less:
            case Op::Greater:
            case Op::LessOrEquals:
            case Op::GreaterOrEquals:
            {
                const auto & argument_types = function.getArgumentTypes();
                auto type = *comparisonType(*argument_types[0], *argument_types[1]);
                return emitComparison(op, type, args[0], args[1]);
            }
            case Op::And:
            case Op::Or:
            case Op::Xor:
            {
                /// Masks are narrowed rather than extended: it takes fewer instructions.
                UInt8 width = 8;
                for (const auto & arg : args)
                    width = std::min(width, arg.t.size);
                std::vector<Vec> acc = toMask(args[0], width).parts;
                UniOpVVV vop = op == Op::And ? UniOpVVV::kAndU64 : op == Op::Or ? UniOpVVV::kOrU64 : UniOpVVV::kXorU64;
                for (size_t i = 1; i < args.size(); ++i)
                    acc = map3(vop, acc, toMask(args[i], width).parts);
                return Value(std::move(acc), NumType{Kind::UInt, width}, true);
            }
            case Op::Not:
            {
                Value mask = toMask(args[0], args[0].t.size);
                return Value(bitNot(mask.parts), mask.t, true);
            }
            case Op::If:
            case Op::MultiIf:
            {
                Value acc = cast(args.back(), result);
                for (size_t i = args.size() - 1; i >= 2; i -= 2)
                {
                    Value mask = toMask(args[i - 2], result.size);
                    Value then = cast(args[i - 1], result);
                    acc = Value(select(mask.parts, then.parts, acc.parts), result);
                }
                return acc;
            }
            case Op::Convert:
            case Op::Cast:
                if (isBoolLike(function.getResultType()))
                    return toMask(args[0], args[0].t.size);
                return cast(args[0], result);
        }
    }
};

JitRuntime & getRuntime()
{
    static JitRuntime runtime;
    return runtime;
}

}

bool isEnabled()
{
#if !USE_EMBEDDED_COMPILER
    return true;
#else
    static const bool enabled = []
    {
        const char * value = clickhouseGetEnv("CLICKHOUSE_EXPRESSION_JIT_BACKEND");
        return value && std::string_view(value) == "asmjit";
    }();
    return enabled;
#endif
}

bool isConversionToBool(const DataTypePtr & from, const DataTypePtr & to)
{
    return isBoolLike(to) && !isBoolLike(from);
}

bool isSupportedType(const IDataType & type)
{
    return toNumType(type).has_value();
}

ColumnNumbers getArgumentsThatDontParticipateInCompilation(const IFunctionBase & function)
{
    auto op = getOp(function.getName());
    if (op && *op == Op::Cast)
        return {1};
    return {};
}

bool isSupportedFunction(const IFunctionBase & function, const DataTypes & argument_types)
{
    return isSupportedFunctionImpl(function, argument_types);
}

CompiledExpression compile(const CompileDAG & dag)
{
    auto & runtime = getRuntime();

    RecordingErrorHandler error_handler;
    CodeHolder code;
    code.init(runtime.environment());
    code.set_error_handler(&error_handler);

    /// For the development of the prototype: prints the generated code.
    const bool dump = clickhouseGetEnv("CLICKHOUSE_ASMJIT_DUMP") != nullptr;
    StringLogger logger;
    if (dump)
        code.set_logger(&logger);

    BackendCompiler cc(&code);
    UniCompiler uc(&cc, runtime.cpu_features(), {});
    uc.init_vec_width(VecWidth::k128);

    Codegen codegen(uc, dag);
    const UInt32 lanes = codegen.getRows();

    /// The tag that `callJITFunction` checks, right before the entry of the function.
    cc.embed_uint32(jitFunctionTag<JITCompiledFunction>());

    FuncNode * func = uc.add_func(FuncSignature::build<void, size_t, ColumnData *>());
    Gp rows = uc.new_gpz("rows");
    Gp columns = uc.new_gp_ptr("columns");
    func->set_arg(0, rows);
    func->set_arg(1, columns);

    std::vector<Gp> input_ptrs;
    std::vector<UInt32> input_sizes;
    for (size_t i = 0; i < dag.getNodesCount(); ++i)
    {
        if (dag[i].type != CompileDAG::CompileType::INPUT)
            continue;
        Gp ptr = uc.new_gp_ptr("input");
        uc.load(ptr, mem_ptr(columns, int32_t(input_ptrs.size() * sizeof(ColumnData) + offsetof(ColumnData, data))));
        input_ptrs.push_back(ptr);
        input_sizes.push_back(Codegen::getType(*dag[i].result_type).size);
    }

    const NumType result_type = Codegen::getType(*dag.back().result_type);
    Gp result_ptr = uc.new_gp_ptr("result");
    uc.load(result_ptr, mem_ptr(columns, int32_t(input_ptrs.size() * sizeof(ColumnData) + offsetof(ColumnData, data))));

    codegen.prepareConstants();

    /// The main loop processes `unroll` blocks, the tail processes one block at a time:
    /// the last block can be incomplete, its rows past the end are in the padding of the columns.
    const UInt32 unroll = std::clamp<UInt32>(16 / lanes, 1, 4);

    Label main_loop = uc.new_label();
    Label tail = uc.new_label();
    Label tail_loop = uc.new_label();
    Label done = uc.new_label();

    auto advance = [&](UInt32 blocks)
    {
        for (size_t i = 0; i < input_ptrs.size(); ++i)
            uc.emit_3i(UniOpRRR::kAdd, input_ptrs[i], input_ptrs[i], Imm(blocks * lanes * input_sizes[i]));
        uc.emit_3i(UniOpRRR::kAdd, result_ptr, result_ptr, Imm(blocks * lanes * result_type.size));
    };

    uc.emit_j_if(tail, ucmp_lt(rows, Imm(unroll * lanes)));
    uc.bind(main_loop);
    for (UInt32 block = 0; block < unroll; ++block)
        codegen.storeResult(codegen.emitBlock(input_ptrs, int32_t(block)), result_type, result_ptr, int32_t(block));
    advance(unroll);
    uc.emit_3i(UniOpRRR::kSub, rows, rows, Imm(unroll * lanes));
    uc.emit_j_if(main_loop, ucmp_ge(rows, Imm(unroll * lanes)));

    uc.bind(tail);
    uc.emit_j_if(done, cmp_eq(rows, Imm(0)));
    uc.bind(tail_loop);
    codegen.storeResult(codegen.emitBlock(input_ptrs, 0), result_type, result_ptr, 0);
    advance(1);
    uc.emit_j_if(done, ucmp_le(rows, Imm(lanes)));
    uc.emit_3i(UniOpRRR::kSub, rows, rows, Imm(lanes));
    uc.emit_j(tail_loop);

    uc.bind(done);
    uc.end_func();
    cc.finalize();

    if (error_handler.error != Error::kOk)
        throw Exception(ErrorCodes::CANNOT_COMPILE_CODE, "Cannot compile expression {} with asmjit: {}", dag.dump(), error_handler.error_message);

    if (dump)
        fprintf(stderr, "asmjit code of %s:\n%s\n", dag.dump().c_str(), logger.data()); // NOLINT

    const size_t entry_offset = code.label_offset_from_base(func->label());

    void * base = nullptr;
    Error err = runtime.add(&base, &code);
    if (err != Error::kOk)
        throw Exception(ErrorCodes::CANNOT_COMPILE_CODE, "Cannot add the code of expression {} to the asmjit runtime", dag.dump());

    auto * entry = static_cast<char *>(base) + entry_offset;
    UInt32 tag = 0;
    memcpy(&tag, entry - sizeof(tag), sizeof(tag));
    if (entry_offset < sizeof(tag) || tag != jitFunctionTag<JITCompiledFunction>())
    {
        runtime.release(base);
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The tag of the function is not right before its entry in the asmjit code");
    }

    CompiledExpression result;
    result.function = reinterpret_cast<JITCompiledFunction>(entry);
    result.code = base;
    result.code_size = code.code_size();
    return result;
}

void release(const CompiledExpression & expression)
{
    if (expression.code)
        getRuntime().release(expression.code);
}

}

}

#endif
