#include <Interpreters/JIT/CompileRegexpBitstream.h>

#if USE_EMBEDDED_COMPILER

#include <Common/Exception.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/RegexpJIT/BitstreamProgram.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Interpreters/JIT/CHJIT.h>
#include <Interpreters/JIT/CompileRegexp.h>

#include <llvm/IR/BasicBlock.h>
#include <llvm/IR/Constants.h>
#include <llvm/IR/DerivedTypes.h>
#include <llvm/IR/Function.h>
#include <llvm/IR/IRBuilder.h>
#include <llvm/IR/Intrinsics.h>
#include <llvm/IR/Module.h>
#include <llvm/IR/Verifier.h>

#include <algorithm>
#include <utility>


namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_COMPILE_CODE;
    extern const int LOGICAL_ERROR;
}

using namespace RegexpJIT;

namespace
{

constexpr unsigned BLOCK_BYTES = 64;

VectorWithMemoryTracking<std::pair<uint8_t, uint8_t>> byteRanges(const CharSet & set)
{
    VectorWithMemoryTracking<std::pair<uint8_t, uint8_t>> ranges;
    for (unsigned c = 0; c < 256;)
    {
        if (!set.contains(static_cast<uint8_t>(c)))
        {
            ++c;
            continue;
        }
        unsigned hi = c;
        while (hi + 1 < 256 && set.contains(static_cast<uint8_t>(hi + 1)))
            ++hi;
        ranges.emplace_back(static_cast<uint8_t>(c), static_cast<uint8_t>(hi));
        c = hi + 1;
    }
    return ranges;
}

/// An iteration of the function is a block of 64 bytes: streams are `i64`, carries go to the next iteration.
class BitstreamEmitter
{
public:
    BitstreamEmitter(llvm::Module & module_, const BitstreamProgram & program_)
        : module(module_)
        , context(module_.getContext())
        , b(context)
        , program(program_)
        , values(program_.ops.size(), nullptr)
        , carry_in(program_.initial_carries.size(), nullptr)
        , carry_out(program_.initial_carries.size(), nullptr)
    {
    }

    void emit()
    {
        auto * ptr_type = b.getPtrTy();
        auto * i64 = b.getInt64Ty();
        auto * func_type = llvm::FunctionType::get(b.getVoidTy(), {ptr_type, i64, ptr_type, ptr_type, ptr_type}, false);
        function = llvm::Function::Create(func_type, llvm::Function::ExternalLinkage, "regexp_bitstream", module);
        setJITFunctionType<JITRegexpBitstreamFunc>(*function);

        auto * data_arg = function->getArg(0);
        auto * num_blocks_arg = function->getArg(1);
        auto * last_bytes_arg = function->getArg(2);
        auto * out_arg = function->getArg(3);
        auto * carries_arg = function->getArg(4);

        auto * entry = newBB("entry");
        auto * block = newBB("block");
        auto * done = newBB("done");
        auto * ret = newBB("ret");

        const size_t num_carries = program.initial_carries.size();

        b.SetInsertPoint(entry);
        resume_slots.resize(program.loops.size());
        for (const auto & loop : program.loops)
            for (StreamId id : loop.body)
                if (program.ops[id].kind == StreamOpKind::Loop)
                    for (size_t i = 0; i < program.loops[program.ops[id].loop].vars.size(); ++i)
                        resume_slots[program.ops[id].loop].push_back(b.CreateAlloca(i64));
        VectorWithMemoryTracking<llvm::Value *> initial_carries(num_carries);
        for (size_t i = 0; i < num_carries; ++i)
            initial_carries[i] = b.CreateLoad(i64, b.CreateConstInBoundsGEP1_64(i64, carries_arg, i));
        b.CreateCondBr(b.CreateICmpEQ(num_blocks_arg, b.getInt64(0)), ret, block);

        b.SetInsertPoint(block);
        auto * index = b.CreatePHI(i64, 2);
        index->addIncoming(b.getInt64(0), entry);
        VectorWithMemoryTracking<llvm::PHINode *> carry_phis(num_carries);
        for (size_t i = 0; i < num_carries; ++i)
        {
            carry_phis[i] = b.CreatePHI(i64, 2);
            carry_phis[i]->addIncoming(initial_carries[i], entry);
            carry_in[i] = carry_phis[i];
        }

        for (const auto & slots : resume_slots)
            for (auto * slot : slots)
                b.CreateStore(b.getInt64(0), slot);
        block_begin = b.CreateGEP(b.getInt8Ty(), data_arg, b.CreateShl(index, 6));
        shifted_bytes.clear();
        last_byte = b.CreateLoad(i64, b.CreateInBoundsGEP(i64, last_bytes_arg, index));
        if (program.previous_last_byte_slot)
        {
            previous_last_byte = carry_in[*program.previous_last_byte_slot];
            carry_out[*program.previous_last_byte_slot] = last_byte;
        }

        for (StreamId id : program.prologue)
            emitOp(id);
        emitRowMasks();
        emitNonAscii();
        emitSequence(program.top);

        b.CreateStore(value(program.result), b.CreateInBoundsGEP(i64, out_arg, index));

        auto * latch = b.GetInsertBlock();
        auto * next_index = b.CreateAdd(index, b.getInt64(1));
        index->addIncoming(next_index, latch);
        for (size_t i = 0; i < num_carries; ++i)
        {
            if (!carry_out[i])
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The carry {} of a regexp bit stream program is not computed", i);
            carry_phis[i]->addIncoming(carry_out[i], latch);
        }
        b.CreateCondBr(b.CreateICmpEQ(next_index, num_blocks_arg), done, block);

        b.SetInsertPoint(done);
        for (size_t i = 0; i < num_carries; ++i)
            b.CreateStore(carry_out[i], b.CreateConstInBoundsGEP1_64(i64, carries_arg, i));
        b.CreateBr(ret);

        b.SetInsertPoint(ret);
        b.CreateRetVoid();

        std::string verify_error;
        llvm::raw_string_ostream os(verify_error);
        if (llvm::verifyFunction(*function, &os))
            throw Exception(ErrorCodes::CANNOT_COMPILE_CODE, "JIT regexp bit stream matcher produced invalid IR: {}", verify_error);
    }

private:
    llvm::Module & module;
    llvm::LLVMContext & context;
    llvm::IRBuilder<> b;
    const BitstreamProgram & program;

    llvm::Function * function = nullptr;
    llvm::Value * block_begin = nullptr;
    /// The 64 bytes from `shift` bytes before the block. The caller has 63 bytes before every block.
    MapWithMemoryTracking<uint8_t, llvm::Value *> shifted_bytes;
    llvm::Value * last_byte = nullptr;
    llvm::Value * previous_last_byte = nullptr;
    /// For each `amount` of an `InRow`: the positions with a row end among the `amount` bytes before them.
    MapWithMemoryTracking<uint8_t, llvm::Value *> row_masks;
    VectorWithMemoryTracking<llvm::Value *> values;
    VectorWithMemoryTracking<llvm::Value *> carry_in;
    VectorWithMemoryTracking<llvm::Value *> carry_out;
    /// Per loop, where a nested loop keeps its variables when it finishes, to resume from them: see `emitLoop`.
    VectorWithMemoryTracking<VectorWithMemoryTracking<llvm::Value *>> resume_slots;

    llvm::BasicBlock * newBB(const char * name) { return llvm::BasicBlock::Create(context, name, function); }

    llvm::Value * value(StreamId id)
    {
        if (!values[id])
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A regexp bit stream op uses the stream {} before it is computed", id);
        return values[id];
    }

    llvm::Value * splat(uint8_t c) { return b.CreateVectorSplat(BLOCK_BYTES, b.getInt8(c)); }

    /// A mask of the bytes of a block as a stream, byte `i` at bit `i`, which a `bitcast` gives only on a little-endian target.
    llvm::Value * maskBits(llvm::Value * mask)
    {
        llvm::Value * bits = b.CreateBitCast(mask, b.getInt64Ty());
        if (module.getDataLayout().isBigEndian())
            bits = b.CreateUnaryIntrinsic(llvm::Intrinsic::bitreverse, bits);
        return bits;
    }

    llvm::Value * bytesAt(uint8_t shift)
    {
        auto & loaded = shifted_bytes[shift];
        if (!loaded)
            loaded = b.CreateAlignedLoad(
                llvm::FixedVectorType::get(b.getInt8Ty(), BLOCK_BYTES), b.CreateGEP(b.getInt8Ty(), block_begin, b.getInt64(-int64_t{shift})),
                llvm::Align(1));
        return loaded;
    }

    static bool hasCarry(const StreamOp & op) { return op.kind == StreamOpKind::Advance || op.kind == StreamOpKind::MatchStar; }

    /// The ops of `BitstreamProgram::non_ascii` run only in blocks with a byte >= 0x80 or a carry.
    void emitNonAscii()
    {
        if (program.non_ascii.empty())
            return;

        auto * i64 = b.getInt64Ty();
        llvm::Value * pending = maskBits(b.CreateICmpSLT(bytesAt(0), splat(0)));
        for (StreamId id : program.non_ascii)
            if (hasCarry(program.ops[id]))
                pending = b.CreateOr(pending, carry_in[program.ops[id].carry_slot]);

        auto * ascii = b.GetInsertBlock();
        auto * compute = newBB("non_ascii");
        auto * join = newBB("non_ascii_done");
        b.CreateCondBr(b.CreateICmpNE(pending, b.getInt64(0)), compute, join);

        b.SetInsertPoint(compute);
        emitSequence(program.non_ascii);
        auto * computed = b.GetInsertBlock();
        b.CreateBr(join);

        b.SetInsertPoint(join);
        auto merge = [&](llvm::Value *& computed_value)
        {
            auto * phi = b.CreatePHI(i64, 2);
            phi->addIncoming(computed_value, computed);
            phi->addIncoming(b.getInt64(0), ascii);
            computed_value = phi;
        };
        for (StreamId id : program.non_ascii)
        {
            merge(values[id]);
            if (hasCarry(program.ops[id]))
                merge(carry_out[program.ops[id].carry_slot]);
        }
    }

    /// The bytes of `set` as a mask: a comparison per range of the set, or of its complement if it has fewer.
    llvm::Value * emitClass(const CharSet & set, uint8_t shift)
    {
        const size_t count = set.count();
        if (count == 0)
            return b.getInt64(0);
        if (count == 256)
            return b.getInt64(~0ULL);

        CharSet complement = set;
        complement.invert();
        auto * bytes = bytesAt(shift);
        auto ranges = byteRanges(set);
        auto complement_ranges = byteRanges(complement);
        const bool use_complement = complement_ranges.size() < ranges.size();
        if (use_complement)
            ranges = std::move(complement_ranges);

        llvm::Value * mask = nullptr;
        for (auto [lo, hi] : ranges)
        {
            llvm::Value * in_range = nullptr;
            if (lo == hi)
                in_range = b.CreateICmpEQ(bytes, splat(lo));
            else if (lo == 0)
                in_range = b.CreateICmpULE(bytes, splat(hi));
            else if (hi == 0xFF)
                in_range = b.CreateICmpUGE(bytes, splat(lo));
            else
                in_range = b.CreateICmpULE(b.CreateSub(bytes, splat(lo)), splat(static_cast<uint8_t>(hi - lo)));
            mask = mask ? b.CreateOr(mask, in_range) : in_range;
        }

        llvm::Value * bits = maskBits(mask);
        return use_complement ? b.CreateNot(bits) : bits;
    }

    void emitSequence(const VectorWithMemoryTracking<StreamId> & ids)
    {
        for (StreamId id : ids)
            emitOp(id);
    }

    void emitOp(StreamId id)
    {
        const StreamOp & op = program.ops[id];
        switch (op.kind)
        {
            case StreamOpKind::Class:
                values[id] = emitClass(op.set, op.shift);
                break;
            case StreamOpKind::LastByte:
                values[id] = last_byte;
                break;
            case StreamOpKind::And:
                values[id] = b.CreateAnd(value(op.a), value(op.b));
                break;
            case StreamOpKind::Or:
                values[id] = b.CreateOr(value(op.a), value(op.b));
                break;
            case StreamOpKind::AndNot:
                values[id] = b.CreateAnd(value(op.a), b.CreateNot(value(op.b)));
                break;
            case StreamOpKind::Advance:
            {
                auto * a = value(op.a);
                values[id] = b.CreateOr(b.CreateShl(a, op.amount), carry_in[op.carry_slot]);
                carry_out[op.carry_slot] = b.CreateLShr(a, 64 - op.amount);
                break;
            }
            case StreamOpKind::InRow:
                values[id] = b.CreateAnd(value(op.a), b.CreateNot(row_masks.at(op.amount)));
                break;
            case StreamOpKind::MatchStar:
            {
                auto * m = value(op.a);
                auto * c = value(op.b);
                auto * sum1 = b.CreateBinaryIntrinsic(llvm::Intrinsic::uadd_with_overflow, b.CreateAnd(m, c), c);
                auto * sum2 = b.CreateBinaryIntrinsic(llvm::Intrinsic::uadd_with_overflow, b.CreateExtractValue(sum1, 0), carry_in[op.carry_slot]);
                auto * overflow = b.CreateOr(b.CreateExtractValue(sum1, 1), b.CreateExtractValue(sum2, 1));
                carry_out[op.carry_slot] = b.CreateZExt(overflow, b.getInt64Ty());
                values[id] = b.CreateOr(b.CreateXor(b.CreateExtractValue(sum2, 0), c), m);
                break;
            }
            case StreamOpKind::LoopVar:
                /// Defined by its `Loop`.
                break;
            case StreamOpKind::Loop:
                emitLoop(op.loop);
                break;
        }
    }

    /// The masks of all `InRow`, branch-free since literals in a block are hard to predict; windows are shared.
    void emitRowMasks()
    {
        row_masks.clear();
        unsigned max_amount = 0;
        for (const auto & op : program.ops)
            if (op.kind == StreamOpKind::InRow)
            {
                row_masks[op.amount] = nullptr;
                max_amount = std::max<unsigned>(max_amount, op.amount);
            }
        if (row_masks.empty())
            return;

        auto * i128 = b.getInt128Ty();
        auto * last_bytes = b.CreateOr(b.CreateShl(b.CreateZExt(last_byte, i128), 64), b.CreateZExt(previous_last_byte, i128));
        VectorWithMemoryTracking<llvm::Value *> windows{b.CreateShl(last_bytes, 1)};
        for (unsigned width = 1; width * 2 <= max_amount; width *= 2)
            windows.push_back(b.CreateOr(windows.back(), b.CreateShl(windows.back(), width)));
        for (auto & [amount, mask] : row_masks)
        {
            llvm::Value * moved = nullptr;
            unsigned offset = 0;
            for (size_t j = windows.size(); j > 0; --j)
            {
                const unsigned width = 1u << (j - 1);
                if (amount - offset < width)
                    continue;
                auto * part = offset ? b.CreateShl(windows[j - 1], offset) : windows[j - 1];
                moved = moved ? b.CreateOr(moved, part) : part;
                offset += width;
            }
            mask = b.CreateTrunc(b.CreateLShr(moved, 64), b.getInt64Ty());
        }
    }

    /// A nested loop resumes from its last fixpoint in the block, where variables only grow: iterations add up instead of multiplying.
    void emitLoop(uint32_t loop_index)
    {
        const StreamLoop & loop = program.loops[loop_index];
        const auto & slots = resume_slots[loop_index];
        VectorWithMemoryTracking<llvm::Value *> starts(loop.vars.size());
        for (size_t i = 0; i < loop.vars.size(); ++i)
        {
            starts[i] = value(loop.inits[i]);
            if (!slots.empty())
                starts[i] = b.CreateOr(starts[i], b.CreateLoad(b.getInt64Ty(), slots[i]));
        }

        auto * pre = b.GetInsertBlock();
        auto * header = newBB("fixpoint");
        b.CreateBr(header);
        b.SetInsertPoint(header);

        VectorWithMemoryTracking<llvm::PHINode *> phis(loop.vars.size());
        for (size_t i = 0; i < loop.vars.size(); ++i)
        {
            phis[i] = b.CreatePHI(b.getInt64Ty(), 2);
            phis[i]->addIncoming(starts[i], pre);
            values[loop.vars[i]] = phis[i];
        }

        emitSequence(loop.body);

        auto * latch = b.GetInsertBlock();
        llvm::Value * changed = b.getFalse();
        for (size_t i = 0; i < loop.vars.size(); ++i)
        {
            auto * next = value(loop.nexts[i]);
            changed = b.CreateOr(changed, b.CreateICmpNE(next, phis[i]));
            phis[i]->addIncoming(next, latch);
        }
        auto * exit = newBB("fixpoint_done");
        b.CreateCondBr(changed, header, exit);
        b.SetInsertPoint(exit);
        for (size_t i = 0; i < slots.size(); ++i)
            b.CreateStore(phis[i], slots[i]);
    }
};

}

void emitRegexpBitstreamFunction(llvm::Module & module, const BitstreamProgram & program)
{
    BitstreamEmitter emitter(module, program);
    emitter.emit();
}

}

#endif
