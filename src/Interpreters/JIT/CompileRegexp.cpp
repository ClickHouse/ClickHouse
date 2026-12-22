#include <Interpreters/JIT/CompileRegexp.h>

#include "config.h"

#if USE_EMBEDDED_COMPILER

#include <bit>
#include <cstring>
#include <limits>
#include <mutex>
#include <unordered_map>
#include <vector>

#include <Common/CurrentMetrics.h>
#include <Common/Exception.h>
#include <Common/OptimizedRegularExpression.h>
#include <Common/PODArray.h>
#include <Common/ProfileEvents.h>
#include <Common/RegexpJIT/BitstreamProgram.h>
#include <Common/RegexpJIT/RegexpProgram.h>
#include <Common/SipHash.h>
#include <Common/StringUtils.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/logger_useful.h>
#include <base/types.h>

#include <Interpreters/JIT/CHJIT.h>
#include <Interpreters/JIT/CompileRegexpBitstream.h>
#include <Interpreters/JIT/CompiledExpressionCache.h>

#include <llvm/IR/BasicBlock.h>
#include <llvm/IR/Constants.h>
#include <llvm/IR/DerivedTypes.h>
#include <llvm/IR/Function.h>
#include <llvm/IR/IRBuilder.h>
#include <llvm/IR/Intrinsics.h>
#include <llvm/IR/Module.h>
#include <llvm/IR/Verifier.h>

namespace CurrentMetrics
{
    extern const Metric CompiledExpressionCacheBytes;
    extern const Metric CompiledExpressionCacheCount;
}

namespace ProfileEvents
{
    extern const Event CompileRegexpFunction;
    extern const Event RegexpBitstreamRows;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_COMPILE_CODE;
}

using namespace RegexpJIT;

namespace
{
    std::mutex regexp_jit_mutex;
    std::shared_ptr<CHJIT> regexp_jit_instance;

    /// Counts how many times each (pattern, flags) key has been seen, so a pattern is compiled only after
    /// `min_count_to_compile` uses (mirrors `compile_expressions`). It is bounded: cleared wholesale once
    /// it grows past `MAX_SEEN_COUNTER_ENTRIES`, and also reset by `resetRegexpJITInstance` (i.e. by
    /// `SYSTEM DROP COMPILED EXPRESSION CACHE`), so the default-enabled path cannot accumulate unbounded
    /// process-wide state for workloads with many unique patterns.
    std::mutex regexp_seen_counter_mutex;
    [[clang::no_destroy]] std::unordered_map<UInt128, UInt64, UInt128Hash> regexp_seen_counter;
    constexpr size_t MAX_SEEN_COUNTER_ENTRIES = 10000;
    /// Keys of the patterns rejected for bit streams, so they are not parsed for every block; bounded and reset like the counter.
    [[clang::no_destroy]] UnorderedSetWithMemoryTracking<UInt128, UInt128Hash> regexp_bitstream_rejected;
    /// Above it, RE2 is faster even if every row has the required substring: on x86, 563 block ops took 7% less time, 952 12% more.
    constexpr size_t MAX_BITSTREAM_BLOCK_OPS = 640;

    /// Members of a set listed individually are only used when the set (or its complement) is small.
    constexpr size_t SIMD_MEMBERS_MAX = 8;
    /// A quantifier with at most this many repetitions scans few bytes anyway, see `emitKnownRunEnd`.
    constexpr uint32_t MAX_REPEATS_WITHOUT_KNOWN_RUN = 16;
    constexpr uint32_t UNBOUNDED = std::numeric_limits<uint32_t>::max();
}

static std::shared_ptr<CHJIT> getRegexpJITInstancePtr()
{
    std::lock_guard lock(regexp_jit_mutex);
    if (!regexp_jit_instance)
        regexp_jit_instance = std::make_shared<CHJIT>();
    return regexp_jit_instance;
}

void resetRegexpJITInstance()
{
    {
        std::lock_guard lock(regexp_jit_mutex);
        regexp_jit_instance.reset();
    }
    {
        std::lock_guard lock(regexp_seen_counter_mutex);
        regexp_seen_counter.clear();
        regexp_bitstream_rejected.clear();
    }
}

namespace
{

/// Holds a compiled regexp matcher module and keeps its `CHJIT` instance alive (see `CompiledFunctionHolder`).
class CompiledRegexpHolder : public CompiledExpressionCacheEntry
{
public:
    CompiledRegexpHolder(
        CHJIT::CompiledModule module_, std::shared_ptr<CHJIT> jit_, void * symbol, void * code_points_symbol,
        const RegexpProgram & program)
        : CompiledExpressionCacheEntry(module_.size)
        , module(module_)
        , jit(std::move(jit_))
        , num_captures(program.num_captures)
    {
        if (program.token_end)
        {
            token_func = reinterpret_cast<JITRegexpTokenMatcherFunc>(symbol);
        }
        else
        {
            func = reinterpret_cast<JITRegexpMatcherFunc>(symbol);
            code_points_func = reinterpret_cast<JITRegexpMatcherFunc>(code_points_symbol);
        }
    }

    ~CompiledRegexpHolder() override
    {
        try
        {
            jit->deleteCompiledModule(module);
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    }

    CHJIT::CompiledModule module;
    std::shared_ptr<CHJIT> jit;
    /// The matchers of a program without `token_end`, otherwise `token_func`.
    JITRegexpMatcherFunc func = nullptr;
    JITRegexpMatcherFunc code_points_func = nullptr;
    JITRegexpTokenMatcherFunc token_func = nullptr;
    int num_captures = 1;
};

/// See `RegexpBitstreamMatcher::block_ops`.
size_t blockOps(const BitstreamProgram & program)
{
    size_t ops = program.prologue.size() + program.top.size();
    for (const auto & loop : program.loops)
        ops += loop.body.size();
    return ops;
}

/// Holds a compiled bit stream matcher, see `CompiledRegexpHolder`.
class CompiledRegexpBitstreamHolder : public CompiledExpressionCacheEntry
{
public:
    CompiledRegexpBitstreamHolder(
        CHJIT::CompiledModule module_, std::shared_ptr<CHJIT> jit_, JITRegexpBitstreamFunc func_, const BitstreamProgram & program,
        std::string program_required_substring)
        : CompiledExpressionCacheEntry(module_.size)
        , module(module_)
        , jit(std::move(jit_))
        , func(func_)
        , initial_carries(program.initial_carries)
        , matches_empty(program.matches_empty)
        , anchored_start(program.anchored_start)
        , block_ops(blockOps(program))
        , required_substring(program_required_substring)
    {
    }

    ~CompiledRegexpBitstreamHolder() override
    {
        try
        {
            jit->deleteCompiledModule(module);
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    }

    CHJIT::CompiledModule module;
    std::shared_ptr<CHJIT> jit;
    JITRegexpBitstreamFunc func = nullptr;
    VectorWithMemoryTracking<uint64_t> initial_carries;
    bool matches_empty = false;
    bool anchored_start = false;
    size_t block_ops = 0;
    std::string required_substring;
};

/// True if `op` can never advance the cursor, so it is transparent when locating the first
/// cursor-advancing operation for the leading-run skip (see `RegexpEmitter::emit`): a zero-width
/// capture marker, or an optional whose body is itself entirely zero-width (e.g. `()?`, `(?:)?`,
/// `((?:)?)?`). A `CharQuant` is never treated as zero-width, even with `min == 0`, since it can
/// still consume input; anchors are conservatively treated as opaque here (the shortcut is simply
/// not applied through them, which stays correct).
bool isZeroWidthOp(const Op & op)
{
    switch (op.kind)
    {
        case OpKind::CaptureStart:
        case OpKind::CaptureEnd:
            return true;
        case OpKind::Optional:
            for (const Op & inner : op.body)
                if (!isZeroWidthOp(inner))
                    return false;
            return true;
        default:
            return false;
    }
}

/// Emits LLVM IR for the per-string matcher described by a `RegexpProgram`.
///
/// The matcher is a depth-first, greedy, backtracking search over the program's operations,
/// expressed entirely with basic blocks: each operation either advances the cursor and continues
/// with the rest of the program (in continuation-passing style) or branches to a failure label.
/// Variable-length operations (`CharQuant`, `Optional`) introduce backtracking points - a greedy
/// "give-back" loop for quantifiers and a body/skip fork for optionals - which keeps the matcher
/// equivalent to RE2 on the supported subset without an explicit backtracking stack.
/// With `code_point_mode`, a set with bytes >= 0x80 matches code points, else bytes: see `RegexpJITMatcher`.
///
/// With `token_end` (see `getRegexpJITTokenMatcher`), the search does not stop at the first success: it tries every
/// path, keeps the end of the longest match that ends at a token end, and returns its length. That is the longest
/// match of RE2 with `longest_match`, restricted to matches that end at a token end.
class RegexpEmitter
{
public:
    RegexpEmitter(llvm::Module & module_, const RegexpProgram & program_, bool code_point_mode_)
        : module(module_)
        , context(module_.getContext())
        , b(context)
        , program(program_)
        , code_point_mode(code_point_mode_)
    {
    }

    void emit(const char * name)
    {
        if (program.token_end)
        {
            emitTokenMatcher(name);
            return;
        }

        auto * i8_ptr = bytePtrTy();
        auto * i8_ptr_ptr = i8_ptr->getPointerTo();
        auto * func_type = llvm::FunctionType::get(b.getInt8Ty(), {i8_ptr, i8_ptr, i8_ptr, i8_ptr_ptr, i8_ptr_ptr}, false);
        function = llvm::Function::Create(func_type, llvm::Function::ExternalLinkage, name, module);
        setJITFunctionType<JITRegexpMatcherFunc>(*function);

        begin_arg = function->getArg(0);
        end_arg = function->getArg(1);
        search_from_arg = function->getArg(2);
        capture_starts_arg = function->getArg(3);
        capture_ends_arg = function->getArg(4);

        auto * entry = newBB("entry");
        b.SetInsertPoint(entry);
        if (!code_point_mode && program.matches_code_points)
        {
            non_ascii_slot = b.CreateAlloca(b.getInt32Ty(), nullptr, "non_ascii");
            b.CreateStore(b.getInt32(0), non_ascii_slot);
        }

        /// `$` is handled as a trailing operation so that it participates in normal backtracking.
        top_ops = program.ops;
        if (program.anchored_end)
        {
            Op suffix;
            suffix.kind = OpKind::SuffixAnchor;
            top_ops.push_back(std::move(suffix));
        }

        auto * ret0 = newBB("no_match");
        auto * match_entry = b.GetInsertBlock();
        Cont top{&top_ops, 0, nullptr};

        if (program.anchored_start)
        {
            /// `^` can only match at `begin`, so a search that starts past `begin` finds nothing.
            auto * at_begin = b.CreateICmpEQ(search_from_arg, begin_arg);
            auto * body = newBB("anchored_body");
            b.CreateCondBr(at_begin, body, ret0);
            b.SetInsertPoint(body);
            match_start = begin_arg;
            initCaptures();
            matchAt(&top, begin_arg, ret0);
        }
        else
        {
            /// Unanchored match: try every start position from `search_from` to `end` (inclusive), leftmost wins.
            ///
            /// If the program begins with an unbounded greedy quantifier over a byte set (possibly behind
            /// leading zero-width operations - capture markers or empty optionals like `()?` / `(?:)?` -
            /// which do not move the cursor), a failed attempt at `start` also fails at every position
            /// strictly inside the consumed run: at an interior start the quantifier consumes the same run
            /// end, and the set of give-back positions it tries is a subset of those already tried (and
            /// rejected) at `start`. So the search can resume at that run's end instead of `start + 1`.
            /// Without this, patterns like `[0-9]+a` or `()?[0-9]+a` on non-matching input rescan the run at
            /// every offset and are quadratic. This shortcut is sound only for `max == UNBOUNDED`: a finite
            /// `max` can still match by aligning its bounded window later in the run. Every other quantifier
            /// avoids rescanning with `emitKnownRunEnd`, which keeps the whole search linear.
            for (const Op & op : top_ops)
            {
                if (isZeroWidthOp(op))
                    continue; /// does not move the cursor, so it does not affect the run the quantifier consumes
                if (op.kind == OpKind::CharQuant && op.max == UNBOUNDED)
                    leading_quant_op = &op;
                break; /// the first cursor-advancing operation decides
            }

            auto * loop = newBB("start_loop");
            b.CreateBr(loop);
            b.SetInsertPoint(loop);

            auto * start = b.CreatePHI(i8_ptr, 2);
            start->addIncoming(search_from_arg, match_entry);

            auto * past_end = b.CreateICmpUGT(start, end_arg);
            auto * body = newBB("start_body");
            b.CreateCondBr(past_end, ret0, body);

            b.SetInsertPoint(body);
            match_start = start;
            initCaptures();
            leading_run_end = nullptr;
            auto * attempt_fail = newBB("attempt_fail");
            matchAt(&top, start, attempt_fail);

            b.SetInsertPoint(attempt_fail);
            auto * start_plus_one = gepByte(start, 1);
            llvm::Value * start_next = start_plus_one;
            if (leading_quant_op && leading_run_end)
            {
                /// Resume at the leading quantifier's run end, but always advance by at least one byte:
                /// an empty run leaves `leading_run_end == start`, which would otherwise loop forever.
                auto * past = b.CreateICmpUGT(leading_run_end, start);
                start_next = b.CreateSelect(past, leading_run_end, start_plus_one);
            }
            b.CreateBr(loop);
            start->addIncoming(start_next, attempt_fail);
        }

        b.SetInsertPoint(ret0);
        emitReturn(0);

        std::string verify_error;
        llvm::raw_string_ostream os(verify_error);
        if (llvm::verifyFunction(*function, &os))
            throw Exception(ErrorCodes::CANNOT_COMPILE_CODE, "JIT regexp matcher produced invalid IR: {}", verify_error);
    }

private:
    void emitTokenMatcher(const char * name)
    {
        auto * i8_ptr = bytePtrTy();
        auto * func_type = llvm::FunctionType::get(b.getInt64Ty(), {i8_ptr, i8_ptr}, false);
        function = llvm::Function::Create(func_type, llvm::Function::ExternalLinkage, name, module);
        setJITFunctionType<JITRegexpTokenMatcherFunc>(*function);

        begin_arg = function->getArg(0);
        end_arg = function->getArg(1);
        match_start = begin_arg;

        auto * entry = newBB("entry");
        b.SetInsertPoint(entry);
        best_end = b.CreateAlloca(i8_ptr);
        b.CreateStore(begin_arg, best_end);
        separators_table = bakeSetTable(program.token_separators);

        top_ops = program.ops;
        auto * done = newBB("done");
        Cont top{&top_ops, 0, nullptr};
        matchAt(&top, begin_arg, done);

        b.SetInsertPoint(done);
        b.CreateRet(ptrDiff(b.CreateLoad(i8_ptr, best_end), begin_arg));

        std::string verify_error;
        llvm::raw_string_ostream os(verify_error);
        if (llvm::verifyFunction(*function, &os))
            throw Exception(ErrorCodes::CANNOT_COMPILE_CODE, "JIT regexp token matcher produced invalid IR: {}", verify_error);
    }

    /// A frame of the continuation: "match `ops[index..]`, then continue with `next`".
    struct Cont
    {
        const std::vector<Op> * ops = nullptr;
        size_t index = 0;
        const Cont * next = nullptr;
    };

    llvm::Module & module;
    llvm::LLVMContext & context;
    llvm::IRBuilder<> b;
    const RegexpProgram & program;
    const bool code_point_mode;

    llvm::Function * function = nullptr;
    llvm::Value * begin_arg = nullptr;
    llvm::Value * end_arg = nullptr;
    llvm::Value * search_from_arg = nullptr;
    llvm::Value * capture_starts_arg = nullptr;
    llvm::Value * capture_ends_arg = nullptr;
    llvm::Value * match_start = nullptr;
    std::vector<Op> top_ops;

    /// For an unanchored search whose program begins with an unbounded greedy quantifier over a byte
    /// set: the leading op (so a failed attempt can resume past its consumed run) and that run's end
    /// at the current start position. See `emit` and `emitCharQuant`.
    const Op * leading_quant_op = nullptr;
    llvm::Value * leading_run_end = nullptr;

    /// With `token_end`: the end of the longest match found so far (`begin` if none), and the table of the separators.
    llvm::Value * best_end = nullptr;
    llvm::GlobalVariable * separators_table = nullptr;

    /// Without `code_point_mode`, an `i32`: not zero if a byte >= 0x80 was read, see `RegexpJITMatcher::READ_NON_ASCII`.
    llvm::AllocaInst * non_ascii_slot = nullptr;

    /// Ors `bits`, an `i32` or an `i1`, into `non_ascii_slot`.
    void recordNonAscii(llvm::Value * bits)
    {
        if (bits->getType() != b.getInt32Ty())
            bits = b.CreateZExt(bits, b.getInt32Ty());
        b.CreateStore(b.CreateOr(b.CreateLoad(b.getInt32Ty(), non_ascii_slot), bits), non_ascii_slot);
    }

    void emitReturn(uint8_t result)
    {
        if (!non_ascii_slot)
        {
            b.CreateRet(b.getInt8(result));
            return;
        }
        b.CreateRet(b.CreateSelect(
            b.CreateICmpNE(b.CreateLoad(b.getInt32Ty(), non_ascii_slot), b.getInt32(0)),
            b.getInt8(result | RegexpJITMatcher::READ_NON_ASCII), b.getInt8(result)));
    }

    llvm::PointerType * bytePtrTy() { return b.getInt8Ty()->getPointerTo(); }
    llvm::BasicBlock * newBB(const char * name) { return llvm::BasicBlock::Create(context, name, function); }
    llvm::Value * loadByte(llvm::Value * p) { return b.CreateLoad(b.getInt8Ty(), p); }
    llvm::Value * gepByte(llvm::Value * p, int64_t off)
    {
        /// Deliberately not `inbounds`: callers (`emitLiteral`, `emitCharQuant`) form a pointer past the
        /// input and only then range-check it against `end_arg`. An `inbounds` GEP that leaves the
        /// allocated object is poison, so the subsequent comparison could be miscompiled.
        return b.CreateGEP(b.getInt8Ty(), p, llvm::ConstantInt::getSigned(b.getInt64Ty(), off));
    }
    llvm::Value * ptrDiff(llvm::Value * hi, llvm::Value * lo) { return b.CreatePtrDiff(b.getInt8Ty(), hi, lo); }

    /// A vector of `i1` as an integer with element `i` at bit `i`, which a `bitcast` gives only on a little-endian target.
    llvm::Value * maskBits(llvm::Value * mask)
    {
        const auto num_elements = llvm::cast<llvm::FixedVectorType>(mask->getType())->getNumElements();
        llvm::Value * bits = b.CreateBitCast(mask, b.getIntNTy(num_elements));
        if (module.getDataLayout().isBigEndian())
            bits = b.CreateUnaryIntrinsic(llvm::Intrinsic::bitreverse, bits);
        return bits;
    }

    void storeCapture(llvm::Value * array_arg, int index, llvm::Value * value)
    {
        /// A token matcher reports no captures.
        if (program.token_end)
            return;
        auto * elem = b.CreateInBoundsGEP(bytePtrTy(), array_arg, b.getInt32(index));
        b.CreateStore(value, elem);
    }

    void initCaptures()
    {
        auto * null_ptr = llvm::ConstantPointerNull::get(bytePtrTy());
        for (int g = 0; g < program.num_captures; ++g)
        {
            storeCapture(capture_starts_arg, g, null_ptr);
            storeCapture(capture_ends_arg, g, null_ptr);
        }
    }

    void collectCaptureIndices(const std::vector<Op> & ops, std::vector<int> & out)
    {
        for (const auto & op : ops)
        {
            if (op.kind == OpKind::CaptureStart)
                out.push_back(op.capture_index);
            else if (op.kind == OpKind::Optional)
                collectCaptureIndices(op.body, out);
        }
    }

    /// Compare a loaded byte against a literal byte, folding ASCII case when the pattern is case-insensitive.
    llvm::Value * byteEquals(llvm::Value * loaded, uint8_t literal_byte)
    {
        bool is_letter = (literal_byte >= 'a' && literal_byte <= 'z') || (literal_byte >= 'A' && literal_byte <= 'Z');
        if (program.case_insensitive && is_letter)
        {
            auto * folded = b.CreateOr(loaded, b.getInt8(0x20));
            return b.CreateICmpEQ(folded, b.getInt8(static_cast<uint8_t>(literal_byte | 0x20)));
        }
        return b.CreateICmpEQ(loaded, b.getInt8(literal_byte));
    }

    /// With `code_points`, the length of the sequence a byte starts: 1 if ASCII member, 2-4 for C2-F4, else 0.
    llvm::GlobalVariable * bakeSetTable(const CharSet & set, bool code_points = false)
    {
        auto * arr_type = llvm::ArrayType::get(b.getInt8Ty(), 256);
        std::vector<llvm::Constant *> values(256);
        for (unsigned c = 0; c < 256; ++c)
        {
            uint8_t value = set.contains(static_cast<uint8_t>(c)) ? 1 : 0;
            if (code_points && c >= 0x80)
                value = c < 0xC2 ? 0 : (c < 0xE0 ? 2 : (c < 0xF0 ? 3 : (c < 0xF5 ? 4 : 0)));
            values[c] = b.getInt8(value);
        }
        auto * init = llvm::ConstantArray::get(arr_type, values);
        return new llvm::GlobalVariable(
            module, arr_type, /* isConstant */ true, llvm::GlobalValue::PrivateLinkage, init, "regexp_set");
    }

    /// Whether the byte at `p` is in the set of `set_table`, or starts a code point of it, see `bakeSetTable`.
    llvm::Value * emitIsInSet(llvm::Value * p, llvm::GlobalVariable * set_table)
    {
        auto * table_elem = b.CreateInBoundsGEP(
            set_table->getValueType(), set_table, {b.getInt64(0), b.CreateZExt(loadByte(p), b.getInt64Ty())});
        return b.CreateICmpNE(loadByte(table_elem), b.getInt8(0));
    }

    static std::vector<uint8_t> listMembers(const CharSet & set, bool complement)
    {
        std::vector<uint8_t> members;
        for (unsigned c = 0; c < 256; ++c)
            if (set.contains(static_cast<uint8_t>(c)) != complement)
                members.push_back(static_cast<uint8_t>(c));
        return members;
    }

    /// Emit a scan that consumes the maximal run of bytes that are in `set`, starting at `cursor`,
    /// stopping at the first byte not in `set` or at `scan_limit` (which callers set to `end` for an
    /// unbounded quantifier, or to `cursor + max` for a bounded one so the scan does no more work than
    /// the cap allows). Leaves the insert point at a fresh block where the returned value (a pointer to
    /// the stop position) is available. With `code_points`, see `emitConsumeCodePointRun`.
    llvm::Value * emitConsumeRun(llvm::Value * cursor, const CharSet & set, llvm::Value * scan_limit, bool code_points = false)
    {
        if (code_points)
            return emitConsumeCodePointRun(cursor, set, scan_limit);
        /// Whether to record that the run goes over a byte >= 0x80, see `non_ascii_slot`.
        const bool record = non_ascii_slot && !set.isAsciiOnly();

        size_t in_count = set.count();
        if (in_count == 0)
            return cursor;
        if (in_count == 256)
        {
            /// Every byte is in the set: the run extends to `scan_limit` without reading the bytes.
            if (record)
                recordNonAscii(b.CreateICmpNE(cursor, scan_limit));
            return scan_limit;
        }
        if (record && 256 - in_count <= SIMD_MEMBERS_MAX)
            return emitConsumeNonAsciiByteRun(cursor, set, scan_limit);

        /// Pick the cheaper set to test with SIMD: the members themselves, or the stop set (complement).
        bool stop_when_member = false;
        std::vector<uint8_t> members;
        bool use_simd = true;
        if (in_count <= SIMD_MEMBERS_MAX)
        {
            members = listMembers(set, /* complement */ false);
            stop_when_member = false; /// stop at the first byte that is NOT one of the members.
        }
        else if (256 - in_count <= SIMD_MEMBERS_MAX)
        {
            members = listMembers(set, /* complement */ true);
            stop_when_member = true; /// stop at the first byte that IS a stop member.
        }
        else
        {
            use_simd = false;
        }

        auto * set_table = bakeSetTable(set);
        auto * vec_type = llvm::FixedVectorType::get(b.getInt8Ty(), 16);
        auto * i32 = b.getInt32Ty();

        auto * pre = b.GetInsertBlock();
        auto * loop = newBB("scan_loop");
        auto * scalar_step = newBB("scan_scalar");
        auto * scalar_test = newBB("scan_test");
        auto * advance1 = newBB("scan_adv1");
        auto * done = newBB("scan_done");

        llvm::BasicBlock * simd_body = nullptr;
        llvm::BasicBlock * simd_hit = nullptr;
        llvm::BasicBlock * advance16 = nullptr;
        if (use_simd)
        {
            simd_body = newBB("scan_simd");
            simd_hit = newBB("scan_simd_hit");
            advance16 = newBB("scan_adv16");
        }

        b.CreateBr(loop);
        b.SetInsertPoint(loop);
        auto * p = b.CreatePHI(bytePtrTy(), 3);
        p->addIncoming(cursor, pre);
        /// With `record` (then the loop is scalar), not zero if a byte before `p` is >= 0x80.
        llvm::PHINode * high = nullptr;
        if (record)
        {
            chassert(!use_simd);
            high = b.CreatePHI(i32, 2);
            high->addIncoming(b.getInt32(0), pre);
        }

        auto * done_phi_block = done;
        b.SetInsertPoint(done);
        auto * run_end = b.CreatePHI(bytePtrTy(), use_simd ? 3 : 2);
        llvm::PHINode * high_end = record ? b.CreatePHI(i32, 2) : nullptr;
        b.SetInsertPoint(loop);

        if (use_simd)
        {
            auto * remaining = ptrDiff(scan_limit, p);
            auto * has16 = b.CreateICmpUGE(remaining, b.getInt64(16));
            b.CreateCondBr(has16, simd_body, scalar_step);

            b.SetInsertPoint(simd_body);
            auto * vec = b.CreateAlignedLoad(vec_type, p, llvm::Align(1));
            llvm::Value * match_vec = nullptr;
            for (uint8_t m : members)
            {
                auto * splat = b.CreateVectorSplat(16, b.getInt8(m));
                auto * eq = b.CreateICmpEQ(vec, splat);
                match_vec = match_vec ? b.CreateOr(match_vec, eq) : eq;
            }
            auto * match_mask = maskBits(match_vec);
            auto * stop_mask = stop_when_member ? match_mask : b.CreateNot(match_mask);
            auto * any_stop = b.CreateICmpNE(stop_mask, b.getInt16(0));
            b.CreateCondBr(any_stop, simd_hit, advance16);

            b.SetInsertPoint(simd_hit);
            auto * cttz = llvm::Intrinsic::getOrInsertDeclaration(&module, llvm::Intrinsic::cttz, {b.getInt16Ty()});
            auto * tz = b.CreateCall(cttz, {stop_mask, b.getTrue()});
            auto * hit = b.CreateInBoundsGEP(b.getInt8Ty(), p, b.CreateZExt(tz, b.getInt64Ty()));
            run_end->addIncoming(hit, simd_hit);
            b.CreateBr(done);

            b.SetInsertPoint(advance16);
            auto * p16 = gepByte(p, 16);
            b.CreateBr(loop);
            p->addIncoming(p16, advance16);
        }
        else
        {
            b.CreateBr(scalar_step);
        }

        b.SetInsertPoint(scalar_step);
        auto * at_end = b.CreateICmpEQ(p, scan_limit);
        run_end->addIncoming(p, scalar_step);
        if (record)
            high_end->addIncoming(high, scalar_step);
        b.CreateCondBr(at_end, done, scalar_test);

        b.SetInsertPoint(scalar_test);
        auto * in_set = emitIsInSet(p, set_table);
        run_end->addIncoming(p, scalar_test);
        llvm::Value * byte_high = nullptr;
        if (record)
        {
            high_end->addIncoming(high, scalar_test);
            byte_high = b.CreateZExt(b.CreateICmpSLT(loadByte(p), b.getInt8(0)), i32);
        }
        b.CreateCondBr(in_set, advance1, done);

        b.SetInsertPoint(advance1);
        auto * p1 = gepByte(p, 1);
        if (record)
            high->addIncoming(b.CreateOr(high, byte_high), advance1);
        b.CreateBr(loop);
        p->addIncoming(p1, advance1);

        b.SetInsertPoint(done_phi_block);
        if (record)
            recordNonAscii(high_end);
        return run_end;
    }

    /// `emitConsumeRun` of a set with bytes >= 0x80 and few stops, with the tail of `emitConsumeCodePointRun`.
    /// Records the bytes >= 0x80 of every vector it loads, see `non_ascii_slot`.
    llvm::Value * emitConsumeNonAsciiByteRun(llvm::Value * cursor, const CharSet & set, llvm::Value * scan_limit)
    {
        const std::vector<uint8_t> stops = listMembers(set, /* complement */ true);
        auto * set_table = bakeSetTable(set);
        auto * vec_type = llvm::FixedVectorType::get(b.getInt8Ty(), 16);
        auto * i32 = b.getInt32Ty();

        auto * pre = b.GetInsertBlock();
        auto * loop = newBB("nb_loop");
        auto * full = newBB("nb_full");
        auto * full_next = newBB("nb_full_next");
        auto * tail_check = newBB("nb_tail_check");
        auto * tail = newBB("nb_tail");
        auto * stopped = newBB("nb_stopped");
        auto * scalar_step = newBB("nb_scalar");
        auto * scalar_test = newBB("nb_test");
        auto * advance1 = newBB("nb_adv1");
        auto * done = newBB("nb_done");

        b.SetInsertPoint(done);
        auto * run_end = b.CreatePHI(bytePtrTy(), 4);
        b.SetInsertPoint(stopped);
        /// The bytes from `p` that stop the run, one bit per byte.
        auto * stop_mask = b.CreatePHI(i32, 2);

        b.SetInsertPoint(pre);
        b.CreateBr(loop);
        b.SetInsertPoint(loop);
        auto * p = b.CreatePHI(bytePtrTy(), 3);
        p->addIncoming(cursor, pre);
        auto * remaining = ptrDiff(scan_limit, p);
        b.CreateCondBr(b.CreateICmpUGE(remaining, b.getInt64(16)), full, tail_check);

        auto to_mask = [&](llvm::Value * bytes) { return b.CreateZExt(maskBits(bytes), i32); };
        auto stop_bytes = [&](llvm::Value * vec)
        {
            llvm::Value * stop_vec = nullptr;
            for (uint8_t m : stops)
            {
                auto * eq = b.CreateICmpEQ(vec, b.CreateVectorSplat(16, b.getInt8(m)));
                stop_vec = stop_vec ? b.CreateOr(stop_vec, eq) : eq;
            }
            return to_mask(stop_vec);
        };
        auto record_high_bytes = [&](llvm::Value * vec)
        {
            recordNonAscii(to_mask(b.CreateICmpSLT(vec, llvm::Constant::getNullValue(vec_type))));
        };

        b.SetInsertPoint(full);
        auto * full_vec = b.CreateAlignedLoad(vec_type, p, llvm::Align(1));
        record_high_bytes(full_vec);
        auto * full_stop = stop_bytes(full_vec);
        stop_mask->addIncoming(full_stop, b.GetInsertBlock());
        b.CreateCondBr(b.CreateICmpEQ(full_stop, b.getInt32(0)), full_next, stopped);

        b.SetInsertPoint(full_next);
        p->addIncoming(gepByte(p, 16), full_next);
        b.CreateBr(loop);

        /// Fewer than 16 bytes are left: test the 16 that end at `scan_limit`, without the first `shift`.
        b.SetInsertPoint(tail_check);
        auto * has_tail = b.CreateAnd(
            b.CreateICmpNE(remaining, b.getInt64(0)), b.CreateICmpSGE(ptrDiff(scan_limit, begin_arg), b.getInt64(16)));
        b.CreateCondBr(has_tail, tail, scalar_step);

        b.SetInsertPoint(tail);
        auto * shift = b.CreateTrunc(b.CreateSub(b.getInt64(16), remaining), i32);
        auto * tail_vec = b.CreateAlignedLoad(vec_type, gepByte(scan_limit, -16), llvm::Align(1));
        record_high_bytes(tail_vec);
        auto * tail_stop = b.CreateLShr(stop_bytes(tail_vec), shift);
        stop_mask->addIncoming(tail_stop, b.GetInsertBlock());
        run_end->addIncoming(scan_limit, b.GetInsertBlock());
        b.CreateCondBr(b.CreateICmpEQ(tail_stop, b.getInt32(0)), done, stopped);

        b.SetInsertPoint(stopped);
        auto * cttz = llvm::Intrinsic::getOrInsertDeclaration(&module, llvm::Intrinsic::cttz, {i32});
        auto * first = b.CreateCall(cttz, {stop_mask, b.getTrue()});
        run_end->addIncoming(b.CreateInBoundsGEP(b.getInt8Ty(), p, b.CreateZExt(first, b.getInt64Ty())), stopped);
        b.CreateBr(done);

        /// The row has fewer than 16 bytes.
        b.SetInsertPoint(scalar_step);
        run_end->addIncoming(p, scalar_step);
        b.CreateCondBr(b.CreateICmpEQ(p, scan_limit), done, scalar_test);

        b.SetInsertPoint(scalar_test);
        auto * in_set = emitIsInSet(p, set_table);
        recordNonAscii(b.CreateICmpSLT(loadByte(p), b.getInt8(0)));
        run_end->addIncoming(p, b.GetInsertBlock());
        b.CreateCondBr(in_set, advance1, done);

        b.SetInsertPoint(advance1);
        p->addIncoming(gepByte(p, 1), advance1);
        b.CreateBr(loop);

        b.SetInsertPoint(done);
        return run_end;
    }

    /// Code-point run of `set` (see `Op::set`): also stops at a byte >= 0x80 that starts no sequence.
    /// A 16-byte step checks UTF-8 with masks; the scalar test takes the first byte that stops it.
    llvm::Value * emitConsumeCodePointRun(llvm::Value * cursor, const CharSet & set, llvm::Value * scan_limit)
    {
        /// The ASCII bytes that are not in `set`: it has all the others.
        const std::vector<uint8_t> stops = listMembers(set, /* complement */ true);
        const bool use_simd = stops.size() <= SIMD_MEMBERS_MAX;
        auto * set_table = bakeSetTable(set, /* code_points */ true);
        auto * vec_type = llvm::FixedVectorType::get(b.getInt8Ty(), 16);
        auto * i32 = b.getInt32Ty();

        auto * pre = b.GetInsertBlock();
        auto * loop = newBB("cp_loop");
        auto * scalar_step = newBB("cp_scalar");
        auto * scalar_test = newBB("cp_test");
        auto * advance1 = newBB("cp_adv1");
        auto * sequence = newBB("cp_sequence");
        auto * done = newBB("cp_done");

        b.SetInsertPoint(done);
        auto * run_end = b.CreatePHI(bytePtrTy(), 8);
        b.SetInsertPoint(scalar_test);
        auto * q = b.CreatePHI(bytePtrTy(), 2);

        b.SetInsertPoint(pre);
        b.CreateBr(loop);
        b.SetInsertPoint(loop);
        auto * p = b.CreatePHI(bytePtrTy(), 5);
        p->addIncoming(cursor, pre);
        auto * remaining = ptrDiff(scan_limit, p);

        if (use_simd)
        {
            auto * full = newBB("cp_full");
            auto * full_next = newBB("cp_full_next");
            auto * tail_check = newBB("cp_tail_check");
            auto * tail = newBB("cp_tail");
            auto * full_stopped = newBB("cp_full_stopped");
            auto * tail_stopped = newBB("cp_tail_stopped");
            auto * ascii_stop = newBB("cp_ascii_stop");
            auto * non_ascii = newBB("cp_non_ascii");
            auto * first_problem = newBB("cp_first_problem");
            auto * next_block = newBB("cp_next_block");

            auto splat = [&](uint8_t byte) { return b.CreateVectorSplat(16, b.getInt8(byte)); };
            auto to_mask = [&](llvm::Value * bytes) { return b.CreateZExt(maskBits(bytes), i32); };
            /// The ASCII bytes that stop the run: none for `.` with `dot_all`.
            auto stop_bytes = [&](llvm::Value * vec) -> llvm::Value *
            {
                llvm::Value * stop_vec = nullptr;
                for (uint8_t m : stops)
                {
                    auto * eq = b.CreateICmpEQ(vec, splat(m));
                    stop_vec = stop_vec ? b.CreateOr(stop_vec, eq) : eq;
                }
                return stop_vec;
            };
            auto non_ascii_bytes = [&](llvm::Value * vec) { return b.CreateICmpSLT(vec, llvm::Constant::getNullValue(vec_type)); };
            /// The bytes that stop the run or are not ASCII, one bit per byte.
            auto stopped_or_non_ascii = [&](llvm::Value * vec)
            {
                llvm::Value * bytes = non_ascii_bytes(vec);
                if (auto * stop_vec = stop_bytes(vec))
                    bytes = b.CreateOr(stop_vec, bytes);
                return to_mask(bytes);
            };

            b.CreateCondBr(b.CreateICmpUGE(remaining, b.getInt64(16)), full, tail_check);

            /// The 16 bytes from `p`: a run of ASCII bytes of the set costs one branch per step.
            b.SetInsertPoint(full);
            auto * full_vec = b.CreateAlignedLoad(vec_type, p, llvm::Align(1));
            auto * full_mask = stopped_or_non_ascii(full_vec);
            b.CreateCondBr(b.CreateICmpEQ(full_mask, b.getInt32(0)), full_next, full_stopped);

            b.SetInsertPoint(full_next);
            p->addIncoming(gepByte(p, 16), full_next);
            b.CreateBr(loop);

            /// Fewer than 16 bytes are left: test the 16 that end at `scan_limit`, without the first `shift`.
            b.SetInsertPoint(tail_check);
            auto * has_tail = b.CreateAnd(
                b.CreateICmpNE(remaining, b.getInt64(0)), b.CreateICmpSGE(ptrDiff(scan_limit, begin_arg), b.getInt64(16)));
            b.CreateCondBr(has_tail, tail, scalar_step);

            b.SetInsertPoint(tail);
            auto * tail_shift = b.CreateTrunc(b.CreateSub(b.getInt64(16), remaining), i32);
            auto * tail_vec = b.CreateAlignedLoad(vec_type, gepByte(scan_limit, -16), llvm::Align(1));
            auto * tail_mask = b.CreateLShr(stopped_or_non_ascii(tail_vec), tail_shift);
            run_end->addIncoming(scan_limit, tail);
            b.CreateCondBr(b.CreateICmpEQ(tail_mask, b.getInt32(0)), done, tail_stopped);

            /// If the first byte that stops the step is ASCII, the run ends at it.
            b.SetInsertPoint(ascii_stop);
            auto * first = b.CreatePHI(i32, 2);
            run_end->addIncoming(b.CreateInBoundsGEP(b.getInt8Ty(), p, b.CreateZExt(first, b.getInt64Ty())), ascii_stop);
            b.CreateBr(done);

            b.SetInsertPoint(non_ascii);
            auto * vec = b.CreatePHI(vec_type, 2);
            auto * shift = b.CreatePHI(i32, 2);
            auto * high_mask = b.CreatePHI(i32, 2);

            auto * cttz = llvm::Intrinsic::getOrInsertDeclaration(&module, llvm::Intrinsic::cttz, {i32});
            auto classify = [&](llvm::BasicBlock * block, llvm::Value * block_vec, llvm::Value * block_shift, llvm::Value * block_mask)
            {
                b.SetInsertPoint(block);
                auto * block_first = b.CreateCall(cttz, {block_mask, b.getTrue()});
                llvm::Value * block_high = to_mask(non_ascii_bytes(block_vec));
                if (block_shift)
                    block_high = b.CreateLShr(block_high, block_shift);
                first->addIncoming(block_first, block);
                vec->addIncoming(block_vec, block);
                shift->addIncoming(block_shift ? block_shift : b.getInt32(0), block);
                high_mask->addIncoming(block_high, block);
                b.CreateCondBr(b.CreateTrunc(b.CreateLShr(block_high, block_first), b.getInt1Ty()), non_ascii, ascii_stop);
            };
            classify(full_stopped, full_vec, nullptr, full_mask);
            classify(tail_stopped, tail_vec, tail_shift, tail_mask);

            /// Leads of sequences of 2-4 bytes, continuation bytes, and where the leads expect them.
            b.SetInsertPoint(non_ascii);
            auto mask = [&](llvm::Value * bytes) { return b.CreateLShr(to_mask(bytes), shift); };
            auto * stop_vec = stop_bytes(vec);
            llvm::Value * stop_mask = stop_vec ? mask(stop_vec) : b.getInt32(0);
            auto in_range = [&](uint8_t lo, uint8_t hi) { return b.CreateAnd(b.CreateICmpUGE(vec, splat(lo)), b.CreateICmpULE(vec, splat(hi))); };
            auto * leads = mask(in_range(0xC2, 0xF4));
            auto * leads_3_4 = mask(in_range(0xE0, 0xF4));
            auto * leads_4 = mask(in_range(0xF0, 0xF4));
            auto * continuations = mask(in_range(0x80, 0xBF));
            auto * expected = b.CreateOr(b.CreateOr(b.CreateShl(leads, 1), b.CreateShl(leads_3_4, 2)), b.CreateShl(leads_4, 3));
            auto * other_high = b.CreateAnd(high_mask, b.CreateNot(b.CreateOr(leads, continuations)));
            auto * stray = b.CreateAnd(continuations, b.CreateNot(expected));
            auto * has_1 = b.CreateLShr(continuations, 1);
            auto * has_2 = b.CreateAnd(has_1, b.CreateLShr(continuations, 2));
            auto * has_3 = b.CreateAnd(has_2, b.CreateLShr(continuations, 3));
            auto * cut = b.CreateOr(
                b.CreateOr(b.CreateAnd(leads, b.CreateNot(has_1)), b.CreateAnd(leads_3_4, b.CreateNot(has_2))),
                b.CreateAnd(leads_4, b.CreateNot(has_3)));
            auto * problems = b.CreateOr(b.CreateOr(stop_mask, other_high), b.CreateOr(stray, cut));
            b.CreateCondBr(b.CreateICmpEQ(problems, b.getInt32(0)), next_block, first_problem);

            /// The bytes before the first problem are ASCII bytes of the set and whole sequences.
            b.SetInsertPoint(first_problem);
            q->addIncoming(b.CreateInBoundsGEP(b.getInt8Ty(), p, b.CreateZExt(b.CreateCall(cttz, {problems, b.getTrue()}), b.getInt64Ty())), first_problem);
            b.CreateBr(scalar_test);

            b.SetInsertPoint(next_block);
            p->addIncoming(b.CreateGEP(b.getInt8Ty(), p, b.CreateZExt(b.CreateSub(b.getInt32(16), shift), b.getInt64Ty())), next_block);
            b.CreateBr(loop);
        }
        else
        {
            b.CreateBr(scalar_step);
        }

        b.SetInsertPoint(scalar_step);
        run_end->addIncoming(p, scalar_step);
        b.CreateCondBr(b.CreateICmpEQ(p, scan_limit), done, scalar_test);
        q->addIncoming(p, scalar_step);

        /// The length of the sequence that the byte starts, see `bakeSetTable`.
        b.SetInsertPoint(scalar_test);
        auto * table_elem = b.CreateInBoundsGEP(
            set_table->getValueType(), set_table, {b.getInt64(0), b.CreateZExt(loadByte(q), b.getInt64Ty())});
        auto * sequence_length = b.CreateLoad(b.getInt8Ty(), table_elem);
        auto * sequence_length_64 = b.CreateZExt(sequence_length, b.getInt64Ty());
        run_end->addIncoming(q, scalar_test);
        auto * length_switch = b.CreateSwitch(sequence_length, sequence, 2);
        length_switch->addCase(b.getInt8(0), done);
        length_switch->addCase(b.getInt8(1), advance1);

        b.SetInsertPoint(advance1);
        p->addIncoming(gepByte(q, 1), advance1);
        b.CreateBr(loop);

        emitSequence(q, sequence_length_64, scan_limit, sequence, p, done, run_end);

        b.SetInsertPoint(done);
        return run_end;
    }

    /// In `sequence`: to `next` after the `length` bytes from the lead `q` if they are a sequence, else `done`.
    void emitSequence(
        llvm::Value * q, llvm::Value * length, llvm::Value * scan_limit, llvm::BasicBlock * sequence, llvm::PHINode * next,
        llvm::BasicBlock * done, llvm::PHINode * run_end)
    {
        auto * complete = newBB("cp_sequence_ok");

        b.SetInsertPoint(sequence);
        auto * check = newBB("cp_continuation");
        run_end->addIncoming(q, sequence);
        b.CreateCondBr(b.CreateICmpUGE(ptrDiff(scan_limit, q), length), check, done);

        for (int64_t i = 1; i < 4; ++i)
        {
            b.SetInsertPoint(check);
            auto * is_continuation = b.CreateICmpEQ(
                b.CreateAnd(loadByte(gepByte(q, i)), b.getInt8(0xC0)), b.getInt8(0x80));
            run_end->addIncoming(q, check);
            if (i == 3)
            {
                b.CreateCondBr(is_continuation, complete, done);
                break;
            }
            auto * more = newBB("cp_continuation_more");
            b.CreateCondBr(is_continuation, more, done);

            b.SetInsertPoint(more);
            check = newBB("cp_continuation");
            b.CreateCondBr(b.CreateICmpEQ(length, b.getInt64(i + 1)), complete, check);
        }

        b.SetInsertPoint(complete);
        next->addIncoming(b.CreateGEP(b.getInt8Ty(), q, length), complete);
        b.CreateBr(next->getParent());
    }

    /// The end of the run of `set` from `cursor` up to `scan_limit`, reusing what this code location scanned before.
    ///
    /// The unanchored search runs the program from every start position, so a quantifier that it enters inside a
    /// run already scanned from an earlier start would scan it again: `(?:ab)?[0-9]+x` or `\d\d+x` on a long run
    /// of digits would be quadratic. But every code location runs at most once per attempt (no quantifier gives
    /// back, see `MAX_NONDET_QUANTIFIERS`), and the cursor it runs at does not decrease from one attempt to the
    /// next. So the location keeps the range `[run_lo, run_hi)` of bytes of `set` that it scanned last and
    /// whether the run stops at `run_hi`, and scans only bytes past `run_hi`: besides the first byte of an attempt,
    /// it reads each byte at most once.
    /// With `code_points`, a byte of the range that can start a code point does, and its run ends at `run_hi`.
    llvm::Value * emitKnownRunEnd(llvm::Value * cursor, const CharSet & set, llvm::Value * scan_limit, bool bounded, bool code_points)
    {
        /// The run of an empty or a full set (`.` with `dot_all`) is found without a scan: nothing to reuse.
        if (size_t in_count = set.count(); in_count == 0 || (in_count == 256 && !code_points))
            return emitConsumeRun(cursor, set, scan_limit);
        /// See `applyQuantifier`.
        chassert(!bounded || !code_points);

        auto & entry = function->getEntryBlock();
        llvm::IRBuilder<> entry_builder(&entry, entry.begin());
        auto * null_ptr = llvm::ConstantPointerNull::get(bytePtrTy());
        auto * lo_slot = entry_builder.CreateAlloca(bytePtrTy(), nullptr, "run_lo");
        auto * hi_slot = entry_builder.CreateAlloca(bytePtrTy(), nullptr, "run_hi");
        entry_builder.CreateStore(null_ptr, lo_slot);
        entry_builder.CreateStore(null_ptr, hi_slot);
        /// Only a bounded scan can stop at `scan_limit` inside a run.
        llvm::AllocaInst * stops_slot = nullptr;
        if (bounded)
        {
            stops_slot = entry_builder.CreateAlloca(b.getInt1Ty(), nullptr, "run_stops");
            entry_builder.CreateStore(b.getFalse(), stops_slot);
        }

        auto * first_block = b.GetInsertBlock();
        auto * first_test = newBB("run_first");
        auto * check_block = newBB("run_check");
        auto * done = newBB("run_done");
        auto * fresh = newBB("run_scan");
        b.SetInsertPoint(done);
        auto * run_end = b.CreatePHI(bytePtrTy(), 5);
        b.SetInsertPoint(first_block);

        /// An empty run needs no known range, so test the first byte before it: a search for `[-+]?[0-9]+ms` gets
        /// here from every start position, mostly at a byte that is not a digit, and must not pay for the range.
        run_end->addIncoming(cursor, first_block);
        b.CreateCondBr(b.CreateICmpEQ(cursor, scan_limit), done, first_test);

        b.SetInsertPoint(first_test);
        run_end->addIncoming(cursor, first_test);
        auto * first_in_set = emitIsInSet(cursor, bakeSetTable(set, code_points));
        /// The scan below starts after this byte, see `emitConsumeRun`.
        if (non_ascii_slot && !set.isAsciiOnly())
            recordNonAscii(b.CreateICmpSLT(loadByte(cursor), b.getInt8(0)));
        b.CreateCondBr(first_in_set, check_block, done);

        b.SetInsertPoint(check_block);
        auto * known_hi = b.CreateLoad(bytePtrTy(), hi_slot);
        auto * inside = b.CreateAnd(
            b.CreateICmpUGE(cursor, b.CreateLoad(bytePtrTy(), lo_slot)), b.CreateICmpULE(cursor, known_hi));

        auto scan_and_store = [&](llvm::Value * from, bool new_run)
        {
            auto * scanned = emitConsumeRun(from, set, scan_limit, code_points);
            if (new_run)
                b.CreateStore(cursor, lo_slot);
            b.CreateStore(scanned, hi_slot);
            if (bounded)
                b.CreateStore(b.CreateOr(b.CreateICmpNE(scanned, scan_limit), b.CreateICmpEQ(scan_limit, end_arg)), stops_slot);
            run_end->addIncoming(scanned, b.GetInsertBlock());
            b.CreateBr(done);
        };

        if (!bounded)
        {
            /// An unbounded scan always goes to the end of the run.
            run_end->addIncoming(known_hi, check_block);
            b.CreateCondBr(inside, done, fresh);
        }
        else
        {
            /// Inside the known range, the run ends at `run_hi` if it stops there, or at `scan_limit` if all bytes
            /// before it are known. Otherwise, the scan continues from `run_hi`.
            auto * known = newBB("run_known");
            auto * extend = newBB("run_extend");
            b.CreateCondBr(inside, known, fresh);

            b.SetInsertPoint(known);
            auto * limit_known = b.CreateICmpULE(scan_limit, known_hi);
            run_end->addIncoming(b.CreateSelect(limit_known, scan_limit, known_hi), known);
            b.CreateCondBr(b.CreateOr(b.CreateLoad(b.getInt1Ty(), stops_slot), limit_known), done, extend);

            b.SetInsertPoint(extend);
            scan_and_store(known_hi, /* new_run */ false);
        }

        /// The byte at `cursor` is in `set`, see above. With `code_points`, its sequence is not checked yet.
        b.SetInsertPoint(fresh);
        scan_and_store(code_points ? cursor : gepByte(cursor, 1), /* new_run */ true);

        b.SetInsertPoint(done);
        return run_end;
    }

    void emitLiteral(const Op & op, llvm::Value * cursor, const Cont * rest, llvm::BasicBlock * fail)
    {
        size_t len = op.literal.size();
        auto * cursor_after = gepByte(cursor, static_cast<int64_t>(len));
        auto * in_bounds = b.CreateICmpULE(cursor_after, end_arg);
        auto * compare = newBB("lit_compare");
        b.CreateCondBr(in_bounds, compare, fail);

        b.SetInsertPoint(compare);
        llvm::Value * all_equal = b.getTrue();
        for (size_t i = 0; i < len; ++i)
        {
            auto * loaded = loadByte(gepByte(cursor, static_cast<int64_t>(i)));
            all_equal = b.CreateAnd(all_equal, byteEquals(loaded, op.literal[i]));
        }
        auto * matched = newBB("lit_ok");
        b.CreateCondBr(all_equal, matched, fail);

        b.SetInsertPoint(matched);
        matchAt(rest, cursor_after, fail);
    }

    void emitCharQuant(const Op & op, llvm::Value * cursor, const Cont * rest, llvm::BasicBlock * fail)
    {
        /// For a finite `max`, cap the run scan at `cursor + max`. Scanning the whole maximal run first
        /// and only then clamping to `max` is what makes iterative callers (`extractAll`,
        /// `replaceRegexpAll`) with bounded repeats quadratic, as each call rescans the full remainder.
        llvm::Value * scan_limit = end_arg;
        if (op.max != UNBOUNDED)
        {
            auto * max_ptr = gepByte(cursor, static_cast<int64_t>(op.max));
            scan_limit = b.CreateSelect(b.CreateICmpUGT(max_ptr, end_arg), end_arg, max_ptr);
        }

        /// The leading unbounded quantifier needs no known run: a failed attempt resumes past its run. A token matcher
        /// makes one attempt, like an anchored program.
        const bool use_known_run = !program.anchored_start && !program.token_end && &op != leading_quant_op
            && op.max > MAX_REPEATS_WITHOUT_KNOWN_RUN;
        const bool code_points = code_point_mode && !op.set.isAsciiOnly();
        llvm::Value * run_end = use_known_run
            ? emitKnownRunEnd(cursor, op.set, scan_limit, /* bounded */ op.max != UNBOUNDED, code_points)
            : emitConsumeRun(cursor, op.set, scan_limit, code_points);

        /// A leading unbounded quantifier lets a failed unanchored attempt skip its whole consumed run
        /// at once (see `emit`); record where that run ends at this start position.
        if (&op == leading_quant_op)
            leading_run_end = run_end;

        /// `run_end` already honors `scan_limit == cursor + max`, so it is the greedy stop position.
        llvm::Value * hi = run_end;

        if (op.min > 0)
        {
            auto * count = ptrDiff(hi, cursor);
            auto * enough = b.CreateICmpUGE(count, b.getInt64(op.min));
            auto * ok = newBB("cq_min_ok");
            b.CreateCondBr(enough, ok, fail);
            b.SetInsertPoint(ok);
        }

        if (op.min == op.max || op.deterministic)
        {
            /// No backtracking needed: a fixed count, or a quantifier whose stop is unambiguous
            /// (disjoint successor / right-anchored). The rest can only match at the greedy stop `hi`.
            matchAt(rest, hi, fail);
            return;
        }

        /// Greedy give-back: try the rest of the program at `hi`, then at `hi - 1`, ... down to `cursor + min`.
        /// The sets of a token matcher match bytes, so it gives back any of them, see `tryCompileToTokenProgram`.
        chassert(program.token_end || op.set.isAsciiOnly());
        auto * lower = gepByte(cursor, static_cast<int64_t>(op.min));
        auto * pre = b.GetInsertBlock();
        auto * try_bb = newBB("gb_try");
        auto * back_bb = newBB("gb_back");
        auto * dec_bb = newBB("gb_dec");

        b.CreateBr(try_bb);
        b.SetInsertPoint(try_bb);
        auto * pos = b.CreatePHI(bytePtrTy(), 2);
        pos->addIncoming(hi, pre);
        matchAt(rest, pos, back_bb);

        b.SetInsertPoint(back_bb);
        auto * exhausted = b.CreateICmpULE(pos, lower);
        b.CreateCondBr(exhausted, fail, dec_bb);

        b.SetInsertPoint(dec_bb);
        auto * pos_next = gepByte(pos, -1);
        b.CreateBr(try_bb);
        pos->addIncoming(pos_next, dec_bb);
    }

    void emitOptional(const Op & op, llvm::Value * cursor, const Cont * rest, llvm::BasicBlock * fail)
    {
        auto * skip = newBB("opt_skip");
        Cont body_cont{&op.body, 0, rest};
        /// Greedy: prefer matching the body (and the rest); fall back to skipping the body.
        matchAt(&body_cont, cursor, skip);

        b.SetInsertPoint(skip);
        /// The optional group did not participate, so its captures are unset.
        std::vector<int> indices;
        collectCaptureIndices(op.body, indices);
        auto * null_ptr = llvm::ConstantPointerNull::get(bytePtrTy());
        for (int index : indices)
        {
            storeCapture(capture_starts_arg, index, null_ptr);
            storeCapture(capture_ends_arg, index, null_ptr);
        }
        matchAt(rest, cursor, fail);
    }

    void emitSuccess(llvm::Value * cursor, llvm::BasicBlock * fail)
    {
        if (program.token_end)
        {
            emitTokenSuccess(cursor, fail);
            return;
        }

        storeCapture(capture_starts_arg, 0, match_start);
        storeCapture(capture_ends_arg, 0, cursor);
        emitReturn(RegexpJITMatcher::MATCHED);
    }

    llvm::Value * isSeparator(llvm::Value * byte)
    {
        auto * elem = b.CreateInBoundsGEP(
            llvm::ArrayType::get(b.getInt8Ty(), 256), separators_table, {b.getInt64(0), b.CreateZExt(byte, b.getInt64Ty())});
        return b.CreateICmpNE(loadByte(elem), b.getInt8(0));
    }

    /// A match that ends at a token end (it is not empty, its last byte is not a separator, and a separator or the end of
    /// the input follows it) becomes the best one if it is longer. Then the search goes on with the other paths.
    void emitTokenSuccess(llvm::Value * cursor, llvm::BasicBlock * fail)
    {
        auto * check_last = newBB("tok_check_last");
        auto * check_end = newBB("tok_check_end");
        auto * check_next = newBB("tok_check_next");
        auto * accept = newBB("tok_accept");

        b.CreateCondBr(b.CreateICmpUGT(cursor, begin_arg), check_last, fail);

        b.SetInsertPoint(check_last);
        b.CreateCondBr(isSeparator(loadByte(gepByte(cursor, -1))), fail, check_end);

        b.SetInsertPoint(check_end);
        b.CreateCondBr(b.CreateICmpEQ(cursor, end_arg), accept, check_next);

        b.SetInsertPoint(check_next);
        b.CreateCondBr(isSeparator(loadByte(cursor)), accept, fail);

        b.SetInsertPoint(accept);
        auto * best = b.CreateLoad(bytePtrTy(), best_end);
        b.CreateStore(b.CreateSelect(b.CreateICmpUGT(cursor, best), cursor, best), best_end);
        b.CreateBr(fail);
    }

    void matchAt(const Cont * cont, llvm::Value * cursor, llvm::BasicBlock * fail)
    {
        if (!cont)
        {
            emitSuccess(cursor, fail);
            return;
        }
        if (cont->index >= cont->ops->size())
        {
            matchAt(cont->next, cursor, fail);
            return;
        }

        const Op & op = (*cont->ops)[cont->index];
        Cont rest{cont->ops, cont->index + 1, cont->next};

        switch (op.kind)
        {
            case OpKind::CaptureStart:
                storeCapture(capture_starts_arg, op.capture_index, cursor);
                matchAt(&rest, cursor, fail);
                break;
            case OpKind::CaptureEnd:
                storeCapture(capture_ends_arg, op.capture_index, cursor);
                matchAt(&rest, cursor, fail);
                break;
            case OpKind::SuffixAnchor:
            {
                auto * is_end = b.CreateICmpEQ(cursor, end_arg);
                auto * ok = newBB("suffix_ok");
                b.CreateCondBr(is_end, ok, fail);
                b.SetInsertPoint(ok);
                matchAt(&rest, cursor, fail);
                break;
            }
            case OpKind::PrefixAnchor:
            {
                auto * is_begin = b.CreateICmpEQ(cursor, begin_arg);
                auto * ok = newBB("prefix_ok");
                b.CreateCondBr(is_begin, ok, fail);
                b.SetInsertPoint(ok);
                matchAt(&rest, cursor, fail);
                break;
            }
            case OpKind::Literal:
                emitLiteral(op, cursor, &rest, fail);
                break;
            case OpKind::CharQuant:
                emitCharQuant(op, cursor, &rest, fail);
                break;
            case OpKind::Optional:
                emitOptional(op, cursor, &rest, fail);
                break;
        }
    }
};

UInt128 computeKey(const std::string & pattern, bool case_insensitive, bool dot_all, bool bitstream = false)
{
    SipHash hash;
    hash.update(pattern.data(), pattern.size());
    hash.update(case_insensitive);
    hash.update(dot_all);
    /// The two engines share the compiled expression cache.
    if (bitstream)
        hash.update(std::string_view("bitstream"));
    return hash.get128();
}

/// Whether `key` has been seen at least `min_count_to_compile` times, counting this one.
bool isSeenEnough(const UInt128 & key, size_t min_count_to_compile)
{
    std::lock_guard lock(regexp_seen_counter_mutex);
    /// Keep the map bounded: if it is full and this is a new key, drop everything and start over.
    /// Resetting the counts only delays compilation of the patterns in flight, which is harmless.
    if (regexp_seen_counter.size() >= MAX_SEEN_COUNTER_ENTRIES && !regexp_seen_counter.contains(key))
        regexp_seen_counter.clear();
    return regexp_seen_counter[key]++ >= min_count_to_compile;
}

bool isBitstreamRejected(const UInt128 & key)
{
    std::lock_guard lock(regexp_seen_counter_mutex);
    return regexp_bitstream_rejected.contains(key);
}

void rejectBitstream(const UInt128 & key)
{
    std::lock_guard lock(regexp_seen_counter_mutex);
    if (regexp_bitstream_rejected.size() >= MAX_SEEN_COUNTER_ENTRIES)
        regexp_bitstream_rejected.clear();
    regexp_bitstream_rejected.insert(key);
}

std::shared_ptr<CompiledRegexpBitstreamHolder> compileBitstreamMatcher(const BitstreamProgram & program, std::string required_substring)
{
    auto jit = getRegexpJITInstancePtr();
    /// The emitter writes its vectors itself: SLP gains nothing there, but takes most of the compile time of a large pattern.
    auto compiled_module = jit->compileModule(
        [&](llvm::Module & module) { emitRegexpBitstreamFunction(module, program); }, /* slp_vectorization */ false);

    /// Until the holder owns the module, delete it on an exception. `jit` is copied, not moved: the instance can be reset meanwhile.
    try
    {
        auto it = compiled_module.function_name_to_symbol.find("regexp_bitstream");
        if (it == compiled_module.function_name_to_symbol.end())
            throw Exception(ErrorCodes::CANNOT_COMPILE_CODE, "Compiled regexp module has no `regexp_bitstream` symbol");

        auto func = reinterpret_cast<JITRegexpBitstreamFunc>(it->second);
        return std::make_shared<CompiledRegexpBitstreamHolder>(compiled_module, jit, func, program, std::move(required_substring));
    }
    catch (...)
    {
        jit->deleteCompiledModule(compiled_module);
        throw;
    }
}

std::shared_ptr<CompiledRegexpHolder> compileMatcher(const RegexpProgram & program)
{
    auto jit = getRegexpJITInstancePtr();
    auto compiled_module = jit->compileModule([&](llvm::Module & module)
    {
        RegexpEmitter(module, program, /* code_point_mode */ false).emit("regexp_match");
        if (program.matches_code_points)
            RegexpEmitter(module, program, /* code_point_mode */ true).emit("regexp_code_points");
    });

    auto get_symbol = [&](const std::string & name)
    {
        auto it = compiled_module.function_name_to_symbol.find(name);
        if (it == compiled_module.function_name_to_symbol.end())
            throw Exception(ErrorCodes::CANNOT_COMPILE_CODE, "Compiled regexp module has no `{}` symbol", name);
        return it->second;
    };

    /// `compileModule` has already registered the module in the JIT instance; it is released only by
    /// `deleteCompiledModule` (called from `~CompiledRegexpHolder`). Until the holder is constructed and
    /// takes ownership, there is an unmanaged gap: if a symbol is missing or `make_shared` throws (e.g.
    /// `bad_alloc`), the module would stay mapped until a full reset of the regexp JIT instance. Delete it
    /// explicitly on that path. `jit` is copied into the holder, not moved: the instance can be reset meanwhile,
    /// and unwinding destroys the holder's copy, so `jit` must keep the `CHJIT` alive until the module is deleted.
    std::shared_ptr<CompiledRegexpHolder> holder;
    try
    {
        void * symbol = get_symbol("regexp_match");
        void * code_points_symbol = program.matches_code_points ? get_symbol("regexp_code_points") : nullptr;
        holder = std::make_shared<CompiledRegexpHolder>(compiled_module, jit, symbol, code_points_symbol, program);
    }
    catch (...)
    {
        jit->deleteCompiledModule(compiled_module);
        throw;
    }

    return holder;
}

}

RegexpJITMatcher getRegexpJITMatcher(
    const std::string & pattern, bool case_insensitive, bool dot_all, size_t min_count_to_compile)
{
    /// `std::numeric_limits<size_t>::max()` is the disabled sentinel (`compile_regular_expressions = 0`).
    /// Return before doing any work, so a disabled JIT neither parses patterns nor grows the seen-count
    /// map - some callers (`extractAll`, `replaceRegexp*`) invoke this unconditionally.
    if (min_count_to_compile == std::numeric_limits<size_t>::max())
        return {};
    if (pattern.size() > OptimizedRegularExpression::max_pattern_size)
        return {};

    /// Without a compiled-expression cache nothing outlives the call that compiled the matcher, so a hot
    /// pattern pays a full LLVM compile on every call, serialised on one process-wide lock. Stay on RE2.
    auto * compiled_expression_cache = CompiledExpressionCacheFactory::instance().tryGetCache();
    if (!compiled_expression_cache)
        return {};

    ParseFlags flags;
    flags.case_insensitive = case_insensitive;
    flags.dot_all = dot_all;

    auto program = tryCompileToProgram(pattern, flags);
    if (!program)
        return {};

    const UInt128 key = computeKey(pattern, case_insensitive, dot_all);

    if (!isSeenEnough(key, min_count_to_compile))
        return {};

    /// Set inside the loader, so it stays false on a cache hit, where nothing is compiled.
    bool compiled_here = false;
    std::shared_ptr<CompiledRegexpHolder> holder;
    try
    {
        auto [entry, _] = compiled_expression_cache->getOrSet(key, [&]() -> std::shared_ptr<CompiledExpressionCacheEntry>
        {
            auto compiled = compileMatcher(*program);
            compiled_here = true;
            return compiled;
        });
        holder = std::static_pointer_cast<CompiledRegexpHolder>(entry);
    }
    catch (...)
    {
        /// A failure to compile is not a correctness problem - the caller falls back to RE2.
        tryLogCurrentException(getLogger("CompileRegexp"), "Failed to JIT-compile a regular expression, falling back to RE2");
        return {};
    }

    /// Must stay below the catch above: every throw it swallows leaves the caller on the interpreted loop.
    if (compiled_here)
        ProfileEvents::increment(ProfileEvents::CompileRegexpFunction);

    RegexpJITMatcher result;
    result.func = holder->func;
    result.code_points_func = holder->code_points_func;
    result.num_captures = holder->num_captures;
    result.keep_alive = std::move(holder);
    return result;
}

/// A tokenizer needs its matchers in a process without a compiled-expression cache too (tools, unit tests), where they
/// are kept in a cache of their own, so that every tokenizer does not compile them again.
static CompiledExpressionCache & getTokenMatcherCache()
{
    if (auto * cache = CompiledExpressionCacheFactory::instance().tryGetCache())
        return *cache;

    constexpr size_t max_size_in_bytes = 64 << 20;
    constexpr size_t max_count = 1000;
    [[clang::no_destroy]] static CompiledExpressionCache process_cache(
        CurrentMetrics::CompiledExpressionCacheBytes, CurrentMetrics::CompiledExpressionCacheCount, max_size_in_bytes, max_count);
    return process_cache;
}

RegexpJITTokenMatcher getRegexpJITTokenMatcher(const std::string & pattern, bool case_insensitive, bool latin1, const CharSet & separators)
{
    ParseFlags flags;
    flags.case_insensitive = case_insensitive;
    flags.latin1 = latin1;

    auto program = tryCompileToTokenProgram(pattern, flags, separators);
    if (!program)
        return {};

    SipHash hash;
    hash.update(std::string_view("token"));
    hash.update(pattern.data(), pattern.size());
    hash.update(case_insensitive);
    hash.update(latin1);
    for (UInt64 word : separators.bitmap)
        hash.update(word);
    const UInt128 key = hash.get128();

    bool compiled_here = false;
    auto [entry, _] = getTokenMatcherCache().getOrSet(key, [&]() -> std::shared_ptr<CompiledExpressionCacheEntry>
    {
        auto compiled = compileMatcher(*program);
        compiled_here = true;
        return compiled;
    });

    if (compiled_here)
        ProfileEvents::increment(ProfileEvents::CompileRegexpFunction);

    auto holder = std::static_pointer_cast<CompiledRegexpHolder>(entry);
    RegexpJITTokenMatcher result;
    result.func = holder->token_func;
    result.keep_alive = std::move(holder);
    return result;
}

RegexpBitstreamMatcher getRegexpBitstreamMatcher(
    const std::string & pattern, bool case_insensitive, bool dot_all, size_t min_count_to_compile)
{
    /// See `getRegexpJITMatcher`.
    if (min_count_to_compile == std::numeric_limits<size_t>::max())
        return {};
    if (pattern.size() > OptimizedRegularExpression::max_pattern_size)
        return {};
    auto * compiled_expression_cache = CompiledExpressionCacheFactory::instance().tryGetCache();
    if (!compiled_expression_cache)
        return {};

    const UInt128 key = computeKey(pattern, case_insensitive, dot_all, /* bitstream */ true);
    auto make_result = [](std::shared_ptr<CompiledRegexpBitstreamHolder> holder)
    {
        RegexpBitstreamMatcher result;
        result.func = holder->func;
        result.initial_carries = &holder->initial_carries;
        result.matches_empty = holder->matches_empty;
        result.anchored_start = holder->anchored_start;
        result.block_ops = holder->block_ops;
        result.required_substring = holder->required_substring;
        result.keep_alive = std::move(holder);
        return result;
    };

    /// The matcher is called for every block, so a compiled or rejected pattern is not parsed again.
    if (auto entry = compiled_expression_cache->get(key))
        return make_result(std::static_pointer_cast<CompiledRegexpBitstreamHolder>(entry));
    if (isBitstreamRejected(key))
        return {};

    /// `match` finds the required substring of a case-insensitive pattern folding fewer code points than RE2 and bit streams, e.g. `k` to U+212A.
    if (case_insensitive)
    {
        const std::string required_substring = OptimizedRegularExpression::analyze(pattern).required_substring;
        if (std::ranges::any_of(required_substring, [](char c) { return !isASCII(c) || c == 'k' || c == 'K' || c == 's' || c == 'S'; }))
            return {};
    }

    auto program = tryCompileToBitstreamProgram(pattern, case_insensitive, dot_all);
    if (!program || blockOps(*program) > MAX_BITSTREAM_BLOCK_OPS)
    {
        rejectBitstream(key);
        return {};
    }
    if (!isSeenEnough(key, min_count_to_compile))
        return {};

    bool compiled_here = false;
    auto [entry, _] = compiled_expression_cache->getOrSet(key, [&]() -> std::shared_ptr<CompiledExpressionCacheEntry>
    {
        /// Only for the choice of the engine (see `MatchImpl`), so a case-insensitive pattern has none.
        std::string required_substring;
        if (!case_insensitive)
            required_substring = OptimizedRegularExpression::analyze(pattern).required_substring;
        auto compiled = compileBitstreamMatcher(*program, std::move(required_substring));
        compiled_here = true;
        return compiled;
    });

    if (compiled_here)
        ProfileEvents::increment(ProfileEvents::CompileRegexpFunction);
    return make_result(std::static_pointer_cast<CompiledRegexpBitstreamHolder>(entry));
}

namespace
{

void runRegexpBitstream(const RegexpBitstreamMatcher & matcher, const UInt8 * chars, size_t chars_size, const UInt64 * last_bytes, UInt64 * matches)
{
    PODArray<UInt64> carries;
    carries.resize(matcher.initial_carries->size());
    for (size_t i = 0; i < carries.size(); ++i)
        carries[i] = (*matcher.initial_carries)[i];

    /// The matcher reads whole blocks and 63 bytes before each: the first and last are copied with those.
    const auto * data = reinterpret_cast<const uint8_t *>(chars);
    const size_t full_blocks = chars_size / 64;
    alignas(64) uint8_t buffer[128] = {};
    if (full_blocks)
    {
        memcpy(buffer + 64, data, 64);
        callJITFunction(matcher.func, buffer + 64, 1, last_bytes, matches, carries.data());
        if (full_blocks > 1)
            callJITFunction(matcher.func, data + 64, full_blocks - 1, last_bytes + 1, matches + 1, carries.data());
    }
    if (const size_t tail = chars_size % 64)
    {
        memset(buffer, 0, sizeof(buffer));
        if (full_blocks)
            memcpy(buffer, data + (full_blocks - 1) * 64, 64);
        memcpy(buffer + 64, data + full_blocks * 64, tail);
        callJITFunction(matcher.func, buffer + 64, 1, last_bytes + full_blocks, matches + full_blocks, carries.data());
    }
}

template <typename OnMatch>
void forEachFirstMatch(const UInt64 * matches, const UInt64 * offsets, size_t chars_size, OnMatch && on_match)
{
    const size_t num_words = (chars_size + 63) / 64;
    size_t row = 0;
    size_t pos = 0;
    while (pos < chars_size)
    {
        size_t word = pos / 64;
        uint64_t bits = matches[word] & (~0ULL << (pos % 64));
        while (!bits)
        {
            ++word;
            if (word == num_words)
                return;
            bits = matches[word];
        }
        pos = word * 64 + static_cast<size_t>(std::countr_zero(bits));
        if (pos >= chars_size)
            return;
        while (offsets[row] <= pos)
            ++row;
        on_match(row, pos);
        pos = offsets[row];
        ++row;
    }
}

}

void matchRegexpBitstream(
    const RegexpBitstreamMatcher & matcher, const UInt8 * chars, const UInt64 * offsets, size_t num_rows, UInt8 * res, bool negate)
{
    ProfileEvents::increment(ProfileEvents::RegexpBitstreamRows, num_rows);
    if (num_rows == 0)
        return;

    const size_t chars_size = offsets[num_rows - 1];
    const size_t num_words = (chars_size + 63) / 64;
    const UInt8 no_match = negate;
    const UInt8 empty_result = negate != matcher.matches_empty;

    PODArray<UInt64> last_bytes;
    last_bytes.resize_fill(num_words, 0);
    uint64_t prev_offset = 0;
    for (size_t i = 0; i < num_rows; ++i)
    {
        const uint64_t offset = offsets[i];
        if (offset == prev_offset)
        {
            res[i] = empty_result;
        }
        else
        {
            last_bytes[(offset - 1) / 64] |= 1ULL << ((offset - 1) % 64);
            res[i] = no_match;
        }
        prev_offset = offset;
    }
    if (chars_size == 0)
        return;

    PODArray<UInt64> matches;
    matches.resize(num_words);
    runRegexpBitstream(matcher, chars, chars_size, last_bytes.data(), matches.data());
    forEachFirstMatch(matches.data(), offsets, chars_size, [&](size_t row, size_t) { res[row] = !negate; });
}

void findFirstRegexpBitstreamMatchEnds(
    const RegexpBitstreamMatcher & matcher, const UInt8 * chars, const UInt64 * offsets, size_t num_rows, UInt64 * ends)
{
    if (num_rows == 0)
        return;

    const size_t chars_size = offsets[num_rows - 1];
    const size_t num_words = (chars_size + 63) / 64;
    PODArray<UInt64> last_bytes;
    last_bytes.resize_fill(num_words, 0);
    uint64_t prev_offset = 0;
    for (size_t i = 0; i < num_rows; ++i)
    {
        const uint64_t offset = offsets[i];
        if (offset != prev_offset)
            last_bytes[(offset - 1) / 64] |= 1ULL << ((offset - 1) % 64);
        ends[i] = 0;
        prev_offset = offset;
    }
    if (chars_size == 0)
        return;

    PODArray<UInt64> matches;
    matches.resize(num_words);
    runRegexpBitstream(matcher, chars, chars_size, last_bytes.data(), matches.data());
    forEachFirstMatch(matches.data(), offsets, chars_size, [&](size_t row, size_t pos) { ends[row] = pos + 1 - (row ? offsets[row - 1] : 0); });
}

}

#else

namespace DB
{

RegexpJITMatcher getRegexpJITMatcher(const std::string &, bool, bool, size_t)
{
    return {};
}

RegexpJITTokenMatcher getRegexpJITTokenMatcher(const std::string &, bool, bool, const RegexpJIT::CharSet &)
{
    return {};
}

RegexpBitstreamMatcher getRegexpBitstreamMatcher(const std::string &, bool, bool, size_t)
{
    return {};
}

void matchRegexpBitstream(const RegexpBitstreamMatcher &, const UInt8 *, const UInt64 *, size_t, UInt8 *, bool)
{
}

void findFirstRegexpBitstreamMatchEnds(const RegexpBitstreamMatcher &, const UInt8 *, const UInt64 *, size_t, UInt64 *)
{
}

void resetRegexpJITInstance()
{
}

}

#endif
