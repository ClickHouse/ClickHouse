/// The clang-tidy checks for code that hides the main path under nesting, in the module of `AstFieldChecks.cpp`:
///
///   clickhouse-early-exit-else      if (c) { work } else { leave }        -> if (!c) { leave } work
///   clickhouse-early-exit-tail      { ...; if (c) { work } }              -> if (!c) return/continue; work
///   clickhouse-early-exit-trailing  { ...; if (c) { work } return x; }    -> if (!c) return x; work; return x;
///   clickhouse-nesting-depth        every control statement nested deeper than the threshold
///
/// They are locators: a finding names a place where the shape is present and the rewrite is mechanical,
/// not a verdict that the code is bad.
///
/// What the early-exit checks decide before they advise to invert the condition in place:
///   - `else`: when code follows the `if`, the condition declares nothing and the block declares nothing
///     that has a destructor, so no scope grows over that code and no destructor call moves past it;
///   - `else`, `trailing`: no `case` or label comes later in the same block when the block or the condition
///     declares a variable, so no jump would skip an initialization;
///   - no preprocessor directive stands between `if` and its block or between the block and `else`;
///   - `tail`, `trailing`: no `#if` opens between the block and what the check takes for the code after it,
///     so no other configuration has code there that the early exit would skip.
/// Each warning has a note that says how many lines the finding spans. A runner needs it to tell whether a change
/// touches the finding. For the early-exit checks they are the lines from the line of the `if` to the last line
/// of its shape: the end of the `else`, the closing brace of the body, the exit that follows. A statement that is
/// nested too deep spans its own line, whatever it holds: a change that adds one under statements it does not touch
/// has the finding on a line it changes.
/// An `if` whose block or shape ends in another file (an `#include` inside it) is not reported: lines across two
/// files count nothing. Neither is an `if` whose parts a macro call writes in another order than they are read
/// (`#define SWAP(a, b) b a`): lines counted backwards say nothing.
/// What they do not decide:
///   - `trailing`: the objects of the block and of the condition die after the exit is evaluated, not before it;
///   - a name declared in the block may clash with a name used after the `if`; the compiler reports that.

#include <clang-tidy/ClangTidyCheck.h>
#include <clang-tidy/ClangTidyModule.h>
#include <clang/AST/ASTContext.h>
#include <clang/AST/ExprCXX.h>
#include <clang/AST/ParentMapContext.h>
#include <clang/AST/StmtCXX.h>
#include <clang/ASTMatchers/ASTMatchFinder.h>
#include <clang/Lex/Lexer.h>
#include <llvm/ADT/STLExtras.h>

#include <algorithm>
#include <tuple>

/// The release of LLVM that loads the module is checked once for all its checks, in `AstFieldChecks.cpp`.

namespace
{

using namespace clang;
using namespace clang::ast_matchers;
using namespace clang::tidy;

/// Where the token is written by hand: its own place, or its place in the argument of a macro call.
/// Invalid for a token that comes from the body of a macro, which cannot be edited where it is used.
SourceLocation writtenAt(SourceLocation location, const SourceManager & sources)
{
    location = sources.getTopMacroCallerLoc(location);
    return location.isMacroID() ? SourceLocation() : location;
}

/// A preprocessor directive between two places of one file: what is written there depends on the configuration.
/// `name` narrows it to the directives that start with it: "if" is `#if`, `#ifdef` and `#ifndef`.
bool directiveBetween(SourceLocation begin, SourceLocation end, const ASTContext & context, StringRef name = "")
{
    StringRef text = Lexer::getSourceText(CharSourceRange::getCharRange(begin, end), context.getSourceManager(), context.getLangOpts());
    while (!text.empty())
    {
        StringRef line;
        std::tie(line, text) = text.split('\n');
        line = line.ltrim();
        if (line.consume_front("#") && line.ltrim().starts_with(name))
            return true;
    }
    return false;
}

/// The statement without the attributes written before it: `[[likely]] { ... }`.
const Stmt * withoutAttributes(const Stmt * stmt)
{
    const auto * attributed = dyn_cast<AttributedStmt>(stmt);
    return attributed ? attributed->getSubStmt() : stmt;
}

bool breaksOutOfSwitch(const Stmt * stmt)
{
    if (!stmt || isa<Expr, SwitchStmt, ForStmt, WhileStmt, DoStmt, CXXForRangeStmt>(stmt))
        return false;
    return isa<BreakStmt>(stmt) || llvm::any_of(stmt->children(), breaksOutOfSwitch);
}

/// Control never reaches what follows the statement. Syntactic: a loop is assumed to complete.
bool neverCompletes(const Stmt * stmt)
{
    if (!stmt)
        return false;
    if (const auto * expr = dyn_cast<Expr>(stmt))
        stmt = expr->IgnoreImplicit();

    if (isa<ReturnStmt, CoreturnStmt, ContinueStmt, BreakStmt, GotoStmt, CXXThrowExpr>(stmt))
        return true;
    if (const auto * call = dyn_cast<CallExpr>(stmt))
        return call->getDirectCallee() && call->getDirectCallee()->isNoReturn();
    if (const auto * attributed = dyn_cast<AttributedStmt>(stmt))
        return neverCompletes(attributed->getSubStmt());
    if (const auto * label = dyn_cast<LabelStmt>(stmt))
        return neverCompletes(label->getSubStmt());
    if (const auto * label = dyn_cast<SwitchCase>(stmt))
        return neverCompletes(label->getSubStmt());
    /// The end of a block is reached only through its last statement, whatever jumps to the labels inside.
    if (const auto * block = dyn_cast<CompoundStmt>(stmt))
        return !block->body_empty() && neverCompletes(block->body_back());
    if (const auto * branch = dyn_cast<IfStmt>(stmt))
        return neverCompletes(branch->getThen()) && neverCompletes(branch->getElse());
    if (const auto * attempt = dyn_cast<CXXTryStmt>(stmt))
    {
        for (unsigned i = 0; i < attempt->getNumHandlers(); ++i)
            if (!neverCompletes(attempt->getHandler(i)->getHandlerBlock()))
                return false;
        return neverCompletes(attempt->getTryBlock());
    }
    /// Some label always matches, nothing breaks out, and the body never completes.
    if (const auto * switch_stmt = dyn_cast<SwitchStmt>(stmt))
    {
        bool has_default = false;
        for (const SwitchCase * label = switch_stmt->getSwitchCaseList(); label; label = label->getNextSwitchCase())
            has_default |= isa<DefaultStmt>(label);
        return (has_default || switch_stmt->isAllEnumCasesCovered())
            && !breaksOutOfSwitch(switch_stmt->getBody())
            && neverCompletes(switch_stmt->getBody());
    }
    return false;
}

/// `if (c) return;` without `else`: the block is nothing but an exit.
bool isGuard(const IfStmt & branch)
{
    if (branch.getElse())
        return false;
    const Stmt * exit = withoutAttributes(branch.getThen());
    if (const auto * block = dyn_cast<CompoundStmt>(exit))
        exit = block->size() == 1 ? block->body_front() : nullptr;
    return exit && !isa<IfStmt, SwitchStmt, CXXTryStmt>(exit) && neverCompletes(exit);
}

/// The block ends with `throw` or with a call of a function that does not return: it is an error path.
bool endsWithFailure(const CompoundStmt & block)
{
    if (block.body_empty())
        return false;
    const Stmt * last = block.body_back();
    if (const auto * expr = dyn_cast<Expr>(last))
        last = expr->IgnoreImplicit();
    return isa<CXXThrowExpr, CallExpr>(last) && neverCompletes(last);
}

/// A temporary inside `init` that `variable` keeps alive to the end of its scope and that has a destructor.
bool extendsObject(const Stmt & init, const VarDecl & variable)
{
    if (const auto * temporary = dyn_cast<MaterializeTemporaryExpr>(&init);
        temporary && temporary->getExtendingDecl() == &variable && temporary->getType().isDestructedType() != QualType::DK_none)
        return true;
    return llvm::any_of(init.children(), [&](const Stmt * child) { return child && extendsObject(*child, variable); });
}

/// A destructor runs at the end of the variable's scope, so moving the declaration to a wider scope would move that call.
bool keepsObjectAlive(const VarDecl & variable)
{
    const QualType type = variable.getType();
    if (type->isDependentType())
        return true;
    if (!type->isReferenceType() && type.isDestructedType() != QualType::DK_none)
        return true;

    const Expr * init = variable.getInit();
    if (!init)
        return false;
    /// In a template the temporary a reference binds to may not be there yet.
    return (type->isReferenceType() && init->isInstantiationDependent()) || extendsObject(*init, variable);
}

/// A variable declared directly in the block for which `matches` holds.
bool declares(const CompoundStmt & block, llvm::function_ref<bool(const VarDecl &)> matches)
{
    for (const Stmt * child : block.body())
        if (const auto * declaration = dyn_cast<DeclStmt>(child))
            for (const Decl * declared : declaration->decls())
                if (const auto * variable = dyn_cast<VarDecl>(declared); variable && matches(*variable))
                    return true;
    return false;
}

/// The block a statement sits in, and the statement as that block lists it: under the `case` and the labels written before it.
struct Place
{
    const CompoundStmt * block = nullptr;
    const Stmt * item = nullptr;

    /// The statement after this one; null when this one ends the block.
    const Stmt * next() const
    {
        const auto * following = std::next(llvm::find(block->body(), item));
        return following == block->body_end() ? nullptr : *following;
    }

    /// A `case` or a label later in the block: a jump to it would skip whatever gets declared before it.
    bool labelFollows() const
    {
        return std::any_of(std::next(llvm::find(block->body(), item)), block->body_end(), [](const Stmt * later) { return isa<SwitchCase, LabelStmt>(later); });
    }
};

Place placeOf(const Stmt & stmt, ASTContext & context)
{
    const Stmt * item = &stmt;
    while (true)
    {
        const auto parents = context.getParents(*item);
        const Stmt * parent = parents.size() == 1 ? parents[0].get<Stmt>() : nullptr;
        if (const auto * block = dyn_cast_if_present<CompoundStmt>(parent))
            return {block, item};
        if (!parent || !isa<SwitchCase, LabelStmt>(parent))
            return {};
        item = parent;
    }
}

enum class BodyKind
{
    Other,
    Function,
    Loop,
};

/// Falling off the end of the block means `return` in a function that returns nothing
/// and `continue` in a loop.
BodyKind bodyKind(const CompoundStmt & block, ASTContext & context)
{
    for (const DynTypedNode & parent : context.getParents(block))
    {
        const FunctionDecl * function = parent.get<FunctionDecl>();
        if (const auto * lambda = parent.get<LambdaExpr>())
            function = lambda->getCallOperator();
        if (function)
        {
            /// `auto` that is not deduced belongs to a template. A body that can end without `return`
            /// is correct only when it deduces to `void`.
            const QualType result = function->getReturnType();
            const DeducedType * placeholder = result->getContainedDeducedType();
            if (result->isVoidType() || (placeholder && placeholder->getDeducedType().isNull()))
                return BodyKind::Function;
        }
        if (const auto * loop = parent.get<Stmt>(); loop && isa<ForStmt, WhileStmt, DoStmt, CXXForRangeStmt>(loop))
            return BodyKind::Loop;
    }
    return BodyKind::Other;
}

/// An exit that costs nothing to repeat before the block: `break`, `continue`, `return` without a value
/// or with `{}`, `true`, `false`, `nullptr` or an integer in decimal digits.
bool isPlainExit(const Stmt & stmt, const ASTContext & context)
{
    if (isa<ContinueStmt, BreakStmt>(&stmt))
        return true;
    const auto * exit = dyn_cast<ReturnStmt>(&stmt);
    if (!exit)
        return false;
    const Expr * value = exit->getRetValue();
    if (!value)
        return true;

    const StringRef text = Lexer::getSourceText(
        CharSourceRange::getTokenRange(value->getSourceRange()), context.getSourceManager(), context.getLangOpts());
    if (text == "{}" || text == "true" || text == "false" || text == "nullptr")
        return true;
    StringRef digits = text;
    digits.consume_front("-");
    return !digits.empty() && llvm::all_of(digits, [](char c) { return c >= '0' && c <= '9'; });
}

class EarlyExitCheck : public ClangTidyCheck
{
public:
    EarlyExitCheck(StringRef name, ClangTidyContext * context)
        : ClangTidyCheck(name, context)
        , line_threshold(Options.get("LineThreshold", 10U))
    {
    }

    void storeOptions(ClangTidyOptions::OptionMap & options) override { Options.store(options, "LineThreshold", line_threshold); }

    /// A statement is judged as written: an instantiation of a template can differ from it in what its block
    /// declares and in which branches exist.
    std::optional<TraversalKind> getCheckTraversalKind() const override { return TK_IgnoreUnlessSpelledInSource; }

protected:
    struct Candidate
    {
        const CompoundStmt & block;
        SourceLocation block_begin;
        SourceLocation block_end;
        SourceLocation location;
        unsigned lines;
    };

    /// `if` with a braced block of at least `LineThreshold` lines, braces included, written in place.
    /// A block that is nothing but an exit is an early exit already, however many lines it takes.
    /// A block that ends by failing is the error path: inverted, it would become the code that falls through.
    std::optional<Candidate> candidate(const IfStmt & branch, const ASTContext & context) const
    {
        const auto * block = dyn_cast<CompoundStmt>(withoutAttributes(branch.getThen()));
        if (!block || isGuard(branch) || endsWithFailure(*block))
            return std::nullopt;

        const SourceManager & sources = context.getSourceManager();
        const SourceLocation location = writtenAt(branch.getIfLoc(), sources);
        const SourceLocation block_begin = writtenAt(block->getLBracLoc(), sources);
        const SourceLocation block_end = writtenAt(block->getRBracLoc(), sources);
        /// All three in one file: a token from the body of a macro is in none, and the lines of a block
        /// that an `#include` opens or closes cannot be counted.
        if (sources.getFileID(block_begin) != sources.getFileID(location) || sources.getFileID(block_end) != sources.getFileID(location))
            return std::nullopt;

        const unsigned lines = sources.getSpellingLineNumber(block_end) - sources.getSpellingLineNumber(block_begin) + 1;
        if (lines < line_threshold || directiveBetween(location, block_begin, context))
            return std::nullopt;
        return Candidate{*block, block_begin, block_end, location, lines};
    }

    /// Un-nesting the block or hoisting the declaration of the condition puts a declaration
    /// where a jump to a later `case` or label would skip it.
    static bool jumpWouldSkipDeclaration(const IfStmt & branch, const CompoundStmt & block, const Place & place)
    {
        return place.labelFollows()
            && (branch.hasVarStorage() || branch.hasInitStorage() || declares(block, [](const VarDecl &) { return true; }));
    }

    /// `if` decided at run time.
    static auto plainIf() { return ifStmt(unless(isConstexpr()), unless(isConsteval())); }

    /// How many lines the finding takes in its file, from the line of the `if` to the line of `end`, the last token
    /// of its shape. Nothing when the shape ends in another file, or when the `if` comes from the body of a macro
    /// and so is in no file.
    /// A token inside the argument of a macro call is where the argument is written; a token that the body of a macro
    /// produces is where that macro call ends.
    static std::optional<unsigned> spanOf(const Candidate & found, SourceLocation end, const SourceManager & sources)
    {
        while (end.isMacroID())
            end = sources.isMacroArgExpansion(end) ? sources.getImmediateSpellingLoc(end) : sources.getImmediateExpansionRange(end).getEnd();
        if (sources.getFileID(end) != sources.getFileID(found.location))
            return std::nullopt;
        /// All in one file now. The parts are written in the order they are read: the `if`, its block, the end
        /// of the shape. A macro call can write them in another one, and the lines of the block or of the finding
        /// are then counted backwards.
        const SourceLocation parts[] = {found.location, found.block_begin, found.block_end, end};
        const auto written_before = [&](SourceLocation left, SourceLocation right) { return sources.isBeforeInTranslationUnit(left, right); };
        if (!llvm::is_sorted(parts, written_before))
            return std::nullopt;
        return sources.getSpellingLineNumber(end) - sources.getSpellingLineNumber(found.location) + 1;
    }

    /// At the place of the warning, so that it is shown and suppressed together with it.
    void noteSpan(const Candidate & found, unsigned span) { diag(found.location, "this finding spans %0 lines", DiagnosticIDs::Note) << span; }

private:
    const unsigned line_threshold;
};

class EarlyExitElseCheck : public EarlyExitCheck
{
public:
    using EarlyExitCheck::EarlyExitCheck;

    void registerMatchers(MatchFinder * finder) override
    {
        /// An `else if` chain is a dispatch, not a guard: neither its links nor its head are reported.
        finder->addMatcher(
            ifStmt(plainIf(), hasElse(stmt(unless(ifStmt()))), unless(hasParent(ifStmt()))).bind("if"), this);
    }

    void check(const MatchFinder::MatchResult & result) override
    {
        const auto & branch = *result.Nodes.getNodeAs<IfStmt>("if");
        const auto found = candidate(branch, *result.Context);
        if (!found || !neverCompletes(branch.getElse()) || neverCompletes(&found->block))
            return;

        if (directiveBetween(found->block_end, writtenAt(branch.getElseLoc(), *result.SourceManager), *result.Context))
            return;

        /// When code follows the `if`, hoisting the condition's declaration would widen its scope over that code,
        /// and un-nesting the block would keep its objects alive over it.
        const Place place = placeOf(branch, *result.Context);
        const bool code_follows = !place.block || place.next();
        if (code_follows && (branch.hasVarStorage() || branch.hasInitStorage() || declares(found->block, keepsObjectAlive)))
            return;
        if (place.block && jumpWouldSkipDeclaration(branch, found->block, place))
            return;
        const auto span = spanOf(*found, branch.getEndLoc(), *result.SourceManager);
        if (!span)
            return;

        diag(found->location,
            "the 'else' of this 'if' always leaves, and the %0 lines that continue sit one level deeper; "
            "invert the condition and leave first")
            << found->lines;
        noteSpan(*found, *span);
    }
};

class EarlyExitTailCheck : public EarlyExitCheck
{
public:
    using EarlyExitCheck::EarlyExitCheck;

    void registerMatchers(MatchFinder * finder) override
    {
        finder->addMatcher(ifStmt(plainIf(), unless(hasElse(stmt()))).bind("if"), this);
    }

    void check(const MatchFinder::MatchResult & result) override
    {
        const auto & branch = *result.Nodes.getNodeAs<IfStmt>("if");
        const auto found = candidate(branch, *result.Context);
        if (!found)
            return;

        const Place place = placeOf(branch, *result.Context);
        if (!place.block || place.next())
            return;
        const BodyKind kind = bodyKind(*place.block, *result.Context);
        if (kind == BodyKind::Other)
            return;
        /// A condition that opens after the block holds code that follows it in another configuration.
        if (directiveBetween(found->block_end, writtenAt(place.block->getRBracLoc(), *result.SourceManager), *result.Context, "if"))
            return;
        const auto span = spanOf(*found, place.block->getRBracLoc(), *result.SourceManager);
        if (!span)
            return;

        diag(found->location,
            "this 'if' ends the body of a %select{function|loop}0 and holds %1 lines; "
            "invert the condition and '%select{return|continue}0' first")
            << (kind == BodyKind::Loop) << found->lines;
        noteSpan(*found, *span);
    }
};

class EarlyExitTrailingCheck : public EarlyExitCheck
{
public:
    using EarlyExitCheck::EarlyExitCheck;

    void registerMatchers(MatchFinder * finder) override
    {
        finder->addMatcher(ifStmt(plainIf(), unless(hasElse(stmt()))).bind("if"), this);
    }

    void check(const MatchFinder::MatchResult & result) override
    {
        const auto & branch = *result.Nodes.getNodeAs<IfStmt>("if");
        const auto found = candidate(branch, *result.Context);
        if (!found)
            return;

        const Place place = placeOf(branch, *result.Context);
        if (!place.block)
            return;
        const Stmt * next = place.next();
        if (!next || !isPlainExit(*next, *result.Context) || jumpWouldSkipDeclaration(branch, found->block, place))
            return;
        /// A condition that opens between the block and the exit holds code of another configuration.
        if (directiveBetween(found->block_end, writtenAt(next->getBeginLoc(), *result.SourceManager), *result.Context, "if"))
            return;
        const auto span = spanOf(*found, next->getEndLoc(), *result.SourceManager);
        if (!span)
            return;

        diag(found->location,
            "only a plain exit follows this 'if', which holds %0 lines; invert the condition and leave first")
            << found->lines;
        noteSpan(*found, *span);
    }
};

/// `if`, a loop, `switch` or `try` written in place or in the argument of a macro call (the list of Sonar cpp:S134).
/// Not a level: a statement that comes from the body of a macro; an `else if`, which continues the chain
/// of its `if`; a guard, which is the early exit the other checks ask for; a function-try-block, which is
/// the body of its function.
bool opensLevel(const Stmt & stmt, ASTContext & context)
{
    if (!isa<IfStmt, ForStmt, CXXForRangeStmt, WhileStmt, DoStmt, SwitchStmt, CXXTryStmt>(&stmt)
        || writtenAt(stmt.getBeginLoc(), context.getSourceManager()).isInvalid())
        return false;
    if (const auto * branch = dyn_cast<IfStmt>(&stmt); branch && isGuard(*branch))
        return false;
    const auto parents = context.getParents(stmt);
    if (isa<CXXTryStmt>(&stmt) && parents.size() == 1 && parents[0].get<FunctionDecl>())
        return false;
    const auto * chain = parents.size() == 1 ? parents[0].get<IfStmt>() : nullptr;
    return !(isa<IfStmt>(&stmt) && chain && chain->getElse() == &stmt);
}

/// Levels around the statement and the statement itself, up to the function or lambda it belongs to.
unsigned levelOf(const Stmt & stmt, ASTContext & context)
{
    unsigned level = 0;
    for (const Stmt * current = &stmt; current && !isa<LambdaExpr>(current);)
    {
        level += opensLevel(*current, context);
        const auto parents = context.getParents(*current);
        current = parents.size() == 1 ? parents[0].get<Stmt>() : nullptr;
    }
    return level;
}

class NestingDepthCheck : public ClangTidyCheck
{
public:
    NestingDepthCheck(StringRef name, ClangTidyContext * context)
        : ClangTidyCheck(name, context)
        , threshold(Options.get("Threshold", 3U))
    {
    }

    void storeOptions(ClangTidyOptions::OptionMap & options) override { Options.store(options, "Threshold", threshold); }

    /// An instantiation differs from what is written: a guard under `if constexpr` whose exit is discarded
    /// there would count as a level.
    std::optional<TraversalKind> getCheckTraversalKind() const override { return TK_IgnoreUnlessSpelledInSource; }

    void registerMatchers(MatchFinder * finder) override
    {
        finder->addMatcher(
            stmt(anyOf(ifStmt(), forStmt(), cxxForRangeStmt(), whileStmt(), doStmt(), switchStmt(), cxxTryStmt())).bind("statement"),
            this);
    }

    /// Every statement over the threshold is reported on its own line: a change that adds one under
    /// statements it does not touch then has the finding on a line it changes.
    void check(const MatchFinder::MatchResult & result) override
    {
        const auto & statement = *result.Nodes.getNodeAs<Stmt>("statement");
        if (!opensLevel(statement, *result.Context))
            return;
        const unsigned level = levelOf(statement, *result.Context);
        if (level <= threshold)
            return;

        const SourceLocation location = writtenAt(statement.getBeginLoc(), *result.SourceManager);
        diag(location, "this statement is nested %0 levels deep") << level;
        /// At the place of the warning, so that it is shown and suppressed together with it.
        diag(location, "this finding spans %0 lines", DiagnosticIDs::Note) << 1;
    }

private:
    const unsigned threshold;
};

class NestingModule : public ClangTidyModule
{
public:
    void addCheckFactories(ClangTidyCheckFactories & factories) override
    {
        factories.registerCheck<EarlyExitElseCheck>("clickhouse-early-exit-else");
        factories.registerCheck<EarlyExitTailCheck>("clickhouse-early-exit-tail");
        factories.registerCheck<EarlyExitTrailingCheck>("clickhouse-early-exit-trailing");
        factories.registerCheck<NestingDepthCheck>("clickhouse-nesting-depth");
    }
};

ClangTidyModuleRegistry::Add<NestingModule> registration(
    "clickhouse-nesting-module", "Checks of the ClickHouse code that hides the main path under nesting.");

}
