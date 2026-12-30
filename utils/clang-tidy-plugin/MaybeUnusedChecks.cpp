/// The clang-tidy checks of `[[maybe_unused]]` on a parameter of a function or of a lambda, in the module
/// of `AstFieldChecks.cpp`:
///
///   clickhouse-maybe-unused-never-used    nothing in the function names the parameter, in any branch of `#if`
///   clickhouse-maybe-unused-no-effect     the attribute changes nothing: every build uses the parameter,
///                                         or the parameter has no name, or its declaration has no body
///   clickhouse-maybe-unused-else-branch   the parameter is used only under the `#if` that holds the whole body
///
/// The attribute turns off what reports a parameter that nothing uses, `-Wunused-parameter` of the compiler and
/// `misc-unused-parameters`, and what reports a parameter that is only assigned to, `-Wunused-but-set-parameter` and
/// `clang-analyzer-deadcode.DeadStores`. Then nothing tells whether it is still needed. It is needed when some build
/// does not use the parameter and another does: under an `#if` that holds a part of the body, in `assert`, in a branch
/// of `if constexpr` of a generic lambda. These checks report the attribute that is written for another reason.
///
/// One build is enough to judge. The text of the function is read from the file, where every branch of every `#if`
/// is, and it tells where the name of the parameter occurs. The AST, which has only the branches of this build,
/// is asked one thing: whether an occurrence outside every `#if` is a use of the parameter.
///
///   never-used   the name occurs nowhere after the parameter list, and nothing in the AST refers to the parameter.
///                An occurrence after `.`, `->` or `::` names something else.
///   no-effect    the function refers to the parameter outside every `#if`, in a place that is written by hand:
///                not in the arguments of a macro, which can drop an argument in another build, as `assert` does
///                with `NDEBUG`, and `chassert` with its second argument.
///                Or the declaration has no body: the attribute does not pass from it to the definition.
///                Or the parameter has no name.
///   else-branch  the braces of the body hold one `#if` ... `#endif` and nothing else; the name occurs
///                in some branches of it, and not in others or there is no `#else`. `UNUSED` in those branches says
///                the same as the attribute, in the place it is about. A branch that has the name only in an `#if`
///                nested in it is not judged. Neither is a parameter that this build refers to only in the arguments
///                of macros.
///
/// Where the attribute can be needed and one build does not show it, a use is not reported, by `no-effect`
/// or by `else-branch`:
///   - The function assigns to the parameter, in any branch of `#if`. The attribute can be there for a store that
///     nothing reads from, and this build does not show the stores of another. A store through a reference
///     or a pointer, to an object of a class, and to a parameter of a dependent type is not such a store.
///   - The parameter is of a generic lambda written inside a template. `misc-unused-parameters` looks at such a lambda
///     again in every instantiation of the template, where a use can be gone: in a branch of `if constexpr` that
///     is discarded, in the expansion of an empty pack, in an operand that is not evaluated. A lambda that is not
///     generic, a function template and a local class are looked at once, as written: a use in a branch
///     of `if constexpr` counts for them.
///
/// Not judged: a function whose parameter list or body a macro writes, or which has an `#include` after its
/// parameter list, an `#if` inside the parameter list, or an `#if` that the function does not close; the attribute
/// written by a macro; `__attribute__((unused))`.
/// What the text cannot tell: whether an occurrence in a branch this build skips is a use of the parameter.
/// It is taken for one. A name that a macro writes there is not seen, unless the macro is defined in the function.
/// Nor does the text tell an argument that a macro drops from a use, in that branch or in the one this build has:
/// `else-branch` can advise `UNUSED` for a parameter that the branch names only in such an argument.
///
/// The warning is at the attribute. Its note says how many lines the finding spans: from that line to the last line
/// of the body. A runner needs it to tell whether a change touches the finding: a change that removes the last use
/// of a parameter does not touch the line of its declaration.

#include <clang-tidy/ClangTidyCheck.h>
#include <clang-tidy/ClangTidyModule.h>
#include <clang/AST/ASTContext.h>
#include <clang/AST/Attr.h>
#include <clang/AST/DeclCXX.h>
#include <clang/AST/DeclTemplate.h>
#include <clang/AST/RecursiveASTVisitor.h>
#include <clang/ASTMatchers/ASTMatchFinder.h>
#include <clang/Basic/OperatorPrecedence.h>
#include <clang/Lex/Lexer.h>
#include <llvm/ADT/STLExtras.h>
#include <llvm/ADT/SmallVector.h>
#include <llvm/ADT/StringSwitch.h>

#include <memory>
#include <optional>

/// The release of LLVM that loads the module is checked once for all its checks, in `AstFieldChecks.cpp`.

namespace
{

using namespace clang;
using namespace clang::ast_matchers;
using namespace clang::tidy;

/// Where a function is written in its file, in offsets.
struct Extent
{
    FileID file;
    /// `(` and `)` of the parameter list.
    unsigned parameters_begin;
    unsigned parameters_end;
    /// The first and the last token of the body: its braces, or `try` and `}` of the last handler of a function-try-block.
    unsigned body_begin;
    unsigned body_end;
};

std::optional<Extent> extentOf(const FunctionDecl & function, const SourceManager & sources)
{
    const FunctionTypeLoc type = function.getFunctionTypeLoc();
    const Stmt * body = function.getBody();
    if (!type || !body)
        return std::nullopt;

    /// In one file, one after another. A place that a macro writes is in no file.
    const SourceLocation places[] = {type.getLParenLoc(), type.getRParenLoc(), body->getBeginLoc(), body->getEndLoc()};
    unsigned offsets[std::size(places)];
    for (size_t i = 0; i < std::size(places); ++i)
    {
        if (!places[i].isFileID() || sources.getFileID(places[i]) != sources.getFileID(places[0]))
            return std::nullopt;
        offsets[i] = sources.getFileOffset(places[i]);
        if (i && offsets[i] <= offsets[i - 1])
            return std::nullopt;
    }

    return Extent{sources.getFileID(places[0]), offsets[0], offsets[1], offsets[2], offsets[3]};
}

/// Where the name of a parameter occurs in the text of its function after the parameter list, as the file has it:
/// with every branch of every `#if`.
class Occurrences
{
public:
    enum class OnlyUnderWholeBodyIf
    {
        No,
        /// Some branches do not have the name.
        SomeBranches,
        /// Every branch has the name, and there is no `#else`.
        NoElse,
        SomeBranchesAndNoElse,
    };

    /// Nothing for a function that is not judged.
    static std::optional<Occurrences> read(const Extent & extent, StringRef name, const ASTContext & context)
    {
        const SourceManager & sources = context.getSourceManager();
        bool invalid = false;
        const StringRef buffer = sources.getBufferData(extent.file, &invalid);
        if (invalid)
            return std::nullopt;

        /// A raw lexer runs no directive: it gives the tokens of every branch, and none of a comment.
        Lexer lexer(
            sources.getLocForStartOfFile(extent.file),
            context.getLangOpts(),
            buffer.begin(),
            buffer.begin() + extent.parameters_begin,
            buffer.end());

        Occurrences found;
        found.body_begin = extent.body_begin;
        /// The branches around the current token, the innermost last.
        SmallVector<unsigned, 4> open;
        tok::TokenKind previous = tok::unknown;
        bool previous_names_parameter = false;
        bool previous_is_dereferenced = false;
        Token token;
        bool at_end = lexer.LexFromRawLexer(token);
        while (!at_end)
        {
            const unsigned offset = sources.getFileOffset(token.getLocation());
            if (offset > extent.body_end)
                break;

            if (token.is(tok::hash) && token.isAtStartOfLine())
            {
                /// A parameter that only some builds declare.
                if (offset < extent.parameters_end)
                    return std::nullopt;
                at_end = lexer.LexFromRawLexer(token);
                const bool named = !at_end && !token.isAtStartOfLine() && token.is(tok::raw_identifier);
                const StringRef directive = named ? token.getRawIdentifier() : StringRef();
                if (!found.onDirective(directive, offset, open))
                    return std::nullopt;
                /// The rest of the line is the condition or what else the directive takes, not the text of the function.
                /// The body of a macro that is defined there is: the function can name the parameter with the macro.
                if (directive == "define")
                {
                    at_end = lexer.LexFromRawLexer(token);
                }
                else
                {
                    while (!at_end && !token.isAtStartOfLine())
                        at_end = lexer.LexFromRawLexer(token);
                }
                previous = tok::unknown;
                previous_names_parameter = false;
                continue;
            }

            if (offset > extent.parameters_end)
            {
                const bool names_another = previous == tok::period || previous == tok::arrow || previous == tok::coloncolon;
                const bool names_parameter = token.is(tok::raw_identifier) && token.getRawIdentifier() == name && !names_another;
                if (names_parameter)
                    found.branches_of_occurrences.push_back(open.empty() ? outside : open.back());

                /// `name =`, `name +=` and the like, `name++`, `++name`. `*name =` stores to what the parameter points to.
                const auto steps = [](tok::TokenKind kind) { return kind == tok::plusplus || kind == tok::minusminus; };
                const bool stores = getBinOpPrecedence(token.getKind(), true, true) == prec::Assignment;
                if (previous_names_parameter && (steps(token.getKind()) || (stores && !previous_is_dereferenced)))
                    found.is_assigned = true;
                if (names_parameter && steps(previous))
                    found.is_assigned = true;
                previous_names_parameter = names_parameter;
                previous_is_dereferenced = names_parameter && previous == tok::star;

                if (offset > extent.body_begin && offset < extent.body_end && open.empty())
                    found.body_has_code_outside_if = true;
            }
            previous = token.getKind();
            at_end = lexer.LexFromRawLexer(token);
        }

        /// The function ends inside an `#if`: another build has another end of it.
        if (!open.empty())
            return std::nullopt;
        return found;
    }

    bool empty() const { return branches_of_occurrences.empty(); }

    /// Something of that name is assigned to, in some branch.
    bool isAssigned() const { return is_assigned; }

    /// The offset is between an `#if` and its `#endif`.
    bool isUnderIf(unsigned offset) const
    {
        return llvm::any_of(conditionals, [&](const Conditional & conditional) { return conditional.begin < offset && offset < conditional.end; });
    }

    OnlyUnderWholeBodyIf onlyUnderWholeBodyIf() const
    {
        /// The one conditional that is in no branch of another, when it is all that the braces of the body hold.
        /// A function-try-block has its braces and its handlers after the first token of the body.
        const auto in_no_branch = [](const Conditional & conditional) { return conditional.parent == outside; };
        if (body_has_code_outside_if || llvm::count_if(conditionals, in_no_branch) != 1)
            return OnlyUnderWholeBodyIf::No;
        const unsigned whole = llvm::find_if(conditionals, in_no_branch) - conditionals.begin();
        /// Around the initializers of a constructor.
        if (conditionals[whole].begin < body_begin)
            return OnlyUnderWholeBodyIf::No;

        /// Which of its branches have the name by themselves, and which in a conditional nested in them.
        SmallVector<bool, 8> by_itself(conditional_of_branch.size(), false);
        SmallVector<bool, 8> nested(conditional_of_branch.size(), false);
        for (unsigned branch : branches_of_occurrences)
        {
            if (branch == outside)
                return OnlyUnderWholeBodyIf::No;
            bool is_nested = false;
            for (; conditional_of_branch[branch] != whole; branch = conditionals[conditional_of_branch[branch]].parent)
                is_nested = true;
            (is_nested ? nested : by_itself)[branch] = true;
        }

        unsigned without_name = 0;
        for (unsigned branch = 0; branch < conditional_of_branch.size(); ++branch)
        {
            if (conditional_of_branch[branch] != whole)
                continue;
            /// The nested conditional needs an `UNUSED` of its own, which is not the advice of the check.
            if (nested[branch] && !by_itself[branch])
                return OnlyUnderWholeBodyIf::No;
            without_name += !by_itself[branch];
        }
        if (conditionals[whole].has_else)
            return without_name ? OnlyUnderWholeBodyIf::SomeBranches : OnlyUnderWholeBodyIf::No;
        return without_name ? OnlyUnderWholeBodyIf::SomeBranchesAndNoElse : OnlyUnderWholeBodyIf::NoElse;
    }

private:
    /// In place of a branch: in no branch.
    static constexpr unsigned outside = ~0U;

    /// `#if` ... `#endif`. Its branches are the lines from `#if`, `#elif` or `#else` to the next of them or to `#endif`.
    struct Conditional
    {
        /// The branch it is written in.
        unsigned parent;
        /// The offsets of `#if` and of `#endif`.
        unsigned begin;
        unsigned end = 0;
        bool has_else = false;
    };

    /// False for a directive after which the function is not judged.
    bool onDirective(StringRef directive, unsigned offset, SmallVectorImpl<unsigned> & open)
    {
        enum class Kind
        {
            Other,
            If,
            Elif,
            Else,
            Endif,
            Include,
        };
        const Kind kind = llvm::StringSwitch<Kind>(directive)
            .Cases({"if", "ifdef", "ifndef"}, Kind::If)
            .Cases({"elif", "elifdef", "elifndef"}, Kind::Elif)
            .Case("else", Kind::Else)
            .Case("endif", Kind::Endif)
            /// The text of the function is in another file.
            .Cases({"include", "include_next", "import"}, Kind::Include)
            .Default(Kind::Other);

        switch (kind)
        {
            case Kind::Other:
                return true;
            case Kind::Include:
                return false;
            case Kind::If:
                conditionals.push_back({open.empty() ? outside : open.back(), offset});
                open.push_back(conditional_of_branch.size());
                conditional_of_branch.push_back(conditionals.size() - 1);
                return true;
            case Kind::Elif:
            case Kind::Else:
            {
                if (open.empty())
                    return false;
                const unsigned conditional = conditional_of_branch[open.back()];
                conditionals[conditional].has_else |= kind == Kind::Else;
                open.back() = conditional_of_branch.size();
                conditional_of_branch.push_back(conditional);
                return true;
            }
            case Kind::Endif:
                if (open.empty())
                    return false;
                conditionals[conditional_of_branch[open.back()]].end = offset;
                open.pop_back();
                return true;
        }
    }

    SmallVector<Conditional, 4> conditionals;
    SmallVector<unsigned, 8> conditional_of_branch;
    /// The innermost branch of every occurrence of the name.
    SmallVector<unsigned, 8> branches_of_occurrences;
    unsigned body_begin = 0;
    /// Between the first and the last token of the body there is a token that is in no branch.
    bool body_has_code_outside_if = false;
    bool is_assigned = false;
};

/// The places where a function refers to its parameter.
class Uses : public RecursiveASTVisitor<Uses>
{
public:
    explicit Uses(const ParmVarDecl & parameter_)
        : parameter(parameter_)
    {
    }

    bool VisitDeclRefExpr(DeclRefExpr * reference)
    {
        if (reference->getDecl() == &parameter)
            places.push_back(reference->getLocation());
        return true;
    }

    SmallVector<SourceLocation, 8> places;

private:
    const ParmVarDecl & parameter;
};

/// The call operator of a generic lambda that is written inside a template of any kind: the template parameters
/// of the lambda are not the outermost. `misc-unused-parameters` looks at it in every instantiation of that template:
/// the lambda of an instantiation is a template again, not an instantiation.
bool isCheckedInInstantiations(const FunctionDecl & function)
{
    const auto * method = dyn_cast<CXXMethodDecl>(&function);
    if (!method || !method->getParent()->isLambda())
        return false;
    const FunctionTemplateDecl * generic = method->getDescribedFunctionTemplate();
    return generic && generic->getTemplateParameters()->getDepth() > 0;
}

/// A function that an instantiation of a template makes: a copy with the branches of one set of arguments.
/// The traversal of the checks skips every instantiation but that of a variable template, which is a declaration
/// of its namespace. A generic lambda in it is a template again, made from the lambda that is written.
bool isMadeByInstantiation(const FunctionDecl & function)
{
    const FunctionTemplateDecl * described = function.getDescribedFunctionTemplate();
    return function.isTemplateInstantiation() || (described && described->getInstantiatedFromMemberTemplate());
}

enum class Finding
{
    None,
    NeverUsed,
    NoEffect,
    ElseBranch,
};

enum class NoEffect
{
    UsedInEveryBuild,
    NoBody,
    NoName,
};

struct Verdict
{
    Finding finding = Finding::None;
    /// Which of the messages of the finding.
    NoEffect no_effect = NoEffect::UsedInEveryBuild;
    Occurrences::OnlyUnderWholeBodyIf else_branch = Occurrences::OnlyUnderWholeBodyIf::No;
    /// The last line of the body, when the finding spans the lines up to it.
    std::optional<unsigned> last_line;
};

Verdict judge(const ParmVarDecl & parameter, const FunctionDecl & function, const ASTContext & context)
{
    if (!parameter.getIdentifier())
        return {Finding::NoEffect, NoEffect::NoName, {}, std::nullopt};
    /// `= default` has no body in the text, whether or not the compiler has made one for it.
    if (!function.doesThisDeclarationHaveABody() || function.isDefaulted())
        return {Finding::NoEffect, NoEffect::NoBody, {}, std::nullopt};

    const SourceManager & sources = context.getSourceManager();
    const auto extent = extentOf(function, sources);
    if (!extent)
        return {};
    const auto occurrences = Occurrences::read(*extent, parameter.getName(), context);
    if (!occurrences)
        return {};

    Uses uses(parameter);
    uses.TraverseDecl(const_cast<FunctionDecl *>(&function));
    const unsigned last_line = sources.getLineNumber(extent->file, extent->body_end);

    if (occurrences->empty() && uses.places.empty())
        return {Finding::NeverUsed, {}, {}, last_line};

    /// What an instantiation leaves of the uses of the parameter, the lambda as it is written does not show.
    if (isCheckedInInstantiations(function))
        return {};

    /// The attribute can be there for a store that nothing reads from, and this build does not show the stores of another.
    /// Such a store is not reported without the attribute when it is to a reference, to an object of a class
    /// (one with `warn_unused` is not looked for), or to a parameter whose type depends on a template parameter.
    const QualType type = parameter.getType();
    const bool store_is_reported = !type->isReferenceType() && !type->isRecordType() && !type->isDependentType();
    if (store_is_reported && occurrences->isAssigned())
        return {};

    /// A place in the arguments of a macro is in no file.
    const auto by_hand = [&](SourceLocation use) { return sources.getFileID(use) == extent->file; };
    const auto in_every_build = [&](SourceLocation use) { return by_hand(use) && !occurrences->isUnderIf(sources.getFileOffset(use)); };
    if (llvm::any_of(uses.places, in_every_build))
        return {Finding::NoEffect, NoEffect::UsedInEveryBuild, {}, last_line};

    /// What this build refers to only in the arguments of macros, a macro can drop in another build that has the branch.
    const auto only_under_if = occurrences->onlyUnderWholeBodyIf();
    if (only_under_if != Occurrences::OnlyUnderWholeBodyIf::No && (uses.places.empty() || llvm::any_of(uses.places, by_hand)))
        return {Finding::ElseBranch, {}, only_under_if, last_line};
    return {};
}

class MaybeUnusedCheck : public ClangTidyCheck
{
public:
    MaybeUnusedCheck(StringRef name, ClangTidyContext * context, Finding reported_)
        : ClangTidyCheck(name, context)
        , reported(reported_)
    {
    }

    /// A parameter is judged as it is written. An instantiation of a template is a copy of it with the branches
    /// of one set of arguments.
    std::optional<TraversalKind> getCheckTraversalKind() const override { return TK_IgnoreUnlessSpelledInSource; }

    void registerMatchers(MatchFinder * finder) override
    {
        finder->addMatcher(parmVarDecl(hasAttr(attr::Unused)).bind("parameter"), this);
    }

    void check(const MatchFinder::MatchResult & result) override
    {
        const auto & parameter = *result.Nodes.getNodeAs<ParmVarDecl>("parameter");
        const auto * attribute = parameter.getAttr<UnusedAttr>();
        const auto * function = dyn_cast<FunctionDecl>(parameter.getDeclContext());
        /// `[[maybe_unused]]` written by hand on a parameter of a function: not `__attribute__((unused))`,
        /// not the body of a macro, not a parameter in the type of a pointer to function.
        if (!function || attribute->getSemanticSpelling() != UnusedAttr::CXX11_maybe_unused || !attribute->getLocation().isFileID())
            return;
        if (isMadeByInstantiation(*function))
            return;

        const Verdict verdict = judge(parameter, *function, *result.Context);
        if (verdict.finding != reported)
            return;

        const SourceManager & sources = *result.SourceManager;
        const SourceLocation location = attribute->getLocation();
        switch (verdict.finding)
        {
            case Finding::None:
                return;
            case Finding::NeverUsed:
                diag(location,
                    "parameter %0 is marked 'maybe_unused', and nothing in the function names it, so no build uses it; "
                    "remove the name of the parameter, or the parameter")
                    << &parameter;
                break;
            case Finding::NoEffect:
                diag(location,
                    "'maybe_unused' has no effect on %select{parameter %1, which every build uses|"
                    "parameter %1 of a declaration without a body: it does not pass to the definition|"
                    "a parameter without a name}0; remove the attribute")
                    << static_cast<unsigned>(verdict.no_effect) << &parameter;
                break;
            case Finding::ElseBranch:
                diag(location,
                    "parameter %0 is used only under the '#if' that holds the whole body of the function; remove 'maybe_unused' "
                    "and write 'UNUSED(%1);' in %select{|every branch that does not use it|an '#else'|"
                    "every branch that does not use it and in an '#else'}2")
                    << &parameter << parameter.getName() << static_cast<unsigned>(verdict.else_branch);
                break;
        }

        /// The lines from the attribute to the end of the body: a change of the body can make the attribute a finding.
        const unsigned span = verdict.last_line ? *verdict.last_line - sources.getSpellingLineNumber(location) + 1 : 1;
        /// At the place of the warning, so that it is shown and suppressed together with it.
        diag(location, "this finding spans %0 lines", DiagnosticIDs::Note) << span;
    }

private:
    const Finding reported;
};

class MaybeUnusedModule : public ClangTidyModule
{
public:
    void addCheckFactories(ClangTidyCheckFactories & factories) override
    {
        add(factories, "clickhouse-maybe-unused-never-used", Finding::NeverUsed);
        add(factories, "clickhouse-maybe-unused-no-effect", Finding::NoEffect);
        add(factories, "clickhouse-maybe-unused-else-branch", Finding::ElseBranch);
    }

private:
    static void add(ClangTidyCheckFactories & factories, StringRef check, Finding reported)
    {
        factories.registerCheckFactory(check, [reported](StringRef name, ClangTidyContext * context)
        {
            return std::make_unique<MaybeUnusedCheck>(name, context, reported);
        });
    }
};

ClangTidyModuleRegistry::Add<MaybeUnusedModule> registration(
    "clickhouse-maybe-unused-module", "Checks of 'maybe_unused' on the parameters in the ClickHouse code.");

}
