/// A clang-tidy check of the ClickHouse code, in a module that clang-tidy loads with `--load`:
///
///   clickhouse-ast-owning-field    a field of a class derived from `DB::IAST` holds an owning pointer to an AST node
///
/// The convention of the AST: a node owns its children through `IAST::children` only, and a field that names
/// one child is a plain pointer set by `IAST::set`. A field that owns a node is a second owner.
///
/// A type holds an owning pointer when it is
///   - `boost::intrusive_ptr`, `std::shared_ptr` or `std::unique_ptr` to `DB::IAST` or to a class derived from it;
///   - a specialization of any template with such a type among its type arguments, at any depth;
///   - an array of such a type;
///   - with the option `FollowRecords`: a class that is neither a template nor an AST node, with such a type among
///     the types of its fields and bases, at any depth.
/// Nothing else is followed: a plain pointer, a reference, a pointer to member, a function type. A template is judged
/// by its arguments alone, not by the fields it is made of: those are the implementation of a library.
/// A node is not judged by its fields: what it owns is its own finding, and a pointer to it that does not own
/// (`std::weak_ptr`) would pass for one that does.
///
/// The fields of `DB::IAST` itself are not checked: `children` is the owner. A static member is not a field.
/// A field that a node inherits from a base that is not a node is not reported: only the fields declared in
/// a class derived from `DB::IAST` are looked at, not those of its other bases.
/// A class template is judged in its instantiations too, where the base and the type of a field are known;
/// the finding is at the place of the field in the template, once.
///
/// The warning is at the first token of the declaration, on the lines where it is written in the file: for a token
/// that comes from a macro, at the call of that macro. Its note says how many lines the finding spans, from that
/// line to the line of the name of the field: the lines where the type is written. A runner needs it to tell whether
/// a change touches the finding. A declaration that begins in one file and names the field in another is not reported.

#include <clang-tidy/ClangTidyCheck.h>
#include <clang-tidy/ClangTidyModule.h>
#include <clang/AST/ASTContext.h>
#include <clang/AST/DeclCXX.h>
#include <clang/AST/DeclTemplate.h>
#include <clang/ASTMatchers/ASTMatchFinder.h>
#include <llvm-c/Core.h>
#include <llvm/ADT/STLExtras.h>
#include <llvm/ADT/SmallPtrSet.h>
#include <llvm/Config/llvm-config.h>

#include <cstdio>
#include <cstdlib>

namespace
{

using namespace clang;
using namespace clang::ast_matchers;
using namespace clang::tidy;

/// The symbols of clang-tidy are bound by name when the module is loaded, whatever release they come from.
/// A build for LLVM 22 loaded by clang-tidy 21 registered the check, and it reported nothing.
struct RequireReleaseItWasBuiltFor
{
    RequireReleaseItWasBuiltFor()
    {
        unsigned major = 0;
        LLVMGetVersion(&major, nullptr, nullptr);
        if (major == LLVM_VERSION_MAJOR)
            return;
        std::fprintf(
            stderr,
            "The module of ClickHouse checks is built for LLVM %d and is loaded by clang-tidy of LLVM %u\n",
            LLVM_VERSION_MAJOR,
            major);
        std::_Exit(EXIT_FAILURE);
    }
};

const RequireReleaseItWasBuiltFor require_release_it_was_built_for;

class AstOwningFieldCheck : public ClangTidyCheck
{
public:
    AstOwningFieldCheck(StringRef name, ClangTidyContext * context)
        : ClangTidyCheck(name, context)
        , follow_records(Options.get("FollowRecords", false))
    {
    }

    void storeOptions(ClangTidyOptions::OptionMap & options) override
    {
        Options.store(options, "FollowRecords", follow_records);
    }

    void registerMatchers(MatchFinder * finder) override
    {
        finder->addMatcher(fieldDecl(hasDeclContext(cxxRecordDecl(isDerivedFrom("::DB::IAST")))).bind("field"), this);
    }

    void check(const MatchFinder::MatchResult & result) override
    {
        const auto & field = *result.Nodes.getNodeAs<FieldDecl>("field");
        Records seen;
        if (!holdsOwningPointer(field.getType(), *result.Context, seen))
            return;

        const SourceManager & sources = *result.SourceManager;
        const SourceLocation begin = sources.getExpansionRange(field.getBeginLoc()).getBegin();
        const SourceLocation name = sources.getExpansionRange(field.getLocation()).getEnd();
        if (sources.getFileID(begin) != sources.getFileID(name))
            return;

        diag(begin,
            "field %0 of an AST class holds an owning pointer to an AST node; "
            "'children' is the only owner, and a field refers to a child with a plain pointer set by 'IAST::set'")
            << &field;
        /// At the place of the warning, so that it is shown and suppressed together with it.
        diag(begin, "this finding spans %0 lines", DiagnosticIDs::Note)
            << sources.getSpellingLineNumber(name) - sources.getSpellingLineNumber(begin) + 1;
    }

private:
    using Records = llvm::SmallPtrSet<const CXXRecordDecl *, 8>;

    static auto node() { return cxxRecordDecl(isSameOrDerivedFrom("::DB::IAST")); }

    /// A smart pointer that owns what it points to, and points to an AST node.
    static bool isOwningPointerToNode(const ClassTemplateSpecializationDecl & specialization, ASTContext & context)
    {
        const auto pointer = classTemplateSpecializationDecl(
            hasAnyName("::boost::intrusive_ptr", "::std::shared_ptr", "::std::unique_ptr"),
            hasTemplateArgument(0, refersToType(recordType(hasDeclaration(node())))));
        return !match(pointer, specialization, context).empty();
    }

    bool namesOwningPointer(const TemplateArgument & argument, ASTContext & context, Records & seen) const
    {
        if (argument.getKind() == TemplateArgument::Type)
            return holdsOwningPointer(argument.getAsType(), context, seen);
        if (argument.getKind() == TemplateArgument::Pack)
            return llvm::any_of(
                argument.pack_elements(),
                [&](const TemplateArgument & element) { return namesOwningPointer(element, context, seen); });
        return false;
    }

    /// `seen` holds the classes whose fields and bases are looked at already: a class can name itself
    /// in an argument of the type of its field (`struct Tree { std::vector<Tree> branches; }`).
    bool holdsOwningPointer(QualType type, ASTContext & context, Records & seen) const
    {
        while (const ArrayType * array = type->getAsArrayTypeUnsafe())
            type = array->getElementType();
        /// Not a class: a plain pointer, a reference, a pointer to member, a function type, a type that depends
        /// on a template parameter.
        const CXXRecordDecl * record = type->getAsCXXRecordDecl();
        if (!record)
            return false;

        if (const auto * specialization = dyn_cast<ClassTemplateSpecializationDecl>(record))
            return isOwningPointerToNode(*specialization, context)
                || llvm::any_of(
                    specialization->getTemplateArgs().asArray(),
                    [&](const TemplateArgument & argument) { return namesOwningPointer(argument, context, seen); });

        if (!follow_records || !match(node(), *record, context).empty())
            return false;
        const CXXRecordDecl * definition = record->getDefinition();
        if (!definition || !seen.insert(definition).second)
            return false;
        return llvm::any_of(
                definition->bases(),
                [&](const CXXBaseSpecifier & base) { return holdsOwningPointer(base.getType(), context, seen); })
            || llvm::any_of(
                definition->fields(),
                [&](const FieldDecl * member) { return holdsOwningPointer(member->getType(), context, seen); });
    }

    const bool follow_records;
};

class ClickHouseModule : public ClangTidyModule
{
public:
    void addCheckFactories(ClangTidyCheckFactories & factories) override
    {
        factories.registerCheck<AstOwningFieldCheck>("clickhouse-ast-owning-field");
    }
};

ClangTidyModuleRegistry::Add<ClickHouseModule> registration("clickhouse-module", "Checks of the ClickHouse code.");

}
