/// The clang-tidy checks of the fields of AST classes, in the module of the checks of the ClickHouse code
/// that clang-tidy loads with `--load`. The other checks of the module are in `MaybeUnusedChecks.cpp`.
///
///   clickhouse-ast-owning-field             a field of a class derived from `DB::IAST` holds an owning pointer
///                                           to an AST node
///   clickhouse-ast-unnamed-child-pointer    a field of a class derived from `DB::IAST` points to an AST node, and
///                                           `forEachPointerToChild` of the class does not name it
///
/// The convention of the AST: a node owns its children through `IAST::children` only, and a field that names
/// one child is a plain pointer set by `IAST::set`. A field that owns a node is a second owner. Whatever its type,
/// a field that points to a child is named in `forEachPointerToChild` of its class: that is how the field follows
/// the child when a visitor replaces it (`IAST::updatePointerToChild`).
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
/// A type points to a node, for the second check, when it holds an owning pointer or a plain pointer to `DB::IAST`
/// or to a class derived from it, in the same places: by itself, as a type argument, in an array, in a class that
/// `FollowRecords` follows.
///
/// A field is named when the body of `forEachPointerToChild` that its own class declares refers to it as a member
/// of `this`: `f(&field, nullptr)`, `f(reinterpret_cast<IAST **>(&field), nullptr)`, `f(nullptr, &field)`, a loop
/// over the field, a condition on it. What the body does with the field is not looked at. A method of a base or of
/// a derived class does not count: the check does not follow which of them runs for an object. An anonymous struct
/// or union is one field without a name: it cannot be named, whatever the method does with its members.
/// The second check has two findings about a field: the method does not name it; the class declares no such method.
/// It has two more that are not a verdict, for what a translation unit cannot tell:
///   - the method is declared and its body is not in this translation unit;
///   - no body that is seen names the field, no pointer to a node is found in its type, and a pointer there is
///     to a class that is not defined in this translation unit: it is only declared, or it is a specialization
///     of a template that nothing here instantiates. It can be a node.
/// A translation unit that has the body and the class gives the verdict. The first check says nothing in the second
/// case: a pointer to a class that is not defined is not a finding for it.
/// A limit of both: a class that is not defined and is not behind a pointer is not looked at, with `FollowRecords`
/// either (`std::vector<Target>` after `struct Target;`). It is an argument that names no pointer, as a tag is
/// (`StrongTypedef<UInt128, struct UUIDTag>`).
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
#include <clang/AST/ExprCXX.h>
#include <clang/AST/RecursiveASTVisitor.h>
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

/// What the checks share: the fields they look at, the place of a finding, the types that point to an AST node.
class AstFieldCheck : public ClangTidyCheck
{
public:
    AstFieldCheck(StringRef name, ClangTidyContext * context)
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
        const SourceManager & sources = *result.SourceManager;
        const SourceLocation begin = sources.getExpansionRange(field.getBeginLoc()).getBegin();
        const SourceLocation name = sources.getExpansionRange(field.getLocation()).getEnd();
        if (sources.getFileID(begin) != sources.getFileID(name))
            return;

        if (!warnAbout(field, begin, *result.Context))
            return;
        /// At the place of the warning, so that it is shown and suppressed together with it.
        diag(begin, "this finding spans %0 lines", DiagnosticIDs::Note)
            << sources.getSpellingLineNumber(name) - sources.getSpellingLineNumber(begin) + 1;
    }

protected:
    enum class Pointers
    {
        Owning,
        OwningAndPlain,
    };

    enum class Holds
    {
        No,
        Yes,
        /// No pointer to a node is found, and a pointer is to a class that is not defined in the translation unit.
        Unknown,
    };

    /// Warns at `place` when the field is a finding, and says whether it did.
    virtual bool warnAbout(const FieldDecl & field, SourceLocation place, ASTContext & context) = 0;

    Holds holdsPointerToNode(QualType type, ASTContext & context, Pointers pointers) const
    {
        Walk walk;
        if (holdsPointerToNode(type, context, pointers, walk))
            return Holds::Yes;
        return walk.met_undefined_pointee ? Holds::Unknown : Holds::No;
    }

private:
    struct Walk
    {
        /// The classes whose fields and bases are looked at already: a class can name itself
        /// in an argument of the type of its field (`struct Tree { std::vector<Tree> branches; }`).
        llvm::SmallPtrSet<const CXXRecordDecl *, 8> seen;
        bool met_undefined_pointee = false;
    };

    static auto node() { return cxxRecordDecl(isSameOrDerivedFrom("::DB::IAST")); }

    static bool pointsToNode(const CXXRecordDecl & pointee, ASTContext & context, Walk & walk)
    {
        if (!match(node(), pointee, context).empty())
            return true;
        walk.met_undefined_pointee |= !pointee.hasDefinition();
        return false;
    }

    /// The class that a smart pointer points to, when the pointer owns it.
    static const CXXRecordDecl * pointeeOfOwningPointer(const ClassTemplateSpecializationDecl & specialization, ASTContext & context)
    {
        const auto pointer = classTemplateSpecializationDecl(
            hasAnyName("::boost::intrusive_ptr", "::std::shared_ptr", "::std::unique_ptr"),
            hasTemplateArgument(0, refersToType(recordType(hasDeclaration(cxxRecordDecl().bind("pointee"))))));
        return selectFirst<CXXRecordDecl>("pointee", match(pointer, specialization, context));
    }

    bool namesPointerToNode(const TemplateArgument & argument, ASTContext & context, Pointers pointers, Walk & walk) const
    {
        if (argument.getKind() == TemplateArgument::Type)
            return holdsPointerToNode(argument.getAsType(), context, pointers, walk);
        if (argument.getKind() == TemplateArgument::Pack)
            return llvm::any_of(
                argument.pack_elements(),
                [&](const TemplateArgument & element) { return namesPointerToNode(element, context, pointers, walk); });
        return false;
    }

    bool holdsPointerToNode(QualType type, ASTContext & context, Pointers pointers, Walk & walk) const
    {
        while (const ArrayType * array = type->getAsArrayTypeUnsafe())
            type = array->getElementType();
        if (pointers == Pointers::OwningAndPlain && type->isPointerType())
        {
            const CXXRecordDecl * pointee = type->getPointeeCXXRecordDecl();
            return pointee && pointsToNode(*pointee, context, walk);
        }
        /// Not a class: a plain pointer when those are not looked at, a reference, a pointer to member,
        /// a function type, a type that depends on a template parameter.
        const CXXRecordDecl * record = type->getAsCXXRecordDecl();
        if (!record)
            return false;

        if (const auto * specialization = dyn_cast<ClassTemplateSpecializationDecl>(record))
        {
            const CXXRecordDecl * pointee = pointeeOfOwningPointer(*specialization, context);
            return (pointee && pointsToNode(*pointee, context, walk))
                || llvm::any_of(
                    specialization->getTemplateArgs().asArray(),
                    [&](const TemplateArgument & argument) { return namesPointerToNode(argument, context, pointers, walk); });
        }

        if (!follow_records || !match(node(), *record, context).empty())
            return false;
        const CXXRecordDecl * definition = record->getDefinition();
        if (!definition || !walk.seen.insert(definition).second)
            return false;
        return llvm::any_of(
                definition->bases(),
                [&](const CXXBaseSpecifier & base) { return holdsPointerToNode(base.getType(), context, pointers, walk); })
            || llvm::any_of(
                definition->fields(),
                [&](const FieldDecl * member) { return holdsPointerToNode(member->getType(), context, pointers, walk); });
    }

    const bool follow_records;
};

class AstOwningFieldCheck : public AstFieldCheck
{
public:
    using AstFieldCheck::AstFieldCheck;

private:
    bool warnAbout(const FieldDecl & field, SourceLocation place, ASTContext & context) override
    {
        if (holdsPointerToNode(field.getType(), context, Pointers::Owning) != Holds::Yes)
            return false;
        diag(place,
            "field %0 of an AST class holds an owning pointer to an AST node; "
            "'children' is the only owner, and a field refers to a child with a plain pointer set by 'IAST::set'")
            << &field;
        return true;
    }
};

/// The names of the members of its own object that a body refers to.
class MembersOfThis : public RecursiveASTVisitor<MembersOfThis>
{
public:
    bool VisitMemberExpr(MemberExpr * access)
    {
        const IdentifierInfo * name = access->getMemberDecl()->getIdentifier();
        if (name && isa<CXXThisExpr>(access->getBase()))
            names.insert(name);
        return true;
    }

    llvm::SmallPtrSet<const IdentifierInfo *, 16> names;
};

class AstUnnamedChildPointerCheck : public AstFieldCheck
{
public:
    using AstFieldCheck::AstFieldCheck;

private:
    bool warnAbout(const FieldDecl & field, SourceLocation place, ASTContext & context) override
    {
        const Holds holds = holdsPointerToNode(field.getType(), context, Pointers::OwningAndPlain);
        if (holds == Holds::No)
            return false;

        const CXXMethodDecl * method = methodThatNames(*cast<CXXRecordDecl>(field.getParent()));
        const Stmt * body = method ? bodyOf(*method) : nullptr;
        if (method && !body)
        {
            diag(place,
                "field %0 of an AST class points to %select{an AST node|a class that can be an AST node}1, "
                "and 'forEachPointerToChild' of the class is not defined in this translation unit; "
                "whether it names the field cannot be told here")
                << &field << (holds == Holds::Unknown);
            return true;
        }
        if (body && refersToMemberOfThis(*body, field))
            return false;

        if (holds == Holds::Unknown)
            diag(place,
                "field %0 of an AST class points to a class that is not defined in this translation unit; "
                "whether it is an AST node cannot be told here")
                << &field;
        else if (!method)
            diag(place,
                "field %0 of an AST class points to an AST node, and the class declares no 'forEachPointerToChild' "
                "to name it; a field that is not named there keeps the old node when a child is replaced")
                << &field;
        else
            diag(place,
                "field %0 of an AST class points to an AST node, and 'forEachPointerToChild' of the class "
                "does not name it; a field that is not named there keeps the old node when a child is replaced")
                << &field;
        return true;
    }

    static bool refersToMemberOfThis(const Stmt & body, const FieldDecl & field)
    {
        MembersOfThis referred;
        referred.TraverseStmt(const_cast<Stmt *>(&body));
        return referred.names.count(field.getIdentifier());
    }

    static const CXXMethodDecl * methodThatNames(const CXXRecordDecl & node)
    {
        for (const CXXMethodDecl * method : node.methods())
            if (method->getIdentifier() && method->getName() == "forEachPointerToChild")
                return method;
        return nullptr;
    }

    static const Stmt * bodyOf(const CXXMethodDecl & method)
    {
        const FunctionDecl * definition = nullptr;
        if (method.hasBody(definition))
            return definition->getBody();
        /// A member function of a class template is defined in an instantiation only when something uses it there.
        const FunctionDecl * pattern = method.getTemplateInstantiationPattern();
        if (pattern && pattern->hasBody(definition))
            return definition->getBody();
        return nullptr;
    }
};

class ClickHouseModule : public ClangTidyModule
{
public:
    void addCheckFactories(ClangTidyCheckFactories & factories) override
    {
        factories.registerCheck<AstOwningFieldCheck>("clickhouse-ast-owning-field");
        factories.registerCheck<AstUnnamedChildPointerCheck>("clickhouse-ast-unnamed-child-pointer");
    }
};

ClangTidyModuleRegistry::Add<ClickHouseModule> registration("clickhouse-module", "Checks of the ClickHouse code.");

}
