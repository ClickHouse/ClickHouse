// Clang plugin: writes `export using` declarations for every externally visible namespace-scope entity
// declared in the headers of a translation unit, except those of libc++ (they come from `import std`).
// Entities with internal linkage (also in anonymous namespaces) are listed instead.
//
// Outputs (prefix given by the argument `out=<prefix>`):
//   <prefix>.exports.inc  - the export declarations, to include in the purview of the module interface unit;
//   <prefix>.internal.txt - entities with internal linkage that cannot be exported, with their files;
//   <prefix>.directives.txt - using-directives at namespace scope (they are exported too, as P2615 allows).

#include <clang/AST/ASTConsumer.h>
#include <clang/AST/ASTContext.h>
#include <clang/AST/Decl.h>
#include <clang/AST/DeclCXX.h>
#include <clang/AST/DeclTemplate.h>
#include <clang/AST/RecursiveASTVisitor.h>
#include <clang/Basic/SourceManager.h>
#include <clang/Frontend/CompilerInstance.h>
#include <clang/Frontend/FrontendPluginRegistry.h>
#include <clang/Lex/Preprocessor.h>
#include <llvm/Support/raw_ostream.h>

#include <fstream>
#include <map>
#include <set>
#include <string>
#include <vector>

using namespace clang;

namespace
{

struct Output
{
    /// namespace path -> lines inside it, in order of first appearance.
    std::vector<std::string> namespace_order;
    std::map<std::string, std::vector<std::string>> lines;
    std::set<std::string> seen;
    std::set<std::string> internal;
    std::set<std::string> directives;

    void add(const std::string & ns, const std::string & line)
    {
        if (!seen.insert(ns + "|" + line).second)
            return;
        if (!lines.contains(ns))
            namespace_order.push_back(ns);
        lines[ns].push_back(line);
    }
};

/// Finds the headers that declare member functions with default arguments in class definitions, and the headers with
/// declarations that Clang does not merge with the same declarations of a module (concepts, alias templates and
/// constrained functions), for the textual include of the header of a source (see README.md).
class DefaultsVisitor : public RecursiveASTVisitor<DefaultsVisitor>
{
public:
    explicit DefaultsVisitor(SourceManager & sm_) : sm(sm_) {}

    std::set<std::string> with_defaults;
    std::set<std::string> unmergeable;

    bool shouldVisitTemplateInstantiations() const { return false; }

    bool VisitCXXMethodDecl(CXXMethodDecl * d)
    {
        if (d->getLexicalDeclContext() != d->getDeclContext())
            return true;
        for (const auto * param : d->parameters())
            if (param->hasDefaultArg())
            {
                with_defaults.insert(file(d));
                break;
            }
        return true;
    }

    bool VisitConceptDecl(ConceptDecl * d) { unmergeable.insert(file(d)); return true; }
    bool VisitTypeAliasTemplateDecl(TypeAliasTemplateDecl * d) { unmergeable.insert(file(d)); return true; }

    bool VisitFunctionDecl(FunctionDecl * d)
    {
        if (d->getTrailingRequiresClause() || (d->getDescribedFunctionTemplate()
            && d->getDescribedFunctionTemplate()->getTemplateParameters()->hasAssociatedConstraints()))
            unmergeable.insert(file(d));
        return true;
    }

private:
    SourceManager & sm;

    std::string file(const Decl * d) const { return std::string(sm.getFilename(sm.getExpansionLoc(d->getLocation()))); }
};

class Consumer : public ASTConsumer
{
public:
    Consumer(std::string out_, std::vector<std::string> exclude_, Preprocessor & pp_) : out(std::move(out_)), exclude(std::move(exclude_)), pp(pp_) {}

    void HandleTranslationUnit(ASTContext & ctx) override
    {
        sm = &ctx.getSourceManager();
        walk(ctx.getTranslationUnitDecl(), "");

        std::ofstream e(out + ".exports.inc");
        /// Names that are also macros (for example `stdin`) must not be expanded in the using-declarations.
        /// The macros are not exported anyway.
        std::set<std::string> undefs;
        for (const auto & ns : result.namespace_order)
            for (const auto & l : result.lines[ns])
            {
                auto pos = l.rfind("::");
                if (pos == std::string::npos)
                    continue;
                std::string name = l.substr(pos + 2, l.size() - pos - 3);
                if (pp.isMacroDefined(name))
                    undefs.insert(name);
            }
        for (const auto & u : undefs)
            e << "#undef " << u << "\n";
        for (const auto & ns : result.namespace_order)
        {
            if (ns.empty())
                e << "export\n{\n";
            else
                e << "export namespace " << ns.substr(2) << "\n{\n";
            for (const auto & l : result.lines[ns])
                e << "    " << l << "\n";
            e << "}\n";
        }
        std::ofstream i(out + ".internal.txt");
        for (const auto & s : result.internal)
            i << s << "\n";
        DefaultsVisitor visitor(ctx.getSourceManager());
        visitor.TraverseDecl(ctx.getTranslationUnitDecl());
        std::ofstream o(out + ".own.txt");
        for (const auto & f : visitor.with_defaults)
            if (!f.empty() && !visitor.unmergeable.contains(f) && !excluded(f))
                o << f << "\n";
        std::ofstream d(out + ".directives.txt");
        for (const auto & s : result.directives)
            d << s << "\n";
    }

private:
    std::string out;
    std::vector<std::string> exclude;
    Preprocessor & pp;
    SourceManager * sm = nullptr;
    Output result;

    std::string fileOf(const Decl * d) const
    {
        SourceLocation loc = sm->getExpansionLoc(d->getLocation());
        return std::string(sm->getFilename(loc));
    }

    bool excluded(const std::string & file) const
    {
        if (file.empty())
            return true;
        for (const auto & p : exclude)
            if (file.find(p) != std::string::npos)
                return true;
        return false;
    }

    void walk(DeclContext * dc, const std::string & ns)
    {
        for (Decl * d : dc->decls())
        {
            if (auto * nsd = dyn_cast<NamespaceDecl>(d))
            {
                /// Entities of an anonymous namespace have internal linkage: they cannot be exported, so the headers
                /// that declare them must stay textual.
                if (nsd->isAnonymousNamespace())
                {
                    for (Decl * inner : nsd->decls())
                        if (auto * nd = dyn_cast<NamedDecl>(inner); nd && nd->getDeclName() && !excluded(fileOf(inner)))
                            result.internal.insert(std::string(isa<VarDecl>(inner) ? "variable " : isa<FunctionDecl>(inner) || isa<FunctionTemplateDecl>(inner) ? "function " : "type ")
                                + ns + "::(anonymous)::" + nd->getDeclName().getAsString() + "  // " + fileOf(inner));
                    continue;
                }
                std::string name = nsd->getNameAsString();
                /// Declarations of `std` from libc++ are exported by the module `std`, but other headers add overloads
                /// to `std` too (like `std::to_string` of wide integers): the filter by file keeps only those.
                if (ns.empty() && name == "__gnu_cxx")
                    continue;
                walk(nsd, ns + "::" + name);
                continue;
            }
            if (auto * ls = dyn_cast<LinkageSpecDecl>(d))
            {
                walk(ls, ns);
                continue;
            }
            if (isa<ExportDecl>(d))
            {
                walk(cast<ExportDecl>(d), ns);
                continue;
            }

            std::string file = fileOf(d);
            if (excluded(file))
                continue;

            if (auto * ud = dyn_cast<UsingDirectiveDecl>(d))
            {
                result.directives.insert(ns + ": using namespace " + ud->getNominatedNamespace()->getQualifiedNameAsString() + "  // " + file);
                /// Exported using-directives are allowed since P2615 (a DR against C++20).
                if (!ud->getNominatedNamespace()->isAnonymousNamespace())
                    result.add(ns, "using namespace ::" + ud->getNominatedNamespace()->getQualifiedNameAsString() + ";");
                continue;
            }
            if (auto * alias = dyn_cast<NamespaceAliasDecl>(d))
            {
                result.add(ns, "namespace " + alias->getNameAsString() + " = ::" + alias->getNamespace()->getQualifiedNameAsString() + ";");
                continue;
            }
            if (isa<UsingShadowDecl>(d) || isa<CXXDeductionGuideDecl>(d) || isa<StaticAssertDecl>(d)
                || isa<ClassTemplateSpecializationDecl>(d) || isa<VarTemplateSpecializationDecl>(d) || isa<EmptyDecl>(d))
                continue;
            if (auto * fd = dyn_cast<FunctionDecl>(d))
                if (fd->getTemplateSpecializationKind() == TSK_ExplicitSpecialization)
                    continue;

            auto * nd = dyn_cast<NamedDecl>(d);
            if (!nd)
                continue;
            /// Out-of-line definitions of class members.
            if (d->getLexicalDeclContext() != d->getDeclContext() || isa<CXXMethodDecl>(d))
                continue;
            if (auto * td = dyn_cast<TemplateDecl>(d))
                if (td->getTemplatedDecl() && (isa<CXXMethodDecl>(td->getTemplatedDecl()) || isa<CXXDeductionGuideDecl>(td->getTemplatedDecl())
                    || td->getTemplatedDecl()->getLexicalDeclContext() != td->getTemplatedDecl()->getDeclContext()))
                    continue;
            if (auto * fd = dyn_cast<FunctionDecl>(d); fd && fd->getBuiltinID())
                continue;
            if (d->isImplicit())
                continue;

            /// Enumerators of unscoped enums are names of the enclosing namespace.
            if (auto * ed = dyn_cast<EnumDecl>(d); ed && !ed->isScoped() && ed->getDefinition())
                for (auto * ec : ed->getDefinition()->enumerators())
                    result.add(ns, "using " + ns + "::" + ec->getNameAsString() + ";");

            DeclarationName dn = nd->getDeclName();
            if (dn.isEmpty() || (dn.isIdentifier() && dn.getAsIdentifierInfo() == nullptr))
                continue;
            std::string name = dn.getAsString();
            if (name.empty())
                continue;

            bool visible = true;
            if (auto * ud = dyn_cast<UsingDecl>(d))
            {
                for (auto * shadow : ud->shadows())
                {
                    auto * target = shadow->getTargetDecl();
                    if (!isa<TypedefNameDecl>(target) && !isa<EnumConstantDecl>(target) && !target->isExternallyVisible())
                        visible = false;
                }
            }
            else if (!isa<TypedefNameDecl>(d) && !isa<UsingPackDecl>(d))
                visible = nd->isExternallyVisible();

            if (!visible)
            {
                const char * kind = isa<VarDecl>(d) || isa<VarTemplateDecl>(d) ? "variable "
                    : isa<FunctionDecl>(d) || isa<FunctionTemplateDecl>(d) ? "function " : "type ";
                result.internal.insert(kind + ns + "::" + name + "  // " + file);
                continue;
            }
            result.add(ns, "using " + ns + "::" + name + ";");
        }
    }
};

class Action : public PluginASTAction
{
protected:
    std::unique_ptr<ASTConsumer> CreateASTConsumer(CompilerInstance & ci, llvm::StringRef) override
    {
        return std::make_unique<Consumer>(out, exclude, ci.getPreprocessor());
    }

    bool ParseArgs(const CompilerInstance &, const std::vector<std::string> & args) override
    {
        for (const auto & a : args)
        {
            if (a.starts_with("out="))
                out = a.substr(4);
            else if (a.starts_with("exclude="))
                exclude.push_back(a.substr(8));
        }
        return !out.empty();
    }

    ActionType getActionType() override { return AddAfterMainAction; }

private:
    std::string out;
    std::vector<std::string> exclude;
};

}

static FrontendPluginRegistry::Add<Action> X("ch-exports", "write export using declarations");
