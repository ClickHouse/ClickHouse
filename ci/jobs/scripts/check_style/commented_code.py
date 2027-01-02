#!/usr/bin/env python3
"""Find commented-out code in C++, JavaScript, Python and shell sources.

Commented-out fragments of code are forbidden in the repository: code is either
live or deleted (Git remembers it). A commented-out block is not compiled, not
run, not tested and not reviewed again, so a "temporary" one quietly becomes
permanent. The only exception is a short fragment of debug logging (at most
`MAX_DEBUG_LOGGING_LINES` lines), such as `// LOG_DEBUG(log, "...");`; a shell command that
writes a file is not debug logging.

A "block" is a run of consecutive full-line comments (documentation comments
`///` and `//!` are not considered). Lines inside a literal that spans lines (a C++ raw string,
a JavaScript template literal, a shell here-document) are data, not comments. A block is reported when most of its lines
look like code rather than prose. In Python, a `#` inside a string literal is data, and a block keeps its relative indentation, so a statement split over several
lines, such as a multiline call, is recognized as one statement. To fix a report, delete the code; if it is an
explanation, write it as a sentence with the code in backticks, which reads as
prose: `// Returns a > b ? 1 : (a < b ? -1 : 0).` instead of `// a > b ? 1 : ...;`.

Usage: commented_code.py FILE...
"""

import ast
import re
import subprocess
import sys
import textwrap

MAX_DEBUG_LOGGING_LINES = 3

DEBUG_LOGGING = re.compile(
    r"\b(LOG_(TEST|TRACE|DEBUG|INFO|WARNING|ERROR|FATAL)|std::(cerr|cout|clog)|fmt::print|f?printf|"
    r"DUMP|print|pprint|console\.(log|debug|error|warn)|logging\.\w+|logger\.\w+|log\.\w+|echo|debug\w*)\b|^log\s*=\s*sys\.std(out|err)$"
    r"|^set -[exv]+$|^<<"
)

KEYWORDS = {
    "c": set(
        """
        alignas alignof auto bool break case catch char class const constexpr consteval constinit continue
        decltype default delete do double else enum explicit export extern false final float for friend goto if
        import inline int long mutable namespace new noexcept nullptr operator override private protected public
        register return short signed sizeof static struct switch template this throw true try typedef typename
        union unsigned using virtual void volatile while let var function await async of in typeof instanceof
        """.split()
    ),
    "py": set(
        """
        and as assert async await break class continue def del elif else except false finally for from global if
        import in is lambda none nonlocal not or pass raise return true try while with yield
        """.split()
    ),
    "sh": set(
        """
        if then else elif fi for while until do done case esac in function select time local export readonly
        declare
        """.split()
    ),
}
# Two plain words in a row are enough for C++ and JavaScript, where code almost always separates
# identifiers with punctuation; a commented-out declaration such as `String s;` is missed, which is fine.
PROSE_RUN = {"c": 2, "py": 3, "sh": 3}
QUOTED = re.compile(r""""(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*'|`[^`]*`""")
WORD = re.compile(r"[A-Za-z]+")
SH_PUNCTUATION = re.compile(r"[$|&<>=;`\\]")


def is_prose(text, lang):
    """A run of plain words that are not keywords: code rarely has them outside string literals."""
    if re.search(r"[A-Za-z][.,]$", text):
        return True  # Code does not end with a word followed by a period or a comma.
    if lang == "c" and re.search(r"(^|\s)(e\.g\.|i\.e\.|vs\.?|then)(\s|$)", QUOTED.sub(" ", text)):
        return True  # Pseudo-code in an explanation: `if x then y`, `A vs B`.
    threshold = PROSE_RUN[lang]
    if lang == "sh" and not SH_PUNCTUATION.search(text):
        threshold = 2
    run = 0
    for token in QUOTED.sub(" \0 ", text).split(" "):
        if not token:
            continue
        word = token.rstrip(".,:;!?")
        if WORD.fullmatch(word) and word.lower() not in KEYWORDS[lang]:
            run += 1
            if run >= threshold:
                return True
        else:
            run = 0
    return False


C_KEYWORD_START = re.compile(
    r"^(if|else|for|while|do|switch|case|return|break|continue|throw|try|catch|auto|const|constexpr|"
    r"static|using|typedef|template|namespace|struct|class|enum|delete|new|goto|"
    r"#\s*(include|if|ifdef|ifndef|endif|else|elif|define|undef|pragma)|"
    r"let|var|function|await|async|export|import)\b"
)


def c_like_code_line(text):
    if not text or is_prose(text, "c"):
        return False
    if text in ("{", "}", "};", "});", ")", "]", "]);"):
        return True
    if C_KEYWORD_START.match(text) and re.search(r"[;{}()<>=]", text):
        return True
    if text.endswith(";") and re.search(r"\(.*\)|\s=\s|->|::|\+\+|--|\[|^\w+;$|\w+\s+\w+;$", text):
        return True
    if text.endswith("{") and re.search(r"\)|\b(else|do|try|namespace|struct|class|enum)\b|=", text):
        return True
    return False


SH_COMMANDS = (
    r"if|then|else|elif|fi|for|while|until|do|done|case|esac|export|local|readonly|declare|"
    r"echo|printf|cd|rm|mkdir|cp|mv|ln|cat|grep|sed|awk|find|xargs|sort|uniq|head|tail|tee|"
    r"sudo|apt|apt-get|pip3?|python3?|clickhouse(-\w+)?|curl|wget|docker|git|set|source|exit|"
    r"kill|sleep|wait|trap|chmod|chown|tar|zstd|ls|test|make|cmake|ninja|ulimit|eval|exec"
)
SH_COMMAND_START = re.compile(rf"^({SH_COMMANDS})(\s|$)")
SH_SYNTAX = re.compile(r"(\$\{?\w|\$\(|\s\|\s|&&|\|\||\s[12]?>>?\s?\S|\s--?\w|\\$|;;|\[\[|\]\])")
SH_ASSIGN = re.compile(
    r"""^(export\s+|local\s+)?[A-Za-z_][A-Za-z0-9_]*=("[^"]*"|'[^']*'|\$\([^)]*\)|[^\s"']*)\s*$"""
)
SH_KEYWORD_LINE = re.compile(r"^(fi|done|esac|then|else|do|\}|\{|;;)$")


def sh_code_line(text):
    if not text or is_prose(text, "sh"):
        return False
    if SH_KEYWORD_LINE.match(text) or SH_ASSIGN.match(text):
        return True
    if SH_COMMAND_START.match(text) and (SH_SYNTAX.search(text) or re.search(r"\s/\S|\s\./", text)):
        return True
    return False


CODE_STATEMENTS = (
    ast.Assign, ast.AugAssign, ast.Import, ast.ImportFrom, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef,
    ast.Return, ast.Raise, ast.If, ast.For, ast.AsyncFor, ast.While, ast.With, ast.AsyncWith, ast.Try, ast.Assert,
    ast.Delete, ast.Global, ast.Nonlocal,
)


def is_code_statement(node):
    """Statements that prose does not parse into (unlike `X is Y`, `A in B`, `Note: text`)."""
    if isinstance(node, ast.AnnAssign):
        return node.value is not None
    if isinstance(node, ast.Expr):
        return isinstance(node.value, (ast.Call, ast.Await))
    return isinstance(node, CODE_STATEMENTS)


def is_label(tree):
    """`# setting = value` above the code it describes: a single assignment of a constant or a bare name."""
    return (
        len(tree.body) == 1
        and isinstance(tree.body[0], ast.Assign)
        and isinstance(tree.body[0].value, (ast.Constant, ast.Name, ast.UnaryOp))
    )


NAME_BEFORE_PARENTHESIS = re.compile(r"^\w[\w.]* \(")


def python_line_is_code(text):
    if not text or is_prose(text, "py"):
        return False
    if NAME_BEFORE_PARENTHESIS.match(text):
        return False  # `Name (words)` is prose: code does not put a space before the parenthesis of a call.
    try:
        tree = ast.parse(text)
    except (SyntaxError, ValueError):
        return bool(re.match(r"^(if|elif|for|while|with|def|class|try|except|else|finally)\b.*:$", text))
    return not is_label(tree) and any(is_code_statement(n) for n in tree.body)


# A line that leaves a statement open: an unclosed bracket, a block header, a continuation.
OPEN_STATEMENT = re.compile(r"[(\[{:,\\=]$")
MAX_STATEMENT_LINES = 40


def parses_to_code(raw_lines):
    """Whether the lines, with their relative indentation, form statements that prose does not parse into."""
    try:
        tree = ast.parse(textwrap.dedent("\n".join(raw_lines)))
    except (SyntaxError, ValueError):
        return None
    return not is_label(tree) and any(is_code_statement(node) for node in tree.body)


def python_block_is_code(raws):
    """`raws` are the comment texts with their relative indentation, which keeps multiline statements intact."""
    texts = [r.strip() for r in raws]
    whole = parses_to_code(raws)
    if whole is not None:
        if not whole:
            return [False] * len(texts)
        tree = ast.parse(textwrap.dedent("\n".join(raws)))
        # All lines of a statement are code, including the continuation lines of a multiline call.
        in_statement = set()
        for node in tree.body:
            first = texts[node.lineno - 1]
            if is_code_statement(node) and not is_prose(first, "py") and not NAME_BEFORE_PARENTHESIS.match(first):
                in_statement.update(range(node.lineno - 1, node.end_lineno))
        return [
            bool(t) and not t.startswith("#")
            and (i in in_statement or python_line_is_code(t) or (not is_prose(t, "py") and len(tree.body) > 1))
            for i, t in enumerate(texts)
        ]
    # A fragment such as the body of an `if`, or code under an explanation, does not parse as a whole.
    # Judge it statement by statement: a line that leaves a statement open is joined with the following
    # lines until they parse, so that a call split over several lines is recognized as one statement.
    flags = [False] * len(texts)
    i = 0
    while i < len(texts):
        text = texts[i]
        if text and not is_prose(text, "py") and OPEN_STATEMENT.search(text):
            end = next(
                (j for j in range(i + 2, min(len(texts), i + MAX_STATEMENT_LINES) + 1) if parses_to_code(raws[i:j]) is not None),
                None,
            )
            if end is not None:
                if parses_to_code(raws[i:end]):
                    for k in range(i, end):
                        flags[k] = bool(texts[k]) and not texts[k].startswith("#")
                i = end
                continue
        flags[i] = python_line_is_code(text)
        i += 1
    return flags


# A redirection to a file: a command that writes a file is not debug logging.
SH_FILE_REDIRECT = re.compile(r"(^|[^<>&0-9])[12]?>>?\|?\s*(?!&|/dev/(null|stdout|stderr)\b)[^\s&|;]")


def is_debug_logging(text, lang):
    return bool(DEBUG_LOGGING.search(text)) and not (lang == "sh" and SH_FILE_REDIRECT.search(QUOTED.sub(" ", text)))


LANGS = {
    ".h": "c",
    ".hpp": "c",
    ".cpp": "c",
    ".c": "c",
    ".cc": "c",
    ".js": "c",
    ".mjs": "c",
    ".ts": "c",
    ".py": "py",
    ".sh": "sh",
}

CPP_SUFFIXES = (".h", ".hpp", ".cpp", ".c", ".cc")

# Pragmas and tool directives look like code but are configuration.
DIRECTIVE = re.compile(
    r"^(noqa|type:|pylint:|pyright:|mypy:|fmt:|isort:|ruff:|shellcheck|-\*-|NOLINT|clang-format|eslint|"
    r"prettier|jshint|@ts-|nosec|pragma|SPDX|[Tt]ags:|no-|!)"
)


# A comment or a string literal, so that a `#` inside a string, even one that spans lines, is data.
PY_TOKEN = re.compile(
    r"#[^\n]*|\"\"\"(?:\\.|[^\\])*?\"\"\"|'''(?:\\.|[^\\])*?'''|\"(?:\\.|[^\"\\\n])*\"|'(?:\\.|[^'\\\n])*'",
    re.S,
)


def python_comments(lines):
    """Line numbers and texts of the comments that occupy whole lines. A regular expression rather than
    `tokenize`, which is several times slower and gives the same comments for the files of the repository."""
    text = "\n".join(lines)
    number, position = 1, 0
    for token in PY_TOKEN.finditer(text):
        if token.group().startswith("#"):
            number += text.count("\n", position, token.start())
            position = token.start()
            if not text[text.rfind("\n", 0, position) + 1 : position].strip():
                yield number, token.group()


RAW_STRING_START = re.compile(r'(?<![A-Za-z0-9_])(?:u8|[uUL])?R"([^()\\ ]{0,16})\(')


def regex_literal_follows(line, i):
    """Whether a `/` at `i` can start a JavaScript regular expression: the line starts before it, or a bracket, an
    operator or `return` does. It looks back from `i`: a regular expression over `line[:i]` is quadratic in the line."""
    while i > 0 and line[i - 1].isspace():
        i -= 1
    if i == 0 or line[i - 1] in "(,=:[!&|?{};":
        return True
    return line.startswith("return", i - 6) and (i == 6 or not (line[i - 7].isalnum() or line[i - 7] == "_"))
REGEX_LITERAL = re.compile(r"/(?![/*])(?:[^/\\\[]|\\.|\[(?:[^\]\\]|\\.)*\])+/")
# The characters at which a literal or a comment can start; the scan skips the others.
C_LITERAL_SPECIAL = re.compile(r"[/\"'`]|R\"")


def c_literal_lines(lines):
    """Line numbers inside a literal that spans lines: a C++ raw string `R"(...)"`
    or a JavaScript template literal. Their contents are data, not comments."""
    inside = set()
    end = None  # The terminator of the literal that is open at the end of the previous line.
    block_comment = False
    for number, line in enumerate(lines, 1):
        i = 0
        if end is not None:
            inside.add(number)
            position = line.find(end)
            if position < 0:
                continue
            i = position + len(end)
            end = None
        while i < len(line):
            if block_comment:
                position = line.find("*/", i)
                if position < 0:
                    break
                block_comment = False
                i = position + 2
                continue
            special = C_LITERAL_SPECIAL.search(line, i)
            if special is None:
                break
            # The prefix of a raw string (`u8`, `u`, `U` or `L`) is up to two characters in front of its `R`.
            i = max(i, special.start() - 2) if special.group() == 'R"' else special.start()
            if line.startswith("//", i):
                break
            if line.startswith("/*", i):
                block_comment = True
                i += 2
                continue
            raw = RAW_STRING_START.match(line, i) if line[i] in "uULR" else None
            if raw:
                terminator = ")" + raw.group(1) + '"'
                position = line.find(terminator, raw.end())
                if position < 0:
                    end = terminator
                    break
                i = position + len(terminator)
                continue
            c = line[i]
            if c == "/" and regex_literal_follows(line, i):
                regex = REGEX_LITERAL.match(line, i)  # A JavaScript regular expression may contain quotes.
                if regex:
                    i = regex.end()
                    continue
            if c == "'" and i > 0 and line[i - 1].isalnum():
                i += 1  # A digit separator, as in `1'000'000`.
                continue
            if c in "\"'`":
                j = i + 1
                while j < len(line) and line[j] != c:
                    j += 2 if line[j] == "\\" else 1
                if j >= len(line) and c == "`":
                    end = "`"
                    break
                i = j + 1
                continue
            i += 1
    return inside


HEREDOC = re.compile(r"(?<![<\w])<<(-?)\s*(\\?)(['\"]?)([A-Za-z_][A-Za-z0-9_]*)\3")


def sh_heredoc_lines(lines):
    """Line numbers of the bodies of here-documents: their contents are data, not comments."""
    inside = set()
    pending = []  # Delimiters of the here-documents whose bodies follow the current line.
    for number, line in enumerate(lines, 1):
        if pending:
            inside.add(number)
            strip_tabs, delimiter = pending[0]
            if (line.lstrip("\t") if strip_tabs else line) == delimiter:
                pending.pop(0)
            continue
        if line.lstrip().startswith("#"):
            continue
        quoted = [m.span() for m in QUOTED.finditer(line)]
        for match in HEREDOC.finditer(line):
            if not any(start < match.start() < end for start, end in quoted):  # `"<<"` in a string is not one.
                pending.append((match.group(1) == "-", match.group(4)))
    return inside


def full_line_comments(lines, lang, literals=True):
    # Without a string that spans lines, every line that starts with `#` is a comment: the scan for strings is not needed.
    if lang == "py" and any('"""' in line or "'''" in line or line.endswith("\\") for line in lines):
        return list(python_comments(lines))
    literal = set() if not literals else c_literal_lines(lines) if lang == "c" else sh_heredoc_lines(lines) if lang == "sh" else set()
    return [
        (number, line.strip())
        for number, line in enumerate(lines, 1)
        if line.lstrip().startswith(COMMENT_MARKER[lang]) and number not in literal
    ]


COMMENT_MARKER = {"c": "//", "py": "#", "sh": "#"}


def comment_blocks(lines, lang, literals=True):
    """Runs of consecutive full-line comments as lists of `(line number, text after the comment marker)`.
    The text keeps its indentation relative to the marker; the common indentation is removed later."""
    marker = COMMENT_MARKER[lang]
    block = []
    previous = None
    for number, comment in full_line_comments(lines, lang, literals):
        is_comment = True
        if lang == "c" and comment.startswith(("///", "//!")):
            is_comment = False  # Documentation comments may contain examples.
        if lang in ("py", "sh") and number == 1 and comment.startswith("#!"):
            is_comment = False
        if block and (not is_comment or number != previous + 1):
            yield block
            block = []
        if is_comment:
            block.append((number, comment[len(marker):].rstrip()))
        previous = number
    if block:
        yield block


def find_commented_code(path, lines):
    lang = LANGS.get(path[path.rfind("."):])
    if lang is None:
        return []
    # C++ spans lines only with a raw string: without `R"`, skip the scan for literals.
    literals = not path.endswith(CPP_SUFFIXES) or any('R"' in line for line in lines)
    findings = []
    for block in comment_blocks(lines, lang, literals):
        raws = [t for _, t in block]
        texts = [t.strip() for t in raws]
        if lang == "py":
            flags = python_block_is_code(raws)
        elif lang == "sh":
            flags = [sh_code_line(t) for t in texts]
        else:
            flags = [c_like_code_line(t) for t in texts]
        flags = [f and not DIRECTIVE.match(t) for f, t in zip(flags, texts)]
        code = [t for f, t in zip(flags, texts) if f]
        if not code:
            continue
        if len(code) * 2 < len([t for t in texts if t]):
            continue  # Mostly prose: a code example inside an explanation.
        if len(code) <= MAX_DEBUG_LOGGING_LINES and all(is_debug_logging(t, lang) for t in code):
            continue
        first = next(n for (n, _), f in zip(block, flags) if f)
        findings.append((first, len(code), code[0]))
    return findings


# Every comment line that can be flagged as code matches one of these, and so does a line of every Python
# statement; `rg` skips the files without such a line, which are most of them. `(?-u:.)` also matches bytes
# that are not UTF-8, which Python reads as U+FFFD.
CANDIDATE_LINES = {
    "c": [r"^\s*//(?:(?-u:[^/!])(?-u:.)*)?[;{}\])]\s*$", r"^\s*//\s*" + C_KEYWORD_START.pattern.removeprefix("^")],
    "sh": [rf"^\s*#\s*(?:fi|done|esac|then|else|do|\}}|\{{|;;|[A-Za-z_][A-Za-z0-9_]*=|(?:export|local)\s|(?:{SH_COMMANDS})(?:\s|$))"],
    "py": [r"^\s*#(?-u:.)*[=(:]", r"^\s*#\s*(?:import|from|return|raise|assert|del|global|nonlocal|await|async)\b"],
}


def candidate_files(files):
    """The `files` that have a comment line matching `CANDIDATE_LINES`, in the same order."""
    by_lang = {}
    for path in files:
        lang = LANGS.get(path[path.rfind("."):])
        if lang is not None:
            by_lang.setdefault(lang, []).append(path)
    selected = set()
    for lang, paths in by_lang.items():
        patterns = [arg for pattern in CANDIDATE_LINES[lang] for arg in ("-e", pattern)]
        result = subprocess.run(["rg", "-l", "-a", "--no-ignore", *patterns, "--", *paths], capture_output=True, text=True)
        # 1 means no match; anything else is an error that must not pass as "no commented-out code".
        if result.returncode not in (0, 1):
            raise RuntimeError(f"rg failed: {result.stderr}")
        selected.update(result.stdout.splitlines())
    return [path for path in files if path in selected]


def check_commented_code(files) -> str:
    """Report of the commented-out code in `files`, empty if there is none."""
    messages = []
    for path in candidate_files(files):
        with open(path, encoding="utf-8", errors="replace") as f:
            lines = f.read().split("\n")
        for line, count, sample in find_commented_code(path, lines):
            messages.append(
                f"{path}:{line}: commented-out code ({count} line(s)), delete it or write the explanation "
                f"as a sentence: {sample[:100]}"
            )
    return "\n".join(messages)


if __name__ == "__main__":
    report = check_commented_code(sys.argv[1:])
    if report:
        print(report)
    sys.exit(1 if report else 0)
