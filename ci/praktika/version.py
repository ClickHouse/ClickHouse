import re
from importlib.metadata import PackageNotFoundError, version as package_version
from pathlib import Path
from typing import Optional, Tuple


def _version_from_pyproject(pyproject: Optional[Path] = None) -> str:
    if pyproject is None:
        pyproject = Path(__file__).resolve().parents[1] / "pyproject.toml"
    if not pyproject.is_file():
        return ""

    in_project = False
    for raw_line in pyproject.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if line == "[project]":
            in_project = True
            continue
        if in_project and line.startswith("["):
            return ""
        if in_project and line.startswith("version"):
            match = re.match(r'version\s*=\s*["\']([^"\']+)["\']', line)
            if match:
                return match.group(1)
    return ""


def current_praktika_version() -> str:
    return _version_from_pyproject() or package_version("praktika")


def current_praktika_controller_version(pyproject: Optional[Path] = None) -> str:
    # The controller version is kept in lockstep with praktika: there is a single
    # source of truth (``version`` in the root ``pyproject.toml``), so the
    # controller wheel carries praktika's version. ``bootstrap/pyproject.toml``
    # declares ``dynamic = ["version"]`` and ``bootstrap/setup.py`` reads this same
    # root version at build time. The ``pyproject`` argument is accepted for
    # backward compatibility but ignored. On an installed host with no source tree,
    # fall back to the controller wheel's baked metadata.
    return _version_from_pyproject() or package_version("praktika-controller")


# A PEP 440 version: a dotted-numeric release segment, optionally followed by a
# pre/post/dev segment and/or a `+local` segment. The floating head channel
# stamps wheels as e.g. "0.1.34.dev0+gabc123" (see publish_wheel.sh), so
# `version_key` must order by the release segment and ignore the suffix rather
# than reject it. A genuinely malformed string (e.g. "1.2.x") still raises, so
# the `min_praktika_version` config validation in cloud.py keeps its friendly
# error.
_VERSION_RE = re.compile(
    r"(?P<release>\d+(?:\.\d+)*)"
    r"(?:[._-]?(?:a|b|c|rc|alpha|beta|pre|preview|dev|post|rev|r)\d*)*"
    r"(?:\+[a-z0-9]+(?:[._-][a-z0-9]+)*)?",
    re.IGNORECASE,
)


def version_key(value: str) -> Tuple[int, ...]:
    match = _VERSION_RE.fullmatch(str(value).strip())
    if not match:
        raise ValueError(f"unsupported version format: {value!r}")
    return tuple(int(part) for part in match.group("release").split("."))


def release_version(value: str) -> str:
    """The PEP 440 release segment of `value`, with any dev/pre/local suffix
    stripped: e.g. '0.1.34.dev0+gabc123' -> '0.1.34', '0.1.33' -> '0.1.33'. Used
    to pin an installable release when the running praktika is a head/dev build."""
    return ".".join(str(p) for p in version_key(value))


def bump_version(value: str, part: str = "patch") -> str:
    """`value` with the given release part incremented and lower parts zeroed.

    `part` is 'major' | 'minor' | 'patch'. Works on a 3-component release
    (major.minor.patch); a shorter release is zero-padded and any dev/pre/local
    suffix on `value` is dropped. Used both to stamp the floating head wheel
    (next patch + `.devN`) and to compute a release version in the release
    workflow.
    """
    major, minor, patch = (list(version_key(value)) + [0, 0, 0])[:3]
    if part == "major":
        major, minor, patch = major + 1, 0, 0
    elif part == "minor":
        minor, patch = minor + 1, 0
    elif part == "patch":
        patch += 1
    else:
        raise ValueError(f"unknown bump part: {part!r} (expected major|minor|patch)")
    return f"{major}.{minor}.{patch}"


def compat_version(value: str) -> str:
    parts = version_key(value)
    if len(parts) < 2:
        raise ValueError(f"unsupported compat version format: {value!r}")
    return ".".join(str(part) for part in parts[:2])


try:
    __version__ = current_praktika_version()
except PackageNotFoundError:
    __version__ = "0.0.0"
