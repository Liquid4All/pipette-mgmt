#!/usr/bin/env python3
"""Reject a `§N.N` reference in Markdown that names no numbered heading.

A section number moves whenever a doc is reorganized, and nothing else notices
a reference left behind. Each `§` reference resolves to a doc:

- **Named.** `httpapi.md §2.4`, `[httpapi.md §2.4](httpapi.md#...)` or
  `[§2.4](httpapi.md#...)` name the doc; the path resolves from the referring
  file's directory, then the repository root, then `docs/`. A doc that is not
  in this repository (the clients repo's) is skipped.
- **Bare.** A `§2.4` with no doc, or a `[§2.4](#anchor)` link, is the
  referring file's own section. `storage.md §5 and §6` reads the second as
  local, so name the doc each time.

The target must have a heading numbered that way (`## 2.4. ...`). RFC section
references (`RFC 9421 §2.2`) are skipped.
"""

import re
import subprocess
import sys
from functools import cache
from pathlib import Path

GENERATED = {"THIRD-PARTY-LICENSES.md"}
RFC = re.compile(r"RFC \d+(?:'s)?,? §\s?[\d.]*\d|§\s?[\d.]*\d of RFC \d+")
# An optional doc name right before the `§`, or a `[§N](doc.md#...)` link.
REF = re.compile(
    r"(?:(?P<doc>[\w./-]+\.md)`?\]?(?:\([^)\s]*\))?,?\s*)?"
    r"(?P<link>\[)?§\s?(?P<num>\d+(?:\.\d+)*)"
    r"(?(link)(?:[^\]\n]*\]\((?P<target>[^)#\s]*\.md)?#)?|(?:\]\((?P<wrapped>[^)#\s]*\.md)#)?)"
)
HEADING = re.compile(r"^\s{0,3}#{1,6}\s+§?\s?(\d+(?:\.\d+)*)\.?\s")


@cache
def numbers(path: Path) -> frozenset[str]:
    return frozenset(
        m.group(1)
        for line in path.read_text(encoding="utf-8").splitlines()
        if (m := HEADING.match(line))
    )


def resolve(name: str, source: Path) -> Path | None:
    for base in (source.parent, Path("."), Path("docs")):
        path = base / name
        if path.is_file():
            return path
    return None


def refs(source: Path, text: str) -> list[tuple[int, Path | None, str]]:
    """Each reference as (line, target doc or None when not in this repo, number)."""
    out = []
    for number, line in enumerate(text.splitlines(), 1):
        for m in REF.finditer(RFC.sub("", line)):
            name = m.group("target") or m.group("wrapped") or m.group("doc")
            out.append((number, resolve(name, source) if name else source, m.group("num")))
    return out


def selftest() -> list[str]:
    root = Path("docs/httpapi.md")
    cases = [
        ("see §2.4", "docs/httpapi.md", "2.4"),
        ("[httpapi.md §2.4](httpapi.md#24-x)", "docs/httpapi.md", "2.4"),
        ("[§2.11](storage.md#211-x)", "docs/storage.md", "2.11"),
        ("storage.md §5 and §6", "docs/httpapi.md", "6"),
        ('[§5.2, "x"](#x)', "docs/httpapi.md", "5.2"),
        ("  §2.9](benchmarks.md#29-x)): wrapped link text", "docs/benchmarks.md", "2.9"),
        ("(§6.2), see ([b.md](storage.md#x))", "docs/httpapi.md", "6.2"),
        ("the clients repo's `nowhere.md` §3", None, "3"),
    ]
    failures = []
    for line, want_doc, want_num in cases:
        got = refs(root, line)
        _, doc, num = got[-1]
        if (str(doc) if doc else None, num) != (want_doc, want_num):
            failures.append(f"selftest: {line!r} gave {doc} §{num}, want {want_doc} §{want_num}")
    if refs(root, "RFC 9421 §2.2 and RFC 7515 §4.1.4"):
        failures.append("selftest: an RFC section was taken as a doc reference")
    return failures


def main() -> int:
    failures = selftest()
    if failures:
        print("\n".join(failures))
        return 1
    files = [
        Path(p)
        for p in subprocess.run(
            ["git", "ls-files", "*.md"], capture_output=True, text=True, check=True
        ).stdout.split()
        if p not in GENERATED and Path(p).is_file()
    ]
    hits = [
        f"{path}:{line}: §{num} is no numbered heading of {target}"
        for path in files
        for line, target, num in refs(path, path.read_text(encoding="utf-8"))
        if target is not None and num not in numbers(target)
    ]
    if not hits:
        print(f"markdown section refs OK ({len(files)} files)")
        return 0
    print(f"section references to no numbered heading ({len(hits)}):")
    print("\n".join(f"  {h}" for h in hits))
    print("\nLink the section by its heading anchor, or fix the number.")
    return 1


if __name__ == "__main__":
    sys.exit(main())
