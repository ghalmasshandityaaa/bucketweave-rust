"""Checks the documents against the code: `python3 scripts/docs.py`.

1. docs/reference.md names every public item of the crate and every member of it.
2. Every path and test named in docs/evidence.md exists, and it has a row for each requirement.
3. Every relative link of the Markdown files leads somewhere.
"""

import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
failures: list[str] = []


def expect(ok: object, what: str) -> None:
    if not ok:
        failures.append(what)


def text(path: str) -> str:
    return (ROOT / path).read_text(encoding="utf-8")


def check_reference() -> tuple[int, int]:
    """The public items are those that rustdoc lists; their members have these ids in its pages."""
    subprocess.run(["cargo", "doc", "--no-deps", "--all-features", "--quiet"], cwd=ROOT, check=True)
    built = ROOT / os.environ.get("CARGO_TARGET_DIR", "target") / "doc" / "bucketweave"
    pieces = re.split(r"^### \w+ `([\w:]+)`$", text("docs/reference.md"), flags=re.M)
    sections = dict(zip(pieces[1::2], pieces[2::2]))
    items = re.findall(r'<li><a href="([^"]+)\.html">', (built / "all.html").read_text(encoding="utf-8"))
    expect(items, "rustdoc lists no item: its output has another form now")
    members = 0
    for href in items:
        *modules, file = href.split("/")
        # A module that is re-exported under another name is listed as `self`.
        name = "::".join(["failure" if part == "self" else part for part in modules] + [file.split(".", 1)[1]])
        if name not in sections:
            failures.append(f"reference.md has no section for `{name}`")
            continue
        page = (built / f"{href}.html").read_text(encoding="utf-8")
        # What traits of others add is not the crate's to describe.
        own = re.split(r'id="(?:trait-implementations|synthetic-implementations|blanket-implementations|implementors|foreign-impls)"', page)[0]
        found = set(re.findall(r'id="(?:structfield|variant|method|tymethod|associatedconstant)\.(\w+)(?:-\d+)?"', own))
        for member in sorted(found):
            members += 1
            expect(re.search(rf"^- `{member}\b", sections[name], re.M), f"reference.md: `{name}` lacks `{member}`")
    return len(items), members


def check_evidence() -> tuple[int, int]:
    evidence = text("docs/evidence.md")
    rows = re.findall(r"^\| (S?\d+) \|", evidence, re.M)
    wanted = [f"{n:02}" for n in range(1, 64)] + [f"S{n}" for n in range(1, 22)]
    expect(rows == wanted, "evidence.md: a row is missing, twice or out of order")
    paths = set(re.findall(r"`((?:src|examples|docs|scripts|bench|contract|\.github)/[\w./-]*|[\w-]+\.(?:md|toml|lock)|LICENSE)`", evidence))
    for path in sorted(paths):
        expect((ROOT / path).exists(), f"evidence.md names {path}, which does not exist")
    tests = 0
    for file, names in re.findall(r"`([\w./-]+\.(?:rs|py))`: ((?:`\w+`(?:, )?)+)", evidence):
        source = text(file) if (ROOT / file).exists() else ""
        for name in re.findall(r"`(\w+)`", names):
            tests += 1
            found = re.search(rf"#\[(?:tokio::)?test[^\n]*\]\s*(?:#\[[^\n]*\]\s*)*(?:async )?fn {name}\b", source)
            expect(found, f"evidence.md: {file} has no test {name}")
    return len(paths), tests


def anchors(path: Path) -> set[str]:
    headings = re.findall(r"^#{1,6} +(.+)$", re.sub(r"^```.*?^```", "", path.read_text(encoding="utf-8"), flags=re.M | re.S), re.M)
    return {re.sub(r"[^\w\- ]", "", heading.lower()).replace(" ", "-") for heading in headings}


def check_links() -> int:
    links = 0
    files = [*ROOT.glob("*.md"), *ROOT.glob("docs/**/*.md")]
    for file in files:
        prose = re.sub(r"^```.*?^```", "", file.read_text(encoding="utf-8"), flags=re.M | re.S)
        for target in re.findall(r"\]\(([^)\s]+)\)", prose):
            if re.match(r"[a-z]+:", target):
                continue
            links += 1
            path, _, anchor = target.partition("#")
            found = (file.parent / path).resolve() if path else file
            here = file.relative_to(ROOT)
            expect(found.exists(), f"{here}: broken link {target}")
            if anchor and found.suffix == ".md" and found.exists():
                expect(anchor in anchors(found), f"{here}: no heading for {target}")
    return links


items, members = check_reference()
paths, tests = check_evidence()
links = check_links()
if failures:
    sys.exit("\n".join(failures))
print(f"reference: {items} items, {members} members; evidence: {paths} paths, {tests} tests; {links} links")
