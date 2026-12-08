#!/usr/bin/env python3
"""Checks the dev/ layout. Run from the repository root: `python3 dev/check_layout.py`.

Rules (see dev/README.md):
1. Every `#[path = "..."]` on a `mod` item under crates/*/src points at an existing file.
2. Every hook into dev/ follows the mirror rule: the file it loads is
   dev/<crate dir>/<module path of the hooking file>/<module name>.rs (or <module name>/mod.rs),
   and every file under dev/ (but for the listed non-test parts) is loaded by such a hook, or is a
   child module of a loaded file. Integration tests live in dev/<crate dir>/integration/, each
   loaded by a `[[test]]` path in crates/<crate dir>/Cargo.toml, and benchmarks in
   dev/<crate dir>/benches/, each loaded by a `[[bench]]` path there. No crate keeps a tests/ or
   benches/ folder.
3. No inline `#[cfg(test)] mod <name> {` under crates/*/src, but in the files listed below.
4. No `"GGCAT_...` string literal under crates/*/src outside crates/config/, but for the reserved
   `GGCAT_TEST_` prefix of variables read only by tests. Settings are `tunables!` entries.

Prints one line per violation and exits with 1 if there is any.
"""

import os
import re
import sys

# Rule 3: files that keep inline test modules.
INLINE_TESTS_ALLOWED = {
    # Included with `include!` several times into different inline modules: one `#[path]` cannot
    # point at a different test file from each inclusion.
    "crates/hashes/src/base/cn_rkhash_base.rs",
    "crates/hashes/src/base/cn_seqhash_base.rs",
    "crates/hashes/src/base/fw_rkhash_base.rs",
    "crates/hashes/src/base/fw_seqhash_base.rs",
    # `tests_reverse` sits inside the inline `pub mod u64`, where a `#[path]` resolves through a
    # folder that does not exist.
    "crates/hashes/src/cn_rkhash.rs",
    # Not compiled (`// mod benchmarks;` in main.rs).
    "crates/cmdline/src/benchmarks.rs",
}

# Rule 4: files allowed to hold `"GGCAT_` literals outside crates/config/.
GGCAT_LITERALS_ALLOWED = set()

# Rule 2: parts of dev/ that are not test files of a crate module.
DEV_NON_TEST = ("dev/README.md", "dev/check_layout.py", "dev/config/", "dev/stats/")

HOOK_RE = re.compile(r'#\[path\s*=\s*"([^"]+)"\]\s*(?:#\[[^\]]*\]\s*)*(?:pub(?:\([^)]*\))?\s+)?mod\s+(\w+)\s*;')
INLINE_TEST_RE = re.compile(r'#\[cfg\(test\)\]\s*(?:#\[[^\]]*\]\s*)*(?:pub(?:\([^)]*\))?\s+)?mod\s+\w+\s*\{')
GGCAT_RE = re.compile(r'(?<![br#])"GGCAT_(?!TEST_)')
TEST_PATH_RE = re.compile(r'^\s*path\s*=\s*"([^"]+)"', re.M)
CHILD_RE = re.compile(r'^\s*(?:pub(?:\([^)]*\))?\s+)?mod\s+(\w+)\s*;', re.M)


def module_dir(rel):
    """dev/ folder of the module that crates/<c>/src/<...>.rs defines."""
    parts = rel.split("/")
    crate, inner = parts[1], parts[3:]
    stem = inner[-1][:-3]
    if len(inner) == 1 and stem in ("lib", "main"):
        mod_path = []
    elif stem == "mod":
        mod_path = inner[:-1]
    else:
        mod_path = inner[:-1] + [stem]
    return "/".join(["dev", crate] + mod_path)


def strip_comments(text):
    return "\n".join(line.split("//", 1)[0] if not line.lstrip().startswith("//") else ""
                     for line in text.split("\n"))


def main():
    errors = []
    loaded = set()
    owned_dirs = []  # folders of hooked `<name>/mod.rs` files: their children are test modules

    for dirpath, dirnames, files in os.walk("crates"):
        dirnames[:] = [d for d in dirnames if d != "target"]
        if "/src" not in dirpath + "/" and not dirpath.endswith("/src"):
            continue
        for f in files:
            if not f.endswith(".rs"):
                continue
            rel = os.path.join(dirpath, f)
            if rel.split("/")[2] != "src":
                continue
            text = open(rel).read()
            code = strip_comments(text)

            for target, name in HOOK_RE.findall(code):
                resolved = os.path.normpath(os.path.join(dirpath, target))
                if not os.path.isfile(resolved):
                    errors.append(f"{rel}: hook `mod {name}` points at missing {resolved}")
                    continue
                if not resolved.startswith("dev/") or resolved.startswith(DEV_NON_TEST):
                    continue
                expected = module_dir(rel) + "/" + name
                if resolved not in (expected + ".rs", expected + "/mod.rs"):
                    errors.append(f"{rel}: hook `mod {name}` loads {resolved}, expected {expected}.rs")
                loaded.add(resolved)
                if resolved.endswith("/mod.rs"):
                    owned_dirs.append(os.path.dirname(resolved) + "/")

            if rel not in INLINE_TESTS_ALLOWED and INLINE_TEST_RE.search(code):
                errors.append(f"{rel}: inline #[cfg(test)] module, move it to {module_dir(rel)}/")

            if not rel.startswith("crates/config/") and rel not in GGCAT_LITERALS_ALLOWED:
                for number, line in enumerate(code.split("\n"), 1):
                    if GGCAT_RE.search(line):
                        errors.append(f"{rel}:{number}: GGCAT_ literal outside config (use a tunables! entry)")

    # Integration tests and benchmarks: `[[test]]` and `[[bench]]` entries of the crates'
    # Cargo.toml files.
    for crate in sorted(os.listdir("crates")):
        manifest = os.path.join("crates", crate, "Cargo.toml")
        if not os.path.isfile(manifest):
            continue
        for folder in ("tests", "benches"):
            if os.path.isdir(os.path.join("crates", crate, folder)):
                errors.append(f"crates/{crate}/{folder}/: move it to dev/{crate}/ (see dev/README.md)")
        text = open(manifest).read()
        for kind, subdir in (("test", "integration"), ("bench", "benches")):
            for section in text.split(f"[[{kind}]]")[1:]:
                section = section.split("\n[", 1)[0]
                for target in TEST_PATH_RE.findall(section):
                    resolved = os.path.normpath(os.path.join("crates", crate, target))
                    if not os.path.isfile(resolved):
                        errors.append(f"{manifest}: [[{kind}]] points at missing {resolved}")
                        continue
                    if resolved.startswith("dev/"):
                        expected = f"dev/{crate}/{subdir}/"
                        if not resolved.startswith(expected):
                            errors.append(f"{manifest}: [[{kind}]] loads {resolved}, expected it under {expected}")
                        loaded.add(resolved)

    for dirpath, _, files in os.walk("dev"):
        for f in files:
            rel = os.path.join(dirpath, f)
            if rel.startswith(DEV_NON_TEST) or not rel.endswith(".rs"):
                continue
            if rel in loaded or any(rel.startswith(d) for d in owned_dirs):
                continue
            errors.append(f"{rel}: no hook loads this file (orphan)")

    for e in sorted(errors):
        print(e)
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
