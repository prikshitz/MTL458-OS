#!/usr/bin/env python3
"""
Checker for the MTL458 custom-shell assignment.

Usage:
    python3 run_tests.py /path/to/your/shell/binary [test_id_substring ...]

    - If one or more test_id_substring args are given, only tests whose id
      contains one of those substrings are run (handy for iterating on one
      feature, e.g. `python3 run_tests.py ./mtlsh pipe_`).
    - Otherwise all tests in tests.py are run.

What it does for each test:
    1. Creates a fresh copy of fixture/ in a temp dir - this is the
       /home/user working directory described in the assignment.
    2. Runs the shell binary with cwd = that fresh fixture dir and feeds
       the test's `stdin` bytes to it.
    3. Captures raw stdout, strips out every occurrence of the shell's
       own prompt string ("MTL458 > ") since the assignment only
       specifies prompt *content*, not which stream/exact framing the
       grader expects, and splits what's left into logical lines.
    4. Compares against the expected output using the test's `mode`.
    5. Optionally checks that specific files were created with specific
       contents (check_files).

Exit code is 0 if all run tests passed, 1 otherwise, so this can be
wired into CI.
"""

import os
import re
import shutil
import subprocess
import sys
import tempfile

from home.user.tests import TESTS

PROMPT = "MTL458 > "
DEFAULT_TIMEOUT = 5  # seconds; individual tests may override via "timeout"


def make_fixture(base_tmp_dir):
    """Copy the pristine home/user/ tree into a fresh home/user under
    base_tmp_dir. Returns the absolute path to that fresh home dir."""
    here = os.path.dirname(os.path.abspath(__file__))
    src = os.path.join(here, "user")
    home = os.path.join(base_tmp_dir, "home", "user")
    shutil.copytree(src, home)
    return home


def strip_prompts(raw_stdout: str) -> str:
    """Remove every occurrence of the shell prompt from raw stdout."""
    return raw_stdout.replace(PROMPT, "")


def to_lines(text: str):
    """Split into non-empty-trailing logical lines, tolerating the shell
    either or not emitting a final trailing newline."""
    if text == "":
        return []
    # Normalize CRLF just in case, then split on real newlines.
    text = text.replace("\r\n", "\n")
    lines = text.split("\n")
    if lines and lines[-1] == "":
        lines.pop()
    return lines


def run_one(binary, home_placeholder_dir, test):
    """Run a single test. Returns (passed: bool, detail: str)."""
    tmp = tempfile.mkdtemp(prefix="mtlsh_test_")
    try:
        home = make_fixture(tmp)

        # Allow tests to reference the fixture's absolute home path in the
        # *input* they send (e.g. "cd __HOME__/records") as well as in the
        # expected output.
        stdin_text = test["stdin"].replace("__HOME__", home)
        timeout = test.get("timeout", DEFAULT_TIMEOUT)

        try:
            # stderr is merged into the same stream as stdout (in delivery
            # order) because the assignment doesn't pin "Invalid Command" to
            # a specific stream, and a correct implementation should print
            # it somewhere the user sees it even when stdout is piped or
            # redirected - which in practice means stderr for a pipeline
            # stage. Combining streams keeps the checker honest either way.
            env = os.environ.copy()
            # Some valid implementations resolve the "home directory" via
            # $HOME instead of capturing getcwd() at startup. Point HOME at
            # this test's fixture copy too, so either approach is tested
            # against the same directory as `cwd` - otherwise a $HOME-based
            # implementation would silently resolve to the real machine's
            # home directory instead of the fixture.
            env["HOME"] = home
            proc = subprocess.run(
                [os.path.abspath(binary)],
                cwd=home,
                env=env,
                input=stdin_text.encode("utf-8"),
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                timeout=timeout,
            )
        except subprocess.TimeoutExpired:
            return False, (
                f"TIMEOUT after {timeout}s (possible hang - check that unused "
                f"pipe fds are closed, or that EOF/exit is handled)"
            )

        raw_out = proc.stdout.decode("utf-8", errors="replace")
        cleaned = strip_prompts(raw_out)
        # Substitute the real fixture home path back to the portable
        # placeholder so expected lines can be written as "__HOME__/records".
        cleaned_norm = cleaned.replace(home, "__HOME__")
        got_lines = to_lines(cleaned_norm)

        mode = test.get("mode", "exact")
        expect_lines = test.get("expect_lines", [])

        ok = True
        detail_parts = []

        if mode == "exact":
            if got_lines != expect_lines:
                ok = False
                detail_parts.append(
                    f"expected exact lines:\n    {expect_lines}\n  got:\n    {got_lines}"
                )
        elif mode == "contains":
            idx = 0
            for want in expect_lines:
                found = False
                while idx < len(got_lines):
                    if got_lines[idx] == want:
                        found = True
                        idx += 1
                        break
                    idx += 1
                if not found:
                    ok = False
                    detail_parts.append(
                        f"expected line '{want}' not found (in order) in output: {got_lines}"
                    )
                    break
        elif mode == "not_contains":
            forbid = test.get("forbid_lines", [])
            for bad in forbid:
                if bad in got_lines:
                    ok = False
                    detail_parts.append(
                        f"forbidden line '{bad}' WAS found in output: {got_lines}"
                    )
        else:
            raise ValueError(f"unknown mode {mode!r} in test {test['id']}")

        # File content checks
        for relpath, expected_content in test.get("check_files", {}).items():
            fullpath = os.path.join(home, relpath)
            if not os.path.exists(fullpath):
                ok = False
                detail_parts.append(f"expected file '{relpath}' does not exist")
                continue
            if expected_content is not None:
                with open(fullpath, "r", encoding="utf-8", errors="replace") as f:
                    actual = f.read()
                if actual != expected_content:
                    ok = False
                    detail_parts.append(
                        f"file '{relpath}' content mismatch:\n"
                        f"    expected: {expected_content!r}\n"
                        f"    got:      {actual!r}"
                    )

        return ok, " | ".join(detail_parts)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def main():
    if len(sys.argv) < 2:
        print(__doc__)
        sys.exit(2)

    binary = sys.argv[1]
    filters = sys.argv[2:]

    if not os.path.isfile(binary):
        print(f"error: shell binary not found at {binary!r}")
        sys.exit(2)
    if not os.access(binary, os.X_OK):
        print(f"error: {binary!r} is not executable")
        sys.exit(2)

    selected = TESTS
    if filters:
        selected = [t for t in TESTS if any(f in t["id"] for f in filters)]
        if not selected:
            print(f"no tests match filters: {filters}")
            sys.exit(2)

    passed = 0
    failed = 0
    failures = []

    print(f"Running {len(selected)} test(s) against {binary}\n")

    for test in selected:
        ok, detail = run_one(binary, None, test)
        status = "PASS" if ok else "FAIL"
        print(f"[{status}] {test['id']:45s} ({test['section']:5s}) {test['desc']}")
        if ok:
            passed += 1
        else:
            failed += 1
            failures.append((test["id"], detail))

    print("\n" + "=" * 70)
    print(f"Total: {len(selected)}   Passed: {passed}   Failed: {failed}")

    if failures:
        print("\nFailure details:")
        for tid, detail in failures:
            print(f"\n--- {tid} ---")
            print(f"  {detail}")

    sys.exit(0 if failed == 0 else 1)


if __name__ == "__main__":
    main()
