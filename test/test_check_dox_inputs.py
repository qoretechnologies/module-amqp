#!/usr/bin/env python3
# Copyright (C) 2026 Qore Technologies, s.r.o.

"""Unit tests for cmake/CheckDoxInputs.cmake (qoretechnologies/qore#9304)."""

import pathlib
import subprocess
import tempfile
import unittest

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
CHECK_SCRIPT = REPO_ROOT / "cmake" / "CheckDoxInputs.cmake"
CMAKELISTS = REPO_ROOT / "CMakeLists.txt"


def run_check(dox_inputs: str | None) -> subprocess.CompletedProcess[str]:
    cmd = ["cmake"]
    if dox_inputs is not None:
        cmd.append(f"-DDOX_INPUTS={dox_inputs}")
    cmd.extend(["-P", str(CHECK_SCRIPT)])
    return subprocess.run(cmd, capture_output=True, text=True, check=False)


class CheckDoxInputsTest(unittest.TestCase):
    def test_valid_files_succeed(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            p1 = pathlib.Path(td) / "mainpage.dox"
            p2 = pathlib.Path(td) / "QC_Sample.dox.h"
            p1.write_text("mainpage\n", encoding="utf-8")
            p2.write_text("class doc\n", encoding="utf-8")
            res = run_check(f"{p1};{p2}")
            self.assertEqual(res.returncode, 0, res.stderr)

    def test_empty_or_unset_inputs_fail(self) -> None:
        for val in (None, ""):
            res = run_check(val)
            self.assertNotEqual(res.returncode, 0)
            self.assertIn("DOX_INPUTS is empty", res.stderr)

    def test_empty_only_list_fails(self) -> None:
        for val in (";", ";;;"):
            res = run_check(val)
            self.assertNotEqual(res.returncode, 0, f"expected failure for {val!r}")
            self.assertIn("DOX_INPUTS is empty", res.stderr)

    def test_cmake_false_missing_paths_fail(self) -> None:
        for val in ("/nonexistent/x-NOTFOUND", "off", "FALSE", "0"):
            res = run_check(val)
            self.assertNotEqual(res.returncode, 0, f"expected failure for {val!r}")
            self.assertIn("Missing Doxygen input file(s):", res.stderr)
            self.assertIn(val, res.stderr)

    def test_single_missing_file_fails(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            missing = pathlib.Path(td) / "missing.dox"
            res = run_check(str(missing))
            self.assertNotEqual(res.returncode, 0)
            self.assertIn("Missing Doxygen input file(s):", res.stderr)
            self.assertIn(str(missing), res.stderr)

    def test_partial_missing_with_valid_siblings_fails(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ok = pathlib.Path(td) / "mainpage.dox"
            missing = pathlib.Path(td) / "QC_Missing.dox.h"
            ok.write_text("ok\n", encoding="utf-8")
            res = run_check(f"{ok};{missing}")
            self.assertNotEqual(res.returncode, 0)
            self.assertIn(str(missing), res.stderr)
            self.assertNotIn(str(ok), res.stderr)

    def test_space_joined_paths_regression_9304_fails(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            p1 = pathlib.Path(td) / "mainpage.dox"
            p2 = pathlib.Path(td) / "QC_Sample.dox.h"
            p1.write_text("mainpage\n", encoding="utf-8")
            p2.write_text("class doc\n", encoding="utf-8")
            joined = f"{p1} {p2}"
            res = run_check(joined)
            self.assertNotEqual(res.returncode, 0)
            self.assertIn(joined, res.stderr)

    def test_directory_entry_fails(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            res = run_check(td)
            self.assertNotEqual(res.returncode, 0)
            self.assertIn(td, res.stderr)

    def test_cmakelists_does_not_flatten_module_dox_input(self) -> None:
        text = CMAKELISTS.read_text(encoding="utf-8")
        self.assertNotIn('string(REPLACE ";" " " MODULE_DOX_INPUT', text)
        self.assertIn("CheckDoxInputs.cmake", text)


if __name__ == "__main__":
    unittest.main()
