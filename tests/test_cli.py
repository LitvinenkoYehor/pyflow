"""Testy integracyjne CLI: publiczna funkcja main() oraz uruchomienie przez subprocess."""
import json
import os
import subprocess
import sys
import textwrap
from importlib.metadata import entry_points
from pathlib import Path

import pytest

from pyflow.cli import (
    EXIT_INVALID_WORKFLOW,
    EXIT_LOAD_ERROR,
    EXIT_OK,
    EXIT_RUN_FAILED,
    EXIT_USAGE,
    main,
)

EXAMPLES = Path(__file__).resolve().parent.parent / "examples"
SALES = EXAMPLES / "sales_workflow.py"

DIAMOND = """
    from pyflow import Task, Workflow

    def step(inputs, params):
        return 1

    def build_workflow():
        wf = Workflow()
        wf.add_task(Task("report", step, frozenset({"clean_a", "clean_b"})))
        wf.add_task(Task("clean_b", step, frozenset({"extract"})))
        wf.add_task(Task("clean_a", step, frozenset({"extract"})))
        wf.add_task(Task("extract", step))
        return wf
"""

MIXED_OK = """
    import asyncio
    from pyflow import Task, Workflow

    async def fetch(inputs, params):
        await asyncio.sleep(0)
        return 20

    def double(inputs, params):
        return inputs["fetch"] * 2

    def build_workflow():
        wf = Workflow()
        wf.add_task(Task("fetch", fetch))
        wf.add_task(Task("double", double, frozenset({"fetch"})))
        return wf
"""

FAILING = """
    from pyflow import Task, Workflow

    def boom(inputs, params):
        raise ValueError("kaboom")

    def never(inputs, params):
        raise AssertionError("nie powinno się wykonać")

    def fine(inputs, params):
        return "ok"

    def build_workflow():
        wf = Workflow()
        wf.add_task(Task("bad", boom, retries=1))
        wf.add_task(Task("child", never, frozenset({"bad"})))
        wf.add_task(Task("good", fine))
        return wf
"""


def write(tmp_path: Path, source: str, name: str = "wf.py") -> Path:
    path = tmp_path / name
    path.write_text(textwrap.dedent(source), encoding="utf-8")
    return path


def cli(*args) -> int:
    return main([str(a) for a in args])



def test_validate_success_for_example(capsys):
    assert cli("validate", SALES) == EXIT_OK
    out = capsys.readouterr().out
    assert "OK" in out and "4" in out



def test_plan_shows_layers(tmp_path, capsys):
    assert cli("plan", write(tmp_path, DIAMOND)) == EXIT_OK
    assert capsys.readouterr().out.splitlines() == [
        "Plan wykonania: warstw: 3, zadań: 4",
        "Warstwa 1: extract",
        "Warstwa 2: clean_a, clean_b",
        "Warstwa 3: report",
    ]


def test_plan_order_option(tmp_path, capsys):
    assert cli("plan", write(tmp_path, DIAMOND), "--order") == EXIT_OK
    assert capsys.readouterr().out.strip() == "Kolejność: extract -> clean_a -> clean_b -> report"



def test_run_example_writes_expected_report(tmp_path, monkeypatch, capsys):
    out_file = tmp_path / "report.json"
    monkeypatch.setenv("PYFLOW_REPORT", str(out_file))
    assert cli("run", SALES, "--max-concurrency", "4") == EXIT_OK
    out = capsys.readouterr().out
    for name in ("read_csv", "clean", "aggregate", "write_report"):
        assert name in out
    assert out.count("SUCCEEDED") == 4 and "SUKCES" in out
    expected = json.loads((EXAMPLES / "expected_report.json").read_text(encoding="utf-8"))
    assert json.loads(out_file.read_text(encoding="utf-8")) == expected


def test_run_mixed_sync_and_async_functions(tmp_path, capsys):
    assert cli("run", write(tmp_path, MIXED_OK)) == EXIT_OK
    out = capsys.readouterr().out
    assert "SUCCEEDED fetch" in out and "SUCCEEDED double" in out


def test_run_report_option_prints_full_report(tmp_path, capsys):
    assert cli("run", write(tmp_path, MIXED_OK), "--report") == EXIT_OK
    assert "Raport wykonania PyFlow" in capsys.readouterr().out


@pytest.mark.parametrize("bad", ["0", "-3", "abc"])
def test_run_rejects_invalid_max_concurrency(tmp_path, capsys, bad):
    assert cli("run", write(tmp_path, MIXED_OK), "--max-concurrency", bad) == EXIT_USAGE
    assert "max-concurrency" in capsys.readouterr().err


def test_failed_run_gives_nonzero_exit_and_concise_message(tmp_path, capsys):
    assert cli("run", write(tmp_path, FAILING)) == EXIT_RUN_FAILED
    captured = capsys.readouterr()
    assert "FAILED    bad (próby: 2)" in captured.out
    assert "SKIPPED   child (pominięte przez: bad)" in captured.out
    assert "SUCCEEDED good" in captured.out  # niezależna gałąź dokończona
    assert "PORAŻKA" in captured.out
    assert "ValueError: kaboom" in captured.err and "bad" in captured.err
    assert "Traceback" not in captured.err  # zwięzły komunikat bez śladu stosu



def test_missing_file(tmp_path, capsys):
    assert cli("validate", tmp_path / "nie_ma.py") == EXIT_LOAD_ERROR
    err = capsys.readouterr().err
    assert "Nie znaleziono pliku" in err and "Traceback" not in err
    assert len(err.strip().splitlines()) == 1


def test_not_a_python_file(tmp_path, capsys):
    path = tmp_path / "wf.txt"
    path.write_text("x", encoding="utf-8")
    assert cli("validate", path) == EXIT_LOAD_ERROR
    assert ".py" in capsys.readouterr().err


def test_module_without_build_workflow(tmp_path, capsys):
    assert cli("validate", write(tmp_path, "x = 1\n")) == EXIT_LOAD_ERROR
    assert "build_workflow" in capsys.readouterr().err


def test_module_raising_on_import(tmp_path, capsys):
    assert cli("validate", write(tmp_path, "raise RuntimeError('zepsuty modul')\n")) == EXIT_LOAD_ERROR
    err = capsys.readouterr().err
    assert "RuntimeError" in err and "zepsuty modul" in err and "Traceback" not in err


def test_module_with_syntax_error(tmp_path, capsys):
    assert cli("validate", write(tmp_path, "def broken(:\n")) == EXIT_LOAD_ERROR
    assert "SyntaxError" in capsys.readouterr().err


def test_build_workflow_raising_unexpected_error(tmp_path, capsys):
    source = "def build_workflow():\n    raise KeyError('brak')\n"
    assert cli("validate", write(tmp_path, source)) == EXIT_LOAD_ERROR
    assert "build_workflow" in capsys.readouterr().err


def test_build_workflow_returning_wrong_type(tmp_path, capsys):
    assert cli("validate", write(tmp_path, "def build_workflow():\n    return 42\n")) == EXIT_LOAD_ERROR
    assert "Workflow" in capsys.readouterr().err


@pytest.mark.parametrize("command", ["validate", "plan", "run"])
def test_missing_dependency_is_invalid_workflow(tmp_path, capsys, command):
    source = """
        from pyflow import Task, Workflow

        def build_workflow():
            wf = Workflow()
            wf.add_task(Task("a", lambda i, p: 1, frozenset({"ghost"})))
            return wf
    """
    assert cli(command, write(tmp_path, source)) == EXIT_INVALID_WORKFLOW
    err = capsys.readouterr().err
    assert "ghost" in err and "Traceback" not in err


def test_cycle_is_invalid_workflow(tmp_path, capsys):
    source = """
        from pyflow import Task, Workflow

        def build_workflow():
            wf = Workflow()
            wf.add_task(Task("a", lambda i, p: 1, frozenset({"b"})))
            wf.add_task(Task("b", lambda i, p: 1, frozenset({"a"})))
            return wf
    """
    assert cli("validate", write(tmp_path, source)) == EXIT_INVALID_WORKFLOW
    assert "cykl" in capsys.readouterr().err


def test_task_definition_error_inside_build_workflow(tmp_path, capsys):
    source = """
        from pyflow import Task, Workflow

        def build_workflow():
            wf = Workflow()
            wf.add_task(Task("", lambda i, p: 1))
            return wf
    """
    assert cli("validate", write(tmp_path, source)) == EXIT_INVALID_WORKFLOW
    assert "Nazwa" in capsys.readouterr().err



def test_no_command_is_usage_error(capsys):
    assert main([]) == EXIT_USAGE
    assert "usage" in capsys.readouterr().err.lower()


def test_help_and_version(capsys):
    assert main(["--help"]) == EXIT_OK
    out = capsys.readouterr().out
    assert "validate" in out and "plan" in out and "run" in out
    assert main(["--version"]) == EXIT_OK
    assert "pyflow" in capsys.readouterr().out



def test_verbose_levels(tmp_path, capsys):
    path = write(tmp_path, FAILING)

    cli("run", path)
    quiet = capsys.readouterr().err
    assert "INFO" not in quiet and "DEBUG" not in quiet

    cli("run", path, "-v")
    info = capsys.readouterr().err
    assert "INFO pyflow.async_engine" in info and "ponowienie" in info
    assert "DEBUG" not in info and "Traceback" not in info

    cli("run", path, "-vv")
    debug = capsys.readouterr().err
    assert "DEBUG pyflow.async_engine" in debug and "próba 1/2" in debug
    assert "Traceback" in debug  # pełne szczegóły awarii tylko w logu DEBUG
    assert "ValueError: kaboom" in debug


def test_logging_handler_is_removed_after_call(tmp_path):
    import logging

    before = list(logging.getLogger("pyflow").handlers)
    cli("validate", write(tmp_path, DIAMOND), "-vv")
    assert logging.getLogger("pyflow").handlers == before



def run_process(*args, env_extra=None):
    env = {**os.environ, "PYTHONIOENCODING": "utf-8", **(env_extra or {})}
    return subprocess.run(
        [sys.executable, "-m", "pyflow", *map(str, args)],
        capture_output=True, text=True, encoding="utf-8", env=env, timeout=60,
    )


def test_process_help_works():
    proc = run_process("--help")
    assert proc.returncode == 0 and "validate" in proc.stdout


def test_process_run_example(tmp_path):
    out_file = tmp_path / "report.json"
    proc = run_process("run", SALES, "--max-concurrency", "2", env_extra={"PYFLOW_REPORT": str(out_file)})
    assert proc.returncode == 0, proc.stderr
    assert "SUKCES" in proc.stdout
    expected = json.loads((EXAMPLES / "expected_report.json").read_text(encoding="utf-8"))
    assert json.loads(out_file.read_text(encoding="utf-8")) == expected


def test_process_exit_codes(tmp_path):
    assert run_process("validate", tmp_path / "nie_ma.py").returncode == EXIT_LOAD_ERROR
    assert run_process("run", write(tmp_path, FAILING)).returncode == EXIT_RUN_FAILED
    assert run_process("run", SALES, "--max-concurrency", "0").returncode == EXIT_USAGE


def test_console_script_is_registered():
    # wymaga zainstalowanego pakietu: pip install -e ".[dev]"
    found = [e for e in entry_points(group="console_scripts") if e.name == "pyflow"]
    assert found and found[0].value == "pyflow.cli:main"