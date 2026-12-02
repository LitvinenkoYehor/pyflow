"""Wiersz poleceń PyFlow: validate, plan, run."""
from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import sys
from collections.abc import Iterator, Sequence
from pathlib import Path

from pyflow import __version__
from pyflow.async_engine import DEFAULT_MAX_CONCURRENCY, async_run
from pyflow.errors import WorkflowLoadError, WorkflowValidationError
from pyflow.graph import execution_layers, topological_order
from pyflow.loader import load_workflow
from pyflow.models import Workflow
from pyflow.report import format_report
from pyflow.results import TaskStatus

EXIT_OK = 0 
EXIT_RUN_FAILED = 1  
EXIT_USAGE = 2 
EXIT_LOAD_ERROR = 3 
EXIT_INVALID_WORKFLOW = 4 
EXIT_INTERRUPTED = 130 

logger = logging.getLogger("pyflow.cli")


def _positive_int(text: str) -> int:
    try:
        value = int(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"oczekiwano liczby całkowitej, dostano: {text!r}") from None
    if value < 1:
        raise argparse.ArgumentTypeError(f"wartość musi być >= 1, dostano: {value}")
    return value


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="pyflow",
        description="PyFlow: walidacja, plan i uruchamianie workflowów (DAG zadań).",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")

    common = argparse.ArgumentParser(add_help=False)
    common.add_argument(
        "workflow_file", type=Path, metavar="PLIK",
        help="plik .py z funkcją build_workflow(), która zwraca Workflow",
    )
    common.add_argument(
        "-v", "--verbose", action="count", default=0,
        help="więcej logów diagnostycznych na stderr (-v: INFO, -vv: DEBUG)",
    )

    sub = parser.add_subparsers(dest="command", required=True, metavar="POLECENIE")
    sub.add_parser("validate", parents=[common], help="sprawdź definicję workflowu")

    plan = sub.add_parser("plan", parents=[common], help="pokaż plan wykonania")
    plan.add_argument(
        "--order", action="store_true",
        help="pokaż jedną kolejność topologiczną zamiast warstw",
    )

    run = sub.add_parser("run", parents=[common], help="uruchom workflow")
    run.add_argument(
        "--max-concurrency", type=_positive_int, default=DEFAULT_MAX_CONCURRENCY, metavar="N",
        help=f"maksymalna liczba jednocześnie działających zadań (domyślnie {DEFAULT_MAX_CONCURRENCY})",
    )
    run.add_argument(
        "--report", action="store_true",
        help="dodatkowo wypisz pełny raport z czasami wykonania",
    )
    return parser


def _error(message: str) -> None:
    print(f"BŁĄD: {message}", file=sys.stderr)


@contextlib.contextmanager
def _logging_to_stderr(verbosity: int) -> Iterator[None]:
    """Na czas jednego wywołania podłącz logger 'pyflow' do stderr."""
    level = logging.WARNING if verbosity <= 0 else logging.INFO if verbosity == 1 else logging.DEBUG
    pyflow_logger = logging.getLogger("pyflow")
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(logging.Formatter("%(levelname)s %(name)s: %(message)s"))
    old_level, old_propagate = pyflow_logger.level, pyflow_logger.propagate
    pyflow_logger.addHandler(handler)
    pyflow_logger.setLevel(level)
    pyflow_logger.propagate = False
    try:
        yield
    finally:
        pyflow_logger.removeHandler(handler)
        pyflow_logger.setLevel(old_level)
        pyflow_logger.propagate = old_propagate


def _make_streams_tolerant() -> None:
    """Nie przewracaj się na znakach, których kodowanie konsoli nie obsługuje."""
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is not None:
            try:
                reconfigure(errors="replace")
            except (ValueError, OSError):
                pass


def _cmd_validate(workflow: Workflow) -> int:
    print(f"OK: workflow jest poprawny (liczba zadań: {len(workflow.tasks)})")
    return EXIT_OK


def _cmd_plan(workflow: Workflow, as_order: bool) -> int:
    if as_order:
        print("Kolejność: " + " -> ".join(topological_order(workflow)))
        return EXIT_OK
    layers = execution_layers(workflow)
    print(f"Plan wykonania: warstw: {len(layers)}, zadań: {len(workflow.tasks)}")
    for number, layer in enumerate(layers, start=1):
        print(f"Warstwa {number}: {', '.join(layer)}")
    return EXIT_OK


def _cmd_run(workflow: Workflow, max_concurrency: int, show_report: bool) -> int:
    try:
        result = asyncio.run(async_run(workflow, max_concurrency=max_concurrency))
    except (KeyboardInterrupt, asyncio.CancelledError):
        _error("Przerwano wykonanie.")
        return EXIT_INTERRUPTED

    for name in result.order:
        state = result.task_states[name]
        line = f"{state.status.value:<9} {name}"
        if state.attempts > 1:
            line += f" (próby: {state.attempts})"
        if state.skipped_because:
            line += f" (pominięte przez: {', '.join(state.skipped_because)})"
        print(line)

    for name in result.order:
        error = result.task_states[name].error
        if error is not None:
            _error(str(error))
            logger.debug("Szczegóły awarii zadania '%s'", name, exc_info=error.original)

    if show_report:
        print(format_report(result))

    succeeded = sum(1 for s in result.task_states.values() if s.status is TaskStatus.SUCCEEDED)
    verdict = "SUKCES" if result.succeeded else "PORAŻKA"
    print(f"Przebieg: {verdict} (zakończone sukcesem: {succeeded}/{len(result.order)})")
    return EXIT_OK if result.succeeded else EXIT_RUN_FAILED


def main(argv: Sequence[str] | None = None) -> int:
    """Punkt wejścia CLI. Zwraca kod wyjścia (nie wywołuje sys.exit)."""
    _make_streams_tolerant()
    parser = build_parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:  # argparse: 
        return exc.code if isinstance(exc.code, int) else EXIT_USAGE

    with _logging_to_stderr(args.verbose):
        try:
            workflow = load_workflow(args.workflow_file)
            workflow.validate()
        except WorkflowLoadError as exc:
            logger.debug("Szczegóły błędu ładowania", exc_info=exc)
            _error(str(exc))
            return EXIT_LOAD_ERROR
        except WorkflowValidationError as exc:
            logger.debug("Szczegóły błędu walidacji", exc_info=exc)
            _error(f"Niepoprawny workflow: {exc}")
            return EXIT_INVALID_WORKFLOW

        logger.info("Załadowano workflow z %s (zadań: %d)", args.workflow_file, len(workflow.tasks))
        if args.command == "validate":
            return _cmd_validate(workflow)
        if args.command == "plan":
            return _cmd_plan(workflow, args.order)
        return _cmd_run(workflow, args.max_concurrency, args.report)


if __name__ == "__main__":
    sys.exit(main())