"""Ładowanie definicji workflowu z pliku .py (funkcja build_workflow())."""
from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

from pyflow.errors import WorkflowLoadError, WorkflowValidationError
from pyflow.models import Workflow

BUILD_FUNCTION = "build_workflow"


def load_workflow(path: Path) -> Workflow:
    """Załaduj plik ``path`` i zwróć wynik jego funkcji ``build_workflow()``.

    - brak pliku / zły plik / błąd importu / brak funkcji / zły typ wyniku
      -> ``WorkflowLoadError``;
    - niepoprawna definicja zgłoszona przez ``build_workflow()`` (np. zadanie
      bez nazwy) -> ``WorkflowValidationError`` (bez zmian).

    UWAGA: plik jest wykonywany jako zwykły kod Pythona - ładuj tylko zaufane pliki.
    Katalog pliku jest na czas ładowania dodany do ``sys.path``, więc plik może
    importować moduły leżące obok niego.
    """
    path = Path(path)
    if not path.exists():
        raise WorkflowLoadError(f"Nie znaleziono pliku: {path}")
    if not path.is_file():
        raise WorkflowLoadError(f"To nie jest plik: {path}")
    if path.suffix != ".py":
        raise WorkflowLoadError(f"Oczekiwano pliku .py, dostano: {path}")

    module_name = f"_pyflow_workflow_{path.stem}"
    spec = importlib.util.spec_from_file_location(module_name, path)
    if spec is None or spec.loader is None:
        raise WorkflowLoadError(f"Nie można załadować modułu: {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    search_dir = str(path.resolve().parent)
    sys.path.insert(0, search_dir)
    try:
        try:
            spec.loader.exec_module(module)
        except Exception as exc:
            sys.modules.pop(module_name, None)
            raise WorkflowLoadError(
                f"Błąd podczas ładowania {path}: {type(exc).__name__}: {exc}"
            ) from exc

        factory = getattr(module, BUILD_FUNCTION, None)
        if not callable(factory):
            raise WorkflowLoadError(f"Plik {path} nie definiuje funkcji {BUILD_FUNCTION}()")
        try:
            workflow = factory()
        except WorkflowValidationError:
            raise
        except Exception as exc:
            raise WorkflowLoadError(
                f"{BUILD_FUNCTION}() zgłosiła wyjątek: {type(exc).__name__}: {exc}"
            ) from exc
    finally:
        try:
            sys.path.remove(search_dir)
        except ValueError:
            pass

    if not isinstance(workflow, Workflow):
        raise WorkflowLoadError(
            f"{BUILD_FUNCTION}() musi zwrócić Workflow, zwróciła: {type(workflow).__name__}"
        )
    return workflow