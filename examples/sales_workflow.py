"""Przykładowy workflow dla CLI: CSV -> czyszczenie -> agregacja -> raport JSON.

    pyflow validate examples/sales_workflow.py
    pyflow plan     examples/sales_workflow.py
    pyflow run      examples/sales_workflow.py --max-concurrency 4

Wynik: examples/report.json (albo ścieżka z zmiennej środowiskowej PYFLOW_REPORT).
Oczekiwany wynik: examples/expected_report.json. Bez dostępu do sieci.
"""
from __future__ import annotations

import os
from pathlib import Path

from csv_report import aggregate, clean, read_csv, write_report
from pyflow import Task, Workflow

HERE = Path(__file__).parent


def build_workflow() -> Workflow:
    csv_path = HERE / "data" / "sales.csv"
    output_path = Path(os.environ.get("PYFLOW_REPORT", HERE / "report.json"))

    wf = Workflow()
    wf.add_task(Task("read_csv", read_csv, params={"path": str(csv_path)}, retries=1, timeout=10.0))
    wf.add_task(Task("clean", clean, frozenset({"read_csv"})))
    wf.add_task(Task("aggregate", aggregate, frozenset({"clean"})))
    wf.add_task(
        Task("write_report", write_report, frozenset({"clean", "aggregate"}),
             params={"output": str(output_path)})
    )
    return wf