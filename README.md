# PyFlow

Biblioteka i narzędzie wiersza poleceń do definiowania i uruchamiania
przepływów danych: zadania, zależności, walidacja DAG, deterministyczny plan,
wykonanie synchroniczne i asynchroniczne (współbieżność, retry, timeout).

## Instalacja

Wymagany Python 3.11+.

**Użytkownik** (zwykła instalacja z katalogu projektu lub z GitHuba):

```bash
pip install .
# albo: pip install git+https://github.com/LitvinenkoYehor/pyflow.git
pyflow --help
```

**Deweloper** (tryb editable + pytest + mypy):

```bash
python -m venv .venv
# Windows (PowerShell): .venv\Scripts\Activate.ps1
# Linux/Mac:            source .venv/bin/activate
pip install -e ".[dev]"
```

## Szybki start

Z katalogu głównego repozytorium (po instalacji):

```bash
pyflow validate examples/sales_workflow.py
pyflow plan examples/sales_workflow.py
pyflow run examples/sales_workflow.py --max-concurrency 4
```

Oczekiwany wynik `run` (czasy nie są wypisywane w zwykłym trybie):

```
SUCCEEDED read_csv
SUCCEEDED clean
SUCCEEDED aggregate
SUCCEEDED write_report
Przebieg: SUKCES (zakończone sukcesem: 4/4)
```

Raport JSON trafia do `examples/report.json` (plik ignorowany przez git);
oczekiwana zawartość jest w `examples/expected_report.json`. Inną ścieżkę
wyjściową można ustawić zmienną środowiskową `PYFLOW_REPORT`.

## CLI

| Polecenie | Działanie |
|---|---|
| `pyflow validate PLIK` | ładuje plik, buduje workflow i sprawdza definicję (brakujące zależności, cykle) |
| `pyflow plan PLIK` | pokazuje warstwy wykonania (`--order`: jedna kolejność topologiczna) |
| `pyflow run PLIK` | uruchamia workflow; `--max-concurrency N` (domyślnie 4, N >= 1), `--report` dodaje raport z czasami |

Wspólna opcja `-v` / `--verbose` (po nazwie polecenia): `-v` = logi INFO,
`-vv` = DEBUG (w tym pełny ślad stosu błędów zadań). Logi idą na stderr,
wynik poleceń na stdout. Zwykły przebieg pokazuje tylko zwięzłe podsumowanie.

`python -m pyflow ...` działa tak samo jak `pyflow ...`.

### Kody wyjścia

| Kod | Znaczenie |
|---|---|
| 0 | sukces |
| 1 | `run`: przebieg zakończony, ale co najmniej jedno zadanie zawiodło |
| 2 | błędne argumenty (np. `--max-concurrency 0`, brak polecenia) |
| 3 | nie udało się załadować pliku (brak pliku, błąd importu, brak `build_workflow()`, zły typ wyniku) |
| 4 | niepoprawna definicja workflowu (brakująca zależność, cykl, błędne zadanie) |
| 130 | przerwano (Ctrl+C) |

Komunikaty błędów są jednoliniowe i zaczynają się od `BŁĄD:`, bez śladu stosu.

## Format definicji workflowu

Plik `.py` musi udostępniać funkcję `build_workflow()` bez argumentów,
zwracającą `Workflow`:

```python
from pyflow import Task, Workflow

def extract(inputs, params):            # funkcja zadania: function(inputs, params)
    return [1, 2, 3]

def total(inputs, params):
    return sum(inputs["extract"])       # inputs: wyniki BEZPOŚREDNICH zależności

def build_workflow() -> Workflow:
    wf = Workflow()
    wf.add_task(Task("extract", extract, retries=2, timeout=5.0))
    wf.add_task(Task("total", total, frozenset({"extract"})))
    return wf
```

`Task(name, function, dependencies=frozenset(), params={}, description="", retries=0, timeout=None)`

- `inputs` to mapowanie tylko do odczytu: nazwa zależności -> jej wynik.
- `params` to konfiguracja zadania (kopia tylko do odczytu).
- `retries` to liczba DODATKOWYCH prób (łącznie `retries + 1`), `timeout` to sekundy na jedną próbę.
- Funkcje mogą być zwykłe (`def`) albo asynchroniczne (`async def`).
- Plik jest wykonywany jak zwykły kod Pythona: ładuj tylko zaufane pliki.
  Katalog pliku jest na czas ładowania dodany do `sys.path`.

## API w Pythonie

```python
import asyncio
from pyflow import async_run, format_report, run

result = run(workflow)                                   # synchronicznie
result = asyncio.run(async_run(workflow, max_concurrency=4))  # asynchronicznie

result.outputs       # nazwa zadania -> zwrócona wartość
result.task_states   # nazwa zadania -> TaskState (status, czasy, attempts, error)
result.succeeded     # True, gdy wszystkie zadania zakończyły się sukcesem
print(format_report(result))
```

`async_run(workflow, max_concurrency=4, *, retry_policy=None, sleep=None, raise_on_failure=False)`.
Polityki opóźnień: `ExponentialBackoff` (domyślna, `base_delay * 2**attempt`),
`FixedDelay`, `JitterBackoff` (generator losowy wstrzykiwany, np.
`JitterBackoff(0.1, rng=random.Random(1))`). W testach można podać własne `sleep=`.

## Semantyka wyników i błędów

Statusy zadań: `PENDING`, `RUNNING`, `SUCCEEDED`, `FAILED`, `SKIPPED`, `CANCELLED`.

- **Polityka błędów:** po ostatecznej awarii zadanie ma `FAILED`, a jego
  następniki (także pośrednie) `SKIPPED` z `skipped_because`; ich funkcje nie są
  wywoływane. Zadania niezależne od uszkodzonej gałęzi są DOKOŃCZONE (bez fail-fast).
- **Błąd zadania:** `state.error` to `TaskExecutionError` (`task_name`, `attempts`,
  `original`), a oryginalny wyjątek jest w `__cause__`. `raise_on_failure=True`
  dodatkowo rzuca ten błąd po zakończeniu przebiegu.
- **Retry/timeout:** `timeout` ogranicza jedną próbę; przekroczenie to `TimeoutError`
  zapisany w `state.attempt_errors` i traktowany jak błąd wykonania. Ponawiane są
  tylko błędy wykonania i timeouty, nigdy błędy definicji workflowu.
- **Cancellation:** `CancelledError` nie jest zamieniany na zwykłą awarię: zadanie
  ma `CANCELLED`, nie ma retry, pozostałe zadania warstwy są anulowane, a wyjątek
  wychodzi z `async_run`.
- **Współbieżność:** warstwy z `execution_layers` idą po kolei, zadania jednej
  warstwy równolegle, nie więcej niż `max_concurrency` naraz (semafor obejmuje
  wszystkie próby i opóźnienia backoffu). Funkcje synchroniczne działają w wątkach
  (`asyncio.to_thread`), więc nie blokują pętli zdarzeń; dekoratory zwracające
  coroutine są rozpoznawane po wyniku (awaitable).

## Przykład CSV -> JSON

`examples/sales_workflow.py`: `read_csv` -> `clean` -> `aggregate` -> `write_report`.
Wejście: `examples/data/sales.csv` (9 wierszy, w tym 3 niepoprawne: tekst zamiast
liczby, pusty region, ujemna ilość). Wynik (`examples/expected_report.json`):

```json
{
  "rejected_rows": 3,
  "revenue_by_region": {"East": 600.0, "North": 6500.0, "South": 5401.5, "West": 480.0},
  "total_revenue": 12981.5,
  "valid_rows": 6
}
```

Przykład jest deterministyczny i nie używa sieci. `examples/async_demo.py`
pokazuje retry, timeout i mieszanie funkcji sync/async.

## Testy

```bash
python -m pytest        # testy jednostkowe i integracyjne (w tym CLI), bez sieci
python -m mypy          # opcjonalnie: ścisła kontrola typów (konfiguracja w pyproject.toml)
```

Test `test_console_script_is_registered` wymaga zainstalowanego pakietu
(`pip install -e ".[dev]"`).

## Architektura i uzasadnienie

```
src/pyflow/
  models.py        Task (niemutowalny dataclass) i Workflow (rejestr zadań, walidacja)
  graph.py         algorytm Kahna: warstwy i kolejność topologiczna
  results.py       TaskStatus, TaskState, RunResult
  errors.py        WorkflowValidationError, WorkflowLoadError, TaskExecutionError
  engine.py        run(): silnik synchroniczny
  async_engine.py  async_run(): warstwy równolegle, semafor, timeout, retry
  retry.py         polityki opóźnień (RetryPolicy)
  report.py        format_report(): tekstowy raport (tylko czyta wynik)
  loader.py        ładowanie build_workflow() z pliku .py
  cli.py           argparse: validate / plan / run, logowanie, kody wyjścia
```

- **Rozdział warstw:** model i graf nie wywołują funkcji użytkownika; silniki
  korzystają z publicznego planera; CLI korzysta tylko z publicznego API biblioteki.
- **Jedna semantyka wyników:** `run` i `async_run` zwracają ten sam `RunResult`,
  a raport i CLI jedynie go czytają.
- **Wstrzykiwane zależności** (`sleep`, `retry_policy`, `rng`) dają deterministyczne
  testy bez realnego czekania i bez sieci.
- **Tylko biblioteka standardowa** w czasie działania (`argparse`, `asyncio`,
  `logging`); zależności deweloperskie to `pytest` i `mypy`.

### Algorytm i złożoność

Algorytm Kahna: liczymy stopień wejściowy każdego zadania, zadania z zerem zależności
tworzą pierwszą warstwę, po jej "wykonaniu" zmniejszamy liczniki następników itd.
Jeśli nie wszystkie zadania zostały przetworzone, w grafie jest cykl
(`WorkflowValidationError`). Złożoność: O(V + E) dla grafu i O(V log V) dla
sortowania nazw w warstwach (deterministyczny, alfabetyczny wynik).

## Znane ograniczenia

- Funkcji synchronicznej działającej w wątku nie da się przerwać: po timeoucie
  silnik przestaje na nią czekać, ale wątek dokończy pracę.
- Wrapper `async def`, który w środku blokuje (np. `time.sleep`), zablokuje pętlę
  zdarzeń; tego nie da się wykryć.
- Wątki nie dają równoległości dla zadań ograniczonych przez CPU (GIL); brak
  wykonania wieloprocesowego.
- Synchroniczne `run` ignoruje `retries` i `timeout` (to funkcje `async_run`, którego używa CLI).
- Retry ponawia całe zadanie: zadania z efektami ubocznymi powinny być idempotentne.
- Wyniki trzymane są w pamięci; brak zapisu stanu i wznawiania przebiegu.
- CLI ładuje wyłącznie pliki `.py` (nie nazwy modułów) i wykonuje je jako kod:
  używaj tylko zaufanych plików. Opcja `-v` jest dostępna po nazwie polecenia
  (`pyflow run PLIK -v`).