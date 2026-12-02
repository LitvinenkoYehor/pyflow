# PyFlow

Biblioteka do definiowania przepływów danych: zadania, zależności,
walidacja DAG i deterministyczny plan wykonania.

## Instalacja

```bash
python -m venv .venv
# Windows: .venv\Scripts\Activate.ps1
# Linux/Mac: source .venv/bin/activate
pip install -e ".[dev]"
```

## Testy

```bash
python -m pytest
```

## Przykład

```python
from pyflow import Task, Workflow, execution_layers, topological_order

wf = Workflow()
wf.add_task(Task("extract", lambda inputs, params: [1, 2, 3]))
wf.add_task(Task("clean_a", lambda i, p: None, frozenset({"extract"})))
wf.add_task(Task("clean_b", lambda i, p: None, frozenset({"extract"})))
wf.add_task(Task("report", lambda i, p: None, frozenset({"clean_a", "clean_b"})))

wf.validate()
print(topological_order(wf))  # ['extract', 'clean_a', 'clean_b', 'report']
print(execution_layers(wf))   # [['extract'], ['clean_a', 'clean_b'], ['report']]
```

## Algorytm i złożoność

Użyto algorytmu Kahna. Dla każdego zadania liczony jest stopień wejściowy
(liczba zależności); zadania z zerem zależności tworzą pierwszą warstwę,
po jej "wykonaniu" zmniejszamy liczniki zależnych zadań i tak powstają
kolejne warstwy. Jeśli nie wszystkie zadania zostały przetworzone, w grafie
jest cykl i zgłaszany jest `WorkflowValidationError`.

Złożoność: O(V + E) dla przetwarzania grafu oraz O(V log V) dla sortowania
nazw w warstwach (V - liczba zadań, E - liczba zależności).
Sortowanie alfabetyczne w warstwie zapewnia deterministyczny wynik.

## Silnik wykonawczy (Laboratorium 2)

```python
from pyflow import run, format_report

result = run(workflow)
result.outputs       # nazwa zadania -> zwrócona wartość
result.task_states   # nazwa zadania -> TaskState (status, czasy, błąd)
result.succeeded     # True, gdy wszystkie zadania zakończyły się sukcesem
print(format_report(result))  # raport tekstowy z czasami
```

### Kontrakt funkcji zadania

Każda funkcja ma postać `function(inputs, params)`. `inputs` to mapowanie
(tylko do odczytu) `nazwa bezpośredniej zależności -> jej wynik`; `params`
to konfiguracja zadania. Funkcje są synchroniczne.

### Statusy

`PENDING` (jeszcze nie uruchomione), `RUNNING`, `SUCCEEDED`, `FAILED`
(funkcja rzuciła wyjątek), `SKIPPED` (zadanie zależy od zadania, które nie
zakończyło się sukcesem).

### Polityka błędów

Po awarii zadanie dostaje `FAILED`, a jego następniki (także pośrednie)
`SKIPPED` – ich funkcje nie są wywoływane. Zadania niezależne od
uszkodzonej gałęzi są DOKOŃCZONE (nie ma fail-fast). Błąd jest zapisany w
`result.task_states[nazwa].error` jako `TaskExecutionError` z nazwą zadania
i oryginalnym wyjątkiem w `__cause__`. `run(wf, raise_on_failure=True)`
dodatkowo rzuca ten wyjątek po zakończeniu przebiegu.

### Przykład end-to-end

```bash
python examples/csv_report.py
```

Czyta `examples/data/sales.csv`, odrzuca niepoprawne rekordy, agreguje
przychód po regionach i zapisuje `examples/report.json`.

## Współbieżność, retry i timeout (Laboratorium 3)

```python
import asyncio
from pyflow import Task, Workflow, async_run, format_report

async def fetch(inputs, params):      # funkcja asynchroniczna: jest oczekiwana (await)
    await asyncio.sleep(0.1)
    return "dane"

def clean(inputs, params):            # funkcja synchroniczna: idzie do wątku roboczego
    return inputs["fetch"].upper()

wf = Workflow()
wf.add_task(Task("fetch", fetch, retries=2, timeout=1.0))
wf.add_task(Task("clean", clean, frozenset({"fetch"})))

result = asyncio.run(async_run(wf, max_concurrency=4))
print(format_report(result))
```

`async_run(workflow, max_concurrency=4, *, retry_policy=None, sleep=None, raise_on_failure=False)`
zwraca ten sam `RunResult` co `run`. `Task` ma dwa nowe pola: `retries` (liczba
DODATKOWYCH prób, domyślnie 0) i `timeout` (sekundy na jedną próbę albo `None`).
`TaskState` zawiera `attempts` (ile razy wywołano funkcję) i `attempt_errors`
(błąd każdej nieudanej próby, także timeoutu).

### Jak działa wykonanie

- Warstwy z `execution_layers` są wykonywane po kolei; zadania jednej warstwy
  startują równolegle (`asyncio.TaskGroup`), a kolejna warstwa rusza dopiero po
  zakończeniu poprzedniej.
- `max_concurrency` (>= 1, inaczej `ValueError`) ogranicza liczbę aktywnych
  zadań przez `asyncio.Semaphore`. Semafor obejmuje cały czas zadania: wszystkie
  jego próby oraz opóźnienia backoffu.
- Wyniki trafiają do słownika w pętli zdarzeń (jeden wątek, osobny klucz na
  zadanie), więc nie ma wyścigów; globalnego stanu nie ma.

### Rozpoznawanie funkcji (sync / async)

1. `async def`, `functools.partial(async def)` i obiekt z `async def __call__`
   są rozpoznawane przez `inspect.iscoroutinefunction` i oczekiwane (`await`).
2. Cała reszta jest traktowana jako synchroniczna i uruchamiana przez
   `asyncio.to_thread`, więc nie blokuje event loopa.
3. Dekorator owijający `async def` zwykłą funkcją (np. `functools.wraps`) nie
   jest rozpoznawalny po podpisie. Dlatego jeśli wywołanie w wątku zwróci obiekt
   awaitable, silnik go oczekuje. Ograniczenie: `async def`-wrapper, który
   w środku blokuje (np. `time.sleep`), zablokuje pętlę - tego nie da się wykryć.
4. Funkcji synchronicznej działającej w wątku nie da się przerwać. Po timeoucie
   silnik przestaje na nią czekać (próba jest nieudana), ale wątek dokończy pracę.

### Timeout i retry

- `timeout` ogranicza JEDNĄ próbę (`asyncio.timeout`). Przekroczenie to
  `TimeoutError` zapisany w `attempt_errors` i traktowany jak błąd wykonania.
- Łącznie jest `retries + 1` prób. Ponawiane są tylko błędy wykonania i timeouty.
  Błędy definicji (`WorkflowValidationError`, zły `max_concurrency`) są zgłaszane
  przed startem i nigdy nie są ponawiane.
- Opóźnienie między próbami daje `RetryPolicy`: domyślnie `ExponentialBackoff`
  (`base_delay * 2**attempt`), dodatkowo `FixedDelay` i `JitterBackoff`
  (generator losowy wstrzykiwany: `JitterBackoff(0.1, rng=random.Random(1))`).
  W testach podajemy własne `sleep=` (bez realnego czekania).
- Po wyczerpaniu prób zadanie ma status `FAILED`, a `state.error` to
  `TaskExecutionError` (`task_name`, `attempts`, `__cause__` = ostatni błąd).

### Cancellation

`CancelledError` nie jest łapany jako zwykły błąd: zadanie dostaje status
`CANCELLED`, nie ma retry ani backoffu, pozostałe zadania warstwy są anulowane,
a wyjątek wychodzi z `async_run` do wywołującego. Zależne warstwy nie startują.

### Polityka błędów

Bez zmian względem Lab 2: po ostatecznej awarii następniki (także pośrednie)
mają `SKIPPED` i `skipped_because`, a niezależne gałęzie są dokańczane.
Synchroniczne `run` ignoruje `retries` i `timeout` (to funkcje silnika async).

### Przykład i testy

```bash
python examples/async_demo.py
python -m pytest
```