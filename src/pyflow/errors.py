class WorkflowValidationError(ValueError):
    """Niepoprawna definicja zadania lub workflow."""


class WorkflowLoadError(RuntimeError):
    """Nie udało się załadować pliku workflowu (brak pliku, błąd importu itp.)."""


class TaskExecutionError(RuntimeError):
    """Zadanie zakończyło się błędem podczas wykonania.

    Oryginalny wyjątek jest dostępny jako ``original`` oraz ``__cause__``.
    """

    def __init__(
        self, task_name: str, original: BaseException, attempts: int = 1
    ) -> None:
        suffix = f" (próby: {attempts})" if attempts > 1 else ""
        super().__init__(
            f"Zadanie '{task_name}' zakończyło się błędem: "
            f"{type(original).__name__}: {original}{suffix}"
        )
        self.task_name = task_name
        self.original = original
        self.attempts = attempts