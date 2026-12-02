"""Testy Laboratorium 3: współbieżność, retry, timeout, cancellation.

Bez sieci i bez pytest-asyncio: każdy test sam wywołuje asyncio.run().
Czas kontrolujemy zdarzeniami (asyncio.Event / Barrier) i wstrzykniętym sleep.
"""
import asyncio
import functools
import random
import threading

import pytest

from pyflow import (
    ExponentialBackoff,
    FixedDelay,
    JitterBackoff,
    Task,
    TaskExecutionError,
    TaskStatus,
    Workflow,
    WorkflowValidationError,
    async_run,
    format_report,
    run,
)
from pyflow.async_engine import is_async_callable


def build(*tasks):
    wf = Workflow()
    for t in tasks:
        wf.add_task(t)
    return wf


def go(coro):
    """Uruchom coroutine z twardym limitem 5 s, żeby zawieszony test nie wisiał."""
    async def guarded():
        return await asyncio.wait_for(coro, timeout=5)
    return asyncio.run(guarded())


async def no_sleep(seconds):
    return None


def statuses(result):
    return {n: s.status for n, s in result.task_states.items()}


def test_task_defaults_and_validation():
    t = Task("a", lambda i, p: 1)
    assert t.retries == 0 and t.timeout is None
    for bad in (-1, 1.5, True):
        with pytest.raises(WorkflowValidationError):
            Task("a", lambda i, p: 1, retries=bad)
    for bad in (0, -1, float("inf"), float("nan"), "1"):
        with pytest.raises(WorkflowValidationError):
            Task("a", lambda i, p: 1, timeout=bad)


def test_empty_workflow():
    result = go(async_run(Workflow()))
    assert result.outputs == {} and result.task_states == {} and result.succeeded


def test_same_result_as_sync_run_for_sync_functions():
    def make():
        return build(
            Task("a", lambda i, p: 1),
            Task("b", lambda i, p: i["a"] + 1, frozenset({"a"})),
            Task("c", lambda i, p: i["a"] + p["x"], frozenset({"a"}), params={"x": 10}),
            Task("d", lambda i, p: i["b"] + i["c"], frozenset({"b", "c"})),
        )
    expected, actual = run(make()), go(async_run(make()))
    assert type(actual) is type(expected)
    assert actual.outputs == expected.outputs == {"a": 1, "b": 2, "c": 11, "d": 13}
    assert statuses(actual) == statuses(expected)
    assert actual.order == expected.order and actual.succeeded


def test_inputs_contain_only_direct_dependencies():
    seen = {}

    async def spy(inputs, params):
        seen.update(inputs)

    wf = build(
        Task("a", lambda i, p: 1),
        Task("b", lambda i, p: 2, frozenset({"a"})),
        Task("c", spy, frozenset({"b"})),
    )
    assert go(async_run(wf)).succeeded
    assert seen == {"b": 2}


def test_invalid_workflow_rejected_before_any_call():
    called = []
    wf = build(Task("a", lambda i, p: called.append(1), frozenset({"ghost"}), retries=3))
    with pytest.raises(WorkflowValidationError):
        go(async_run(wf))
    assert called == []


@pytest.mark.parametrize("bad", [0, -1, 1.5, True, None])
def test_invalid_max_concurrency(bad):
    with pytest.raises(ValueError):
        go(async_run(Workflow(), max_concurrency=bad))


def test_max_concurrency_is_respected():
    active = peak = 0

    async def work(inputs, params):
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        await asyncio.sleep(0.01)
        active -= 1

    wf = build(*(Task(f"t{i}", work) for i in range(6)))
    assert go(async_run(wf, max_concurrency=2)).succeeded
    assert peak == 2


def test_independent_tasks_really_run_in_parallel():
    async def scenario():
        barrier = asyncio.Barrier(3)

        async def meet(inputs, params):
            await barrier.wait()
            return "ok"

        wf = build(*(Task(n, meet) for n in "abc"))
        return await async_run(wf, max_concurrency=3)

    result = go(scenario())
    assert result.succeeded and result.outputs == {"a": "ok", "b": "ok", "c": "ok"}


def test_limit_one_makes_barrier_tasks_time_out():
    async def scenario():
        barrier = asyncio.Barrier(2)

        async def meet(inputs, params):
            await barrier.wait()

        wf = build(Task("a", meet, timeout=0.05), Task("b", meet, timeout=0.05))
        return await async_run(wf, max_concurrency=1)

    result = go(scenario())
    assert not result.succeeded


def test_dependent_layer_starts_after_previous_layer_finished():
    log = []

    def rec(name, delay):
        async def f(inputs, params):
            log.append(f"start:{name}")
            await asyncio.sleep(delay)
            log.append(f"end:{name}")
        return f

    wf = build(
        Task("extract", rec("extract", 0)),
        Task("clean_a", rec("clean_a", 0.03), frozenset({"extract"})),
        Task("clean_b", rec("clean_b", 0.01), frozenset({"extract"})),
        Task("report", rec("report", 0), frozenset({"clean_a", "clean_b"})),
    )
    assert go(async_run(wf, max_concurrency=5)).succeeded
    assert log[:2] == ["start:extract", "end:extract"]
    # clean_a i clean_b startują oba, zanim którekolwiek skończy (= równolegle)
    assert {"start:clean_a", "start:clean_b"} == set(log[2:4])
    # report rusza dopiero po zakończeniu OBU zadań poprzedniej warstwy
    assert log[-2:] == ["start:report", "end:report"]
    assert {"end:clean_a", "end:clean_b"} == set(log[4:6])


def test_sync_runs_in_worker_thread_and_async_in_event_loop_thread():
    idents = {}

    def sync_fn(inputs, params):
        idents["sync"] = threading.get_ident()

    async def async_fn(inputs, params):
        idents["async"] = threading.get_ident()

    async def scenario():
        idents["loop"] = threading.get_ident()
        return await async_run(build(Task("s", sync_fn), Task("a", async_fn)))

    assert go(scenario()).succeeded
    assert idents["async"] == idents["loop"]
    assert idents["sync"] != idents["loop"]


def test_blocking_sync_function_does_not_block_event_loop():
    flag = threading.Event()

    def blocking(inputs, params):
        return flag.wait(timeout=3)

    async def releaser(inputs, params):
        await asyncio.sleep(0)
        flag.set()

    result = go(async_run(build(Task("blocking", blocking), Task("releaser", releaser)), max_concurrency=2))
    assert result.outputs["blocking"] is True


def test_decorated_and_wrapped_callables():
    def sync_deco(fn):
        @functools.wraps(fn)
        def wrapper(inputs, params):
            return fn(inputs, params)
        return wrapper

    @sync_deco
    async def wrapped_async(inputs, params):
        return "wrapped-async"

    async def base(inputs, params):
        return params["x"]

    class CallableObject:
        async def __call__(self, inputs, params):
            return "callable-object"

    def logging_deco(fn):
        @functools.wraps(fn)
        def wrapper(inputs, params):
            return fn(inputs, params)
        return wrapper

    @logging_deco
    def wrapped_sync(inputs, params):
        return "wrapped-sync"

    assert is_async_callable(base)
    assert is_async_callable(functools.partial(base))
    assert is_async_callable(CallableObject())
    assert not is_async_callable(wrapped_sync)

    wf = build(
        Task("wrapped_async", wrapped_async),
        Task("partial", functools.partial(base), params={"x": "partial"}),
        Task("obj", CallableObject()),
        Task("wrapped_sync", wrapped_sync),
    )
    result = go(async_run(wf))
    assert result.outputs == {
        "wrapped_async": "wrapped-async",
        "partial": "partial",
        "obj": "callable-object",
        "wrapped_sync": "wrapped-sync",
    }


def flaky(fail_times, exc=ValueError("boom")):
    calls = []

    async def f(inputs, params):
        calls.append(1)
        if len(calls) <= fail_times:
            raise exc
        return "finally"
    f.calls = calls
    return f


def test_retry_succeeds_after_failures_with_exponential_backoff():
    sleeps = []

    async def fake_sleep(seconds):
        sleeps.append(seconds)

    f = flaky(2)
    result = go(async_run(
        build(Task("a", f, retries=2)),
        retry_policy=ExponentialBackoff(0.1), sleep=fake_sleep,
    ))
    state = result.task_states["a"]
    assert state.status is TaskStatus.SUCCEEDED and state.error is None
    assert state.attempts == 3 and len(f.calls) == 3
    assert len(state.attempt_errors) == 2
    assert sleeps == [0.1, 0.2]  # base_delay * 2**attempt
    assert result.outputs == {"a": "finally"}


def test_retries_exhausted_gives_failed_with_attempts_and_cause():
    f = flaky(99)
    result = go(async_run(build(Task("a", f, retries=2)), sleep=no_sleep))
    state = result.task_states["a"]
    assert state.status is TaskStatus.FAILED
    assert state.attempts == 3 == len(f.calls)  # retries + 1
    assert isinstance(state.error, TaskExecutionError)
    assert state.error.task_name == "a" and state.error.attempts == 3
    assert isinstance(state.error.__cause__, ValueError)
    assert not result.succeeded and result.outputs == {}


def test_no_retries_means_single_attempt():
    f = flaky(99)
    result = go(async_run(build(Task("a", f)), sleep=no_sleep))
    assert len(f.calls) == 1 and result.task_states["a"].attempts == 1


def test_sync_function_is_retried_too():
    calls = []

    def sometimes(inputs, params):
        calls.append(1)
        if len(calls) < 3:
            raise RuntimeError("not yet")
        return "ok"

    result = go(async_run(build(Task("a", sometimes, retries=5)), sleep=no_sleep))
    assert result.outputs == {"a": "ok"} and result.task_states["a"].attempts == 3


def test_failed_task_skips_dependents_but_independent_branch_finishes():
    called = []

    async def should_not_run(inputs, params):
        called.append("dependent")

    wf = build(
        Task("bad", flaky(99), retries=1),
        Task("dependent", should_not_run, frozenset({"bad"})),
        Task("deep", should_not_run, frozenset({"dependent"})),
        Task("good", lambda i, p: "fine"),
        Task("good_child", lambda i, p: i["good"] + "!", frozenset({"good"})),
    )
    result = go(async_run(wf, sleep=no_sleep))
    assert statuses(result) == {
        "bad": TaskStatus.FAILED,
        "dependent": TaskStatus.SKIPPED,
        "deep": TaskStatus.SKIPPED,
        "good": TaskStatus.SUCCEEDED,
        "good_child": TaskStatus.SUCCEEDED,
    }
    assert called == []
    assert result.task_states["dependent"].skipped_because == ("bad",)
    assert result.task_states["dependent"].attempts == 0
    assert result.outputs == {"good": "fine", "good_child": "fine!"}


def test_raise_on_failure():
    with pytest.raises(TaskExecutionError) as info:
        go(async_run(build(Task("bad", flaky(99))), raise_on_failure=True, sleep=no_sleep))
    assert info.value.task_name == "bad"


def test_semaphore_is_held_during_all_attempts_and_backoff():
    log = []

    async def slow_sleep(seconds):
        await asyncio.sleep(0)

    calls = []

    async def a(inputs, params):
        calls.append(1)
        log.append(f"A{len(calls)}")
        if len(calls) == 1:
            raise ValueError("first attempt fails")

    async def b(inputs, params):
        log.append("B")

    wf = build(Task("a", a, retries=1), Task("b", b))
    go(async_run(wf, max_concurrency=1, sleep=slow_sleep))
    assert log == ["A1", "A2", "B"]


def test_timeout_is_recorded_as_attempt_error_and_task_fails():
    async def slow(inputs, params):
        await asyncio.sleep(5)

    result = go(async_run(build(Task("a", slow, timeout=0.01)), sleep=no_sleep))
    state = result.task_states["a"]
    assert state.status is TaskStatus.FAILED and state.attempts == 1
    assert isinstance(state.error.__cause__, TimeoutError)
    assert isinstance(state.attempt_errors[0], TimeoutError)


def test_timeout_limits_each_attempt_separately_and_retry_can_recover():
    calls = []

    async def slow_then_fast(inputs, params):
        calls.append(1)
        if len(calls) == 1:
            await asyncio.sleep(5)
        return "recovered"

    result = go(async_run(build(Task("a", slow_then_fast, timeout=0.02, retries=1)), sleep=no_sleep))
    state = result.task_states["a"]
    assert state.status is TaskStatus.SUCCEEDED and state.attempts == 2
    assert isinstance(state.attempt_errors[0], TimeoutError)
    assert result.outputs == {"a": "recovered"}


def test_timeout_exhausts_retries():
    async def slow(inputs, params):
        await asyncio.sleep(5)

    result = go(async_run(build(Task("a", slow, timeout=0.01, retries=2)), sleep=no_sleep))
    state = result.task_states["a"]
    assert state.status is TaskStatus.FAILED and state.attempts == 3
    assert all(isinstance(e, TimeoutError) for e in state.attempt_errors)


def test_timeout_for_sync_function_does_not_block_loop():
    release = threading.Event()

    def blocking(inputs, params):
        release.wait(timeout=3)

    async def scenario():
        result = await async_run(build(Task("a", blocking, timeout=0.02)), sleep=no_sleep)
        release.set()
        return result

    result = go(scenario())
    assert result.task_states["a"].status is TaskStatus.FAILED
    assert isinstance(result.task_states["a"].error.__cause__, TimeoutError)


def test_cancellation_is_propagated_not_turned_into_failure_or_retry():
    calls, cancelled, sleeps = [], [], []

    async def fake_sleep(seconds):
        sleeps.append(seconds)

    async def scenario():
        started = asyncio.Event()

        async def hang(inputs, params):
            calls.append(1)
            started.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelled.append(True)
                raise

        async def after(inputs, params):
            calls.append("dependent")

        wf = build(Task("hang", hang, retries=3), Task("after", after, frozenset({"hang"})))
        runner = asyncio.create_task(async_run(wf, sleep=fake_sleep))
        await started.wait()
        runner.cancel()
        with pytest.raises(asyncio.CancelledError):
            await runner
        assert runner.cancelled()

    go(scenario())
    assert calls == [1]      
    assert cancelled == [True]  
    assert sleeps == []       


def test_cancellation_cancels_sibling_tasks_in_layer():
    cancelled = []

    async def scenario():
        started = asyncio.Barrier(3)

        def hang(name):
            async def f(inputs, params):
                await started.wait()
                try:
                    await asyncio.Event().wait()
                except asyncio.CancelledError:
                    cancelled.append(name)
                    raise
            return f

        wf = build(Task("a", hang("a")), Task("b", hang("b")))
        runner = asyncio.create_task(async_run(wf, max_concurrency=2))

        async def trigger():
            await started.wait()
            runner.cancel()

        trig = asyncio.create_task(trigger())
        with pytest.raises(asyncio.CancelledError):
            await runner
        await trig

    go(scenario())
    assert sorted(cancelled) == ["a", "b"]


def test_cancellation_raised_by_task_itself_is_not_a_plain_failure():
    async def self_cancel(inputs, params):
        raise asyncio.CancelledError()

    with pytest.raises(asyncio.CancelledError):
        go(async_run(build(Task("a", self_cancel, retries=2)), sleep=no_sleep))


def test_fixed_delay_policy():
    sleeps = []

    async def fake_sleep(seconds):
        sleeps.append(seconds)

    go(async_run(build(Task("a", flaky(3), retries=3)), retry_policy=FixedDelay(0.5), sleep=fake_sleep))
    assert sleeps == [0.5, 0.5, 0.5]


def test_jitter_policy_is_deterministic_with_injected_rng():
    sleeps = []

    async def fake_sleep(seconds):
        sleeps.append(seconds)

    go(async_run(
        build(Task("a", flaky(3), retries=3)),
        retry_policy=JitterBackoff(0.1, rng=random.Random(42)), sleep=fake_sleep,
    ))
    reference = random.Random(42)
    assert sleeps == [reference.uniform(0, 0.1 * 2**k) for k in range(3)]
    assert all(0 <= s <= 0.1 * 2**k for k, s in enumerate(sleeps))


def test_policies_reject_negative_delay():
    for factory in (lambda: ExponentialBackoff(-1), lambda: FixedDelay(-1), lambda: JitterBackoff(-1)):
        with pytest.raises(ValueError):
            factory()


def test_report_shows_attempts_and_final_error():
    wf = build(Task("bad", flaky(99), retries=2), Task("child", lambda i, p: 1, frozenset({"bad"})))
    text = format_report(go(async_run(wf, sleep=no_sleep)))
    assert "Próby" in text and "FAILED" in text and "SKIPPED" in text
    assert "ValueError: boom" in text and "próby: 3" in text