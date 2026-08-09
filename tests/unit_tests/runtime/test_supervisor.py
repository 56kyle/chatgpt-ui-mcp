# pyright: reportPrivateUsage=false

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from typing import TYPE_CHECKING
from typing import final

import pytest

from chatgpt_ui_mcp.runtime.supervisor import DormantPromptRuntime
from chatgpt_ui_mcp.runtime.supervisor import PromptRuntime
from chatgpt_ui_mcp.runtime.supervisor import RuntimeAlreadyStartedError
from chatgpt_ui_mcp.runtime.supervisor import RuntimeStoppedError
from chatgpt_ui_mcp.runtime.worker import WorkerRunOutcome


if TYPE_CHECKING:
    from collections.abc import Callable


_NOW = datetime(2026, 7, 28, 12, tzinfo=timezone.utc)
_POLL_INTERVAL = timedelta(seconds=1)
_SHUTDOWN_TIMEOUT = timedelta(seconds=5)
_MAX_SPINS = 100
_MAX_WORKERS_ERROR = "max_workers must be positive"
_POLL_INTERVAL_ERROR = "poll_interval must be positive"
_TIMEOUT_ERROR = "timeout must be positive"


@dataclass(frozen=True)
class SleepRequest:
    duration: timedelta
    completion: asyncio.Future[None]


@final
class ManualClock:
    def __init__(self) -> None:
        """Create a clock whose sleeps advance only when released by a test."""
        self.current: datetime = _NOW
        self.requests: list[SleepRequest] = []

    def now(self) -> datetime:
        return self.current

    async def sleep(self, duration: timedelta) -> None:
        completion = asyncio.get_running_loop().create_future()
        request = SleepRequest(duration=duration, completion=completion)
        self.requests.append(request)
        await completion
        self.current += duration

    def release(self, duration: timedelta) -> None:
        request = next(
            request for request in self.requests if request.duration == duration and not request.completion.done()
        )
        request.completion.set_result(None)

    def has_pending(self, duration: timedelta) -> bool:
        return any(request.duration == duration and not request.completion.done() for request in self.requests)


@final
class SequenceWorker:
    def __init__(
        self,
        outcomes: list[WorkerRunOutcome | Exception] | None = None,
    ) -> None:
        """Create a worker that records calls and returns a fixed sequence."""
        self.outcomes: list[WorkerRunOutcome | Exception] = list(outcomes or [])
        self.calls: int = 0
        self.stop_calls: int = 0

    async def run_once(self) -> WorkerRunOutcome:
        self.calls += 1
        if not self.outcomes:
            return WorkerRunOutcome.IDLE
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    async def stop_claiming(self) -> None:
        self.stop_calls += 1


@final
class BlockingWorker:
    def __init__(self, activity: Activity | None = None) -> None:
        """Create a worker whose active iteration is released by the test."""
        self.activity: Activity | None = activity
        self.calls: int = 0
        self.cancelled: bool = False
        self.stop_calls: int = 0
        self._release: asyncio.Future[None] | None = None

    async def run_once(self) -> WorkerRunOutcome:
        self.calls += 1
        release = asyncio.get_running_loop().create_future()
        self._release = release
        if self.activity is not None:
            self.activity.enter()
        try:
            await release
        except asyncio.CancelledError:
            self.cancelled = True
            raise
        finally:
            if self.activity is not None:
                self.activity.leave()
        return WorkerRunOutcome.IDLE

    def release(self) -> None:
        if self._release is None or self._release.done():
            raise AssertionError("worker is not blocked")
        self._release.set_result(None)

    async def stop_claiming(self) -> None:
        self.stop_calls += 1


@final
class CancellationResistantWorker:
    def __init__(
        self,
        entered: asyncio.Event,
        release_after_cancellation: asyncio.Event,
    ) -> None:
        """Create a worker iteration that must be released after cancellation."""
        self._entered: asyncio.Event = entered
        self._release_after_cancellation: asyncio.Event = release_after_cancellation
        self.stop_calls: int = 0

    async def run_once(self) -> WorkerRunOutcome:
        self._entered.set()
        try:
            _ = await asyncio.Event().wait()
        except asyncio.CancelledError:
            _ = await self._release_after_cancellation.wait()
        return WorkerRunOutcome.IDLE

    async def stop_claiming(self) -> None:
        self.stop_calls += 1

@final
class SuspendedPreClaimWorker:
    def __init__(self) -> None:
        """Create a worker suspended before its observable claim action."""
        self.calls: int = 0
        self.claims: int = 0
        self.stopped: bool = False
        self.cancelled: bool = False
        self._gate: asyncio.Future[None] | None = None

    async def run_once(self) -> WorkerRunOutcome:
        self.calls += 1
        gate = asyncio.get_running_loop().create_future()
        self._gate = gate
        try:
            await gate
        except asyncio.CancelledError:
            self.cancelled = True
            raise
        if not self.stopped:
            self.claims += 1
        return WorkerRunOutcome.IDLE

    async def stop_claiming(self) -> None:
        self.stopped = True

    def release(self) -> None:
        if self._gate is None or self._gate.done():
            raise AssertionError("claim is not suspended")
        self._gate.set_result(None)


@final
class Activity:
    def __init__(self) -> None:
        """Create a shared worker activity counter."""
        self.active: int = 0
        self.maximum: int = 0

    def enter(self) -> None:
        self.active += 1
        self.maximum = max(self.maximum, self.active)

    def leave(self) -> None:
        self.active -= 1


async def _spin_until(condition: Callable[[], bool]) -> None:
    for _ in range(_MAX_SPINS):
        if condition():
            return
        await asyncio.sleep(0)
    raise AssertionError("condition did not become true")


async def _shutdown_idle(runtime: PromptRuntime) -> None:
    await runtime.shutdown(_SHUTDOWN_TIMEOUT)


def test_start_owns_exact_worker_count_and_drains_before_deadline() -> None:
    async def scenario() -> tuple[int, int, tuple[int, ...]]:
        clock = ManualClock()
        activity = Activity()
        workers: list[BlockingWorker] = []

        def factory() -> BlockingWorker:
            worker = BlockingWorker(activity)
            workers.append(worker)
            return worker

        runtime = PromptRuntime(factory, clock, max_workers=2, poll_interval=_POLL_INTERVAL)
        await runtime.start()
        await _spin_until(lambda: len(workers) == 2 and activity.active == 2)
        shutdown = asyncio.create_task(runtime.shutdown(_SHUTDOWN_TIMEOUT))
        await asyncio.sleep(0)
        for worker in workers:
            worker.release()
        await shutdown
        return activity.maximum, len(workers), tuple(worker.calls for worker in workers)

    maximum, worker_count, calls = asyncio.run(scenario())

    assert maximum == 2
    assert worker_count == 2
    assert calls == (1, 1)


def test_notify_before_idle_wait_is_not_lost_and_coalesces() -> None:
    async def scenario() -> tuple[int, bool]:
        clock = ManualClock()
        worker = SequenceWorker()
        runtime = PromptRuntime(lambda: worker, clock, 1, _POLL_INTERVAL)
        await runtime.start()
        runtime.notify_work()
        runtime.notify_work()
        runtime.notify_work()
        await _spin_until(lambda: worker.calls >= 2)
        for _ in range(5):
            await asyncio.sleep(0)
        calls_before_shutdown = worker.calls
        polling = clock.has_pending(_POLL_INTERVAL)
        await _shutdown_idle(runtime)
        return calls_before_shutdown, polling

    calls, polling = asyncio.run(scenario())

    assert calls == 2
    assert polling


def test_idle_worker_rechecks_durable_work_after_poll_interval() -> None:
    async def scenario() -> int:
        clock = ManualClock()
        worker = SequenceWorker()
        runtime = PromptRuntime(lambda: worker, clock, 1, _POLL_INTERVAL)
        await runtime.start()
        await _spin_until(lambda: worker.calls == 1 and clock.has_pending(_POLL_INTERVAL))
        clock.release(_POLL_INTERVAL)
        await _spin_until(lambda: worker.calls == 2)
        await _shutdown_idle(runtime)
        return worker.calls

    assert asyncio.run(scenario()) == 2


def test_worker_exception_is_contained_and_replaced() -> None:
    async def scenario() -> tuple[int, int, int]:
        clock = ManualClock()
        failed = SequenceWorker([RuntimeError("worker failed")])
        replacement = SequenceWorker()
        workers = [failed, replacement]
        factory_calls = 0

        def factory() -> SequenceWorker:
            nonlocal factory_calls
            worker = workers[factory_calls]
            factory_calls += 1
            return worker

        runtime = PromptRuntime(factory, clock, 1, _POLL_INTERVAL)
        await runtime.start()
        await _spin_until(lambda: failed.calls == 1)
        runtime.notify_work()
        await _spin_until(lambda: replacement.calls == 1)
        await _shutdown_idle(runtime)
        return factory_calls, failed.calls, replacement.calls

    assert asyncio.run(scenario()) == (2, 1, 1)


def test_worker_replacement_keeps_registration_bounded_to_current_slots() -> None:
    async def scenario() -> tuple[tuple[int, ...], int, int]:
        clock = ManualClock()
        failed_workers = [SequenceWorker([RuntimeError(f"worker failure {index}")]) for index in range(3)]
        replacement = SequenceWorker()
        workers = [*failed_workers, replacement]
        registered_before_factory: list[int] = []
        factory_calls = 0

        def factory() -> SequenceWorker:
            nonlocal factory_calls
            registered_before_factory.append(len(runtime._workers))
            worker = workers[factory_calls]
            factory_calls += 1
            return worker

        runtime = PromptRuntime(factory, clock, 1, _POLL_INTERVAL)
        await runtime.start()
        for failed_worker in failed_workers:
            await _spin_until(lambda worker=failed_worker: worker.calls == 1)
            runtime.notify_work()
        await _spin_until(lambda: replacement.calls == 1)
        registered_while_running = len(runtime._workers)
        await _shutdown_idle(runtime)
        return (
            tuple(registered_before_factory),
            registered_while_running,
            len(runtime._workers),
        )

    assert asyncio.run(scenario()) == ((0, 0, 0, 0), 1, 0)


def test_shutdown_at_deadline_accepts_iteration_completed_at_boundary() -> None:
    async def scenario() -> bool:
        clock = ManualClock()
        worker = BlockingWorker()
        runtime = PromptRuntime(lambda: worker, clock, 1, _POLL_INTERVAL)
        await runtime.start()
        await _spin_until(lambda: worker.calls == 1)
        shutdown = asyncio.create_task(runtime.shutdown(_SHUTDOWN_TIMEOUT))
        await _spin_until(lambda: clock.has_pending(_SHUTDOWN_TIMEOUT))
        worker.release()
        clock.release(_SHUTDOWN_TIMEOUT)
        await shutdown
        return worker.cancelled

    assert asyncio.run(scenario()) is False


def test_shutdown_after_deadline_cancels_supervisor_iteration_only() -> None:
    async def scenario() -> tuple[bool, int]:
        clock = ManualClock()
        worker = BlockingWorker()
        runtime = PromptRuntime(lambda: worker, clock, 1, _POLL_INTERVAL)
        await runtime.start()
        await _spin_until(lambda: worker.calls == 1)
        shutdown = asyncio.create_task(runtime.shutdown(_SHUTDOWN_TIMEOUT))
        await _spin_until(lambda: clock.has_pending(_SHUTDOWN_TIMEOUT))
        clock.release(_SHUTDOWN_TIMEOUT)
        await shutdown
        runtime.notify_work()
        for _ in range(5):
            await asyncio.sleep(0)
        return worker.cancelled, worker.calls

    assert asyncio.run(scenario()) == (True, 1)


def test_shutdown_returns_at_grace_with_cancellation_resistant_worker() -> None:
    async def scenario() -> tuple[int, int, int]:
        clock: ManualClock = ManualClock()
        entered: asyncio.Event = asyncio.Event()
        release_after_cancellation: asyncio.Event = asyncio.Event()
        worker: CancellationResistantWorker = CancellationResistantWorker(
            entered,
            release_after_cancellation,
        )
        runtime: PromptRuntime = PromptRuntime(
            lambda: worker,
            clock,
            1,
            _POLL_INTERVAL,
        )
        await runtime.start()
        _ = await entered.wait()
        shutdown: asyncio.Task[None] = asyncio.create_task(
            runtime.shutdown(_SHUTDOWN_TIMEOUT),
        )
        await _spin_until(lambda: clock.has_pending(_SHUTDOWN_TIMEOUT))
        clock.release(_SHUTDOWN_TIMEOUT)
        await shutdown
        owned_before_release: int = len(runtime._owned_still_running_tasks)
        release_after_cancellation.set()
        await _spin_until(lambda: not runtime._owned_still_running_tasks)
        return worker.stop_calls, owned_before_release, len(runtime._owned_still_running_tasks)

    stop_calls, owned_before_release, owned_after_release = asyncio.run(scenario())

    assert stop_calls == 1
    assert owned_before_release == 1
    assert owned_after_release == 0

def test_shutdown_linearizes_stop_claiming_before_suspended_claim() -> None:
    async def scenario() -> tuple[int, int, bool]:
        clock = ManualClock()
        worker = SuspendedPreClaimWorker()
        runtime = PromptRuntime(lambda: worker, clock, 1, _POLL_INTERVAL)
        await runtime.start()
        await _spin_until(lambda: worker.calls == 1)
        shutdown = asyncio.create_task(runtime.shutdown(_SHUTDOWN_TIMEOUT))
        await _spin_until(lambda: worker.stopped)
        worker.release()
        await shutdown
        return worker.calls, worker.claims, worker.cancelled

    assert asyncio.run(scenario()) == (1, 0, False)


def test_external_shutdown_cancellation_cleans_every_owned_task() -> None:
    async def scenario() -> tuple[bool, bool, int]:
        clock = ManualClock()
        worker = BlockingWorker()
        runtime = PromptRuntime(lambda: worker, clock, 1, _POLL_INTERVAL)
        await runtime.start()
        await _spin_until(lambda: worker.calls == 1)
        slot_tasks = runtime._tasks
        shutdown = asyncio.create_task(runtime.shutdown(_SHUTDOWN_TIMEOUT))
        await _spin_until(
            lambda: worker.stop_calls == 1 and clock.has_pending(_SHUTDOWN_TIMEOUT),
        )
        _ = shutdown.cancel()
        with pytest.raises(asyncio.CancelledError):
            await shutdown
        runtime.notify_work()
        for _ in range(5):
            await asyncio.sleep(0)
        all_owned_done = all(task.done() for task in slot_tasks) and all(
            request.completion.done() for request in clock.requests
        )
        await runtime.shutdown(_SHUTDOWN_TIMEOUT)
        return worker.cancelled, all_owned_done, worker.calls

    assert asyncio.run(scenario()) == (True, True, 1)


def test_shutdown_before_start_and_repeated_shutdown_are_harmless() -> None:
    async def scenario() -> None:
        runtime = PromptRuntime(
            lambda: SequenceWorker(),
            ManualClock(),
            1,
            _POLL_INTERVAL,
        )
        await runtime.shutdown(_SHUTDOWN_TIMEOUT)
        await runtime.shutdown(_SHUTDOWN_TIMEOUT)
        with pytest.raises(RuntimeStoppedError):
            await runtime.start()

    asyncio.run(scenario())


def test_double_start_raises_explicit_error() -> None:
    async def scenario() -> None:
        runtime = PromptRuntime(
            lambda: SequenceWorker(),
            ManualClock(),
            1,
            _POLL_INTERVAL,
        )
        await runtime.start()
        with pytest.raises(RuntimeAlreadyStartedError):
            await runtime.start()
        await _shutdown_idle(runtime)

    asyncio.run(scenario())


@pytest.mark.parametrize(
    ("max_workers", "poll_interval", "expected_error"),
    [
        (0, _POLL_INTERVAL, _MAX_WORKERS_ERROR),
        (1, timedelta(0), _POLL_INTERVAL_ERROR),
    ],
)
def test_constructor_rejects_invalid_scheduling_configuration(
    max_workers: int,
    poll_interval: timedelta,
    expected_error: str,
) -> None:
    with pytest.raises(ValueError, match=expected_error):
        _ = PromptRuntime(
            lambda: SequenceWorker(),
            ManualClock(),
            max_workers,
            poll_interval,
        )


def test_shutdown_rejects_nonpositive_timeout() -> None:
    async def scenario() -> None:
        runtime = PromptRuntime(
            lambda: SequenceWorker(),
            ManualClock(),
            1,
            _POLL_INTERVAL,
        )
        with pytest.raises(ValueError, match=_TIMEOUT_ERROR):
            await runtime.shutdown(timedelta(0))

    asyncio.run(scenario())


def test_dormant_prompt_runtime_start_creates_no_tasks() -> None:
    async def exercise() -> None:
        runtime = DormantPromptRuntime()
        current: asyncio.Task[object] | None = asyncio.current_task()
        before: set[asyncio.Task[object]] = {task for task in asyncio.all_tasks() if task is not current}

        await runtime.start()

        after: set[asyncio.Task[object]] = {task for task in asyncio.all_tasks() if task is not current}
        assert after == before

    asyncio.run(exercise())


def test_dormant_prompt_runtime_lifecycle_is_unconditionally_idempotent() -> None:
    async def exercise() -> None:
        runtime = DormantPromptRuntime()
        await runtime.shutdown(timedelta(0))
        await runtime.start()
        await runtime.start()
        runtime.notify_work()
        await runtime.shutdown(timedelta(seconds=1))
        await runtime.shutdown(timedelta(microseconds=-1))

    asyncio.run(exercise())
