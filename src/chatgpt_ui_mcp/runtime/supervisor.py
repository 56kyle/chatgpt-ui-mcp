"""Module containing runtime supervision for the chatgpt_ui_mcp package."""

from __future__ import annotations

import asyncio
import logging
from contextlib import suppress
from datetime import timedelta
from typing import TYPE_CHECKING
from typing import Protocol
from typing import TypeVar
from typing import cast
from typing import final

from chatgpt_ui_mcp.runtime.worker import WorkerRunOutcome


_LOGGER = logging.getLogger(__name__)
_TASK_CANCELLATION_HANDOFFS = 3
_TaskResult = TypeVar("_TaskResult")


if TYPE_CHECKING:
    from collections.abc import Callable

    from chatgpt_ui_mcp.application.ports import Clock


class RuntimeAlreadyStartedError(RuntimeError):
    """Raised when an active runtime is started again."""


class RuntimeStoppedError(RuntimeError):
    """Raised when a stopped runtime is started again."""


@final
class DormantPromptRuntime:
    """Provide a task-free runtime for explicitly unavailable submission."""

    async def start(self) -> None:
        """Start no workers."""

    def notify_work(self) -> None:
        """Accept notifications without scheduling work."""

    async def shutdown(self, timeout: timedelta) -> None:
        """Shut down idempotently without owning tasks."""
        del timeout


class _PromptWorker(Protocol):
    async def run_once(self) -> WorkerRunOutcome: ...

    async def stop_claiming(self) -> None: ...


@final
class PromptRuntime:
    """Supervise a fixed number of durable prompt-job workers."""

    def __init__(
        self,
        worker_factory: Callable[[], _PromptWorker],
        clock: Clock,
        max_workers: int,
        poll_interval: timedelta,
    ) -> None:
        """Create a stopped supervisor with explicit scheduling dependencies."""
        if max_workers < 1:
            raise ValueError("max_workers must be positive")
        if poll_interval <= timedelta(0):
            raise ValueError("poll_interval must be positive")
        self._worker_factory: Callable[[], _PromptWorker] = worker_factory
        self._clock: Clock = clock
        self._max_workers: int = max_workers
        self._poll_interval: timedelta = poll_interval
        self._wake: asyncio.Event = asyncio.Event()
        self._tasks: tuple[asyncio.Task[None], ...] = ()
        self._workers: list[_PromptWorker] = []
        self._started: bool = False
        self._stopping: bool = False
        self._stopped: bool = False
        self._owned_still_running_tasks: set[asyncio.Task[object]] = set()

    async def start(self) -> None:
        """Start each worker slot exactly once."""
        if self._stopped or self._stopping:
            raise RuntimeStoppedError("a stopped runtime cannot be restarted")
        if self._started:
            raise RuntimeAlreadyStartedError("the runtime is already started")
        self._started = True
        self._tasks = tuple(
            asyncio.create_task(
                self._run_worker_slot(),
                name=f"prompt-runtime-worker-{index}",
            )
            for index in range(self._max_workers)
        )
        await asyncio.sleep(0)

    def notify_work(self) -> None:
        """Wake an idle worker while coalescing repeated notifications."""
        if not self._stopping and not self._stopped:
            self._wake.set()

    async def shutdown(self, timeout: timedelta) -> None:
        """Stop new worker iterations and drain current work until timeout."""
        if timeout <= timedelta(0):
            raise ValueError("timeout must be positive")
        if self._stopped:
            return

        self._stopping = True
        self._wake.set()
        if not self._started:
            self._stopped = True
            return

        deadline: asyncio.Task[None] = asyncio.create_task(
            self._clock.sleep(timeout),
            name="prompt-runtime-shutdown-deadline",
        )
        stop_claiming: tuple[asyncio.Task[None], ...] = tuple(
            asyncio.create_task(
                worker.stop_claiming(),
                name=f"prompt-runtime-stop-claiming-{index}",
            )
            for index, worker in enumerate(self._workers)
        )
        try:
            claims_stopped: bool = await _finish_before_deadline(stop_claiming, deadline)
            if not claims_stopped:
                _cancel(self._tasks)
                _cancel(stop_claiming)
            elif not await _finish_before_deadline(self._tasks, deadline):
                _cancel(self._tasks)
            _ = await self._drain_or_retain_tasks(self._tasks)
            _ = await self._drain_or_retain_tasks(stop_claiming)
        except asyncio.CancelledError:
            _cancel(self._tasks)
            _cancel(stop_claiming)
            _ = deadline.cancel()
            _ = await self._drain_or_retain_tasks(self._tasks)
            _ = await self._drain_or_retain_tasks(stop_claiming)
            _ = await self._drain_or_retain_tasks((deadline,))
            raise
        finally:
            if not deadline.done():
                _ = deadline.cancel()
            _ = await self._drain_or_retain_tasks((deadline,))
            self._tasks = ()
            self._workers.clear()
            self._stopped = True

    async def _drain_or_retain_tasks(
        self,
        tasks: tuple[asyncio.Task[None], ...],
    ) -> bool:
        for _ in range(_TASK_CANCELLATION_HANDOFFS):
            if all(task.done() for task in tasks):
                self._consume_task_results(tasks)
                return True
            await asyncio.sleep(0)
        if all(task.done() for task in tasks):
            self._consume_task_results(tasks)
            return True
        still_running: tuple[asyncio.Task[None], ...] = tuple(
            task for task in tasks if not task.done()
        )
        for task in still_running:
            owned_task: asyncio.Task[object] = cast("asyncio.Task[object]", task)
            self._owned_still_running_tasks.add(owned_task)
            owned_task.add_done_callback(self._finish_owned_task)
        _LOGGER.warning(
            "Runtime task did not stop during bounded cancellation; "
            + "retaining task ownership until it finishes.",
        )
        self._consume_task_results(tuple(task for task in tasks if task.done()))
        return False

    def _finish_owned_task(self, task: asyncio.Task[object]) -> None:
        self._owned_still_running_tasks.discard(task)
        self._consume_task_result(task)

    @classmethod
    def _consume_task_results(
        cls,
        tasks: tuple[asyncio.Task[_TaskResult], ...],
    ) -> None:
        for task in tasks:
            cls._consume_task_result(task)

    @staticmethod
    def _consume_task_result(task: asyncio.Task[_TaskResult]) -> None:
        try:
            _ = task.result()
        except BaseException:  # noqa: BLE001 - task ownership consumes all outcomes.
            return

    async def _run_worker_slot(self) -> None:
        worker: _PromptWorker | None = None
        while not self._stopping:
            if worker is None:
                try:
                    worker = self._worker_factory()
                    self._workers.append(worker)
                except Exception:  # noqa: BLE001 - factories are replaceable boundaries.
                    await self._wait_for_work()
                    continue
            if self._stopping:
                return
            try:
                outcome: WorkerRunOutcome = await worker.run_once()
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 - one worker failure must not stop supervision.
                self._unregister_worker(worker)
                worker = None
                await self._wait_for_work()
                continue
            if self._stopping:
                return
            if outcome is WorkerRunOutcome.IDLE:
                await self._wait_for_work()
            else:
                await asyncio.sleep(0)

    def _unregister_worker(self, worker: _PromptWorker) -> None:
        self._workers = [registered for registered in self._workers if registered is not worker]

    async def _wait_for_work(self) -> None:
        if self._stopping:
            return
        if self._wake.is_set():
            self._wake.clear()
            return

        wake: asyncio.Task[bool] = asyncio.create_task(
            self._wake.wait(),
            name="prompt-runtime-work-notification",
        )
        poll: asyncio.Task[None] = asyncio.create_task(
            self._clock.sleep(self._poll_interval),
            name="prompt-runtime-durable-poll",
        )
        try:
            _done, pending = await asyncio.wait(
                {wake, poll},
                return_when=asyncio.FIRST_COMPLETED,
            )
            if wake.done():
                self._wake.clear()
            for task in pending:
                _ = task.cancel()
            for task in pending:
                with suppress(asyncio.CancelledError):
                    await task
        finally:
            for task in (wake, poll):
                if not task.done():
                    _ = task.cancel()
                    with suppress(asyncio.CancelledError):
                        await task


async def _finish_before_deadline(
    tasks: tuple[asyncio.Task[None], ...],
    deadline: asyncio.Task[None],
) -> bool:
    if all(task.done() for task in tasks):
        return True
    while True:
        _done, _pending = await asyncio.wait(
            {*tasks, deadline},
            return_when=asyncio.FIRST_COMPLETED,
        )
        if all(task.done() for task in tasks):
            return True
        if deadline.done():
            await asyncio.sleep(0)
            return all(task.done() for task in tasks)


def _cancel(tasks: tuple[asyncio.Task[None], ...]) -> None:
    for task in tasks:
        _ = task.cancel()
