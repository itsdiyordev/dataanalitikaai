"""Standalone CLI entrypoint: ``uv run python -m outbox_dispatcher``."""

import asyncio
import logging
import signal
import sys
from contextlib import suppress

from outbox_dispatcher.database import DispatcherDatabaseManager
from outbox_dispatcher.logging_config import configure_dispatcher_logging
from outbox_dispatcher.publisher import TaskiqRedisPublisher
from outbox_dispatcher.repository import OutboxClaimRepository
from outbox_dispatcher.runner import OutboxDispatcherRunner
from outbox_dispatcher.settings import get_dispatcher_settings

logger = logging.getLogger("outbox_dispatcher.main")


async def _run() -> int:
    settings = get_dispatcher_settings()
    configure_dispatcher_logging(settings)

    db_manager = DispatcherDatabaseManager.from_settings(settings)
    repository = OutboxClaimRepository(db_manager.session_factory, settings)
    publisher = TaskiqRedisPublisher(settings)
    runner = OutboxDispatcherRunner(repository, publisher, settings)

    loop = asyncio.get_running_loop()

    def _handle_stop() -> None:
        runner.request_stop()

    for sig_name in ("SIGTERM", "SIGINT", "SIGBREAK"):
        sig = getattr(signal, sig_name, None)
        if sig is None:
            continue
        try:
            loop.add_signal_handler(sig, _handle_stop)
        except (NotImplementedError, RuntimeError):
            signal.signal(sig, lambda _s, _f: loop.call_soon_threadsafe(_handle_stop))

    try:
        await publisher.startup()
        run_task = asyncio.create_task(runner.run_forever())
        await run_task
        return 0
    finally:
        runner.request_stop()
        with suppress(Exception):
            await asyncio.wait_for(
                publisher.shutdown(),
                timeout=settings.outbox_shutdown_grace_seconds,
            )
        await db_manager.dispose()
        logger.info(
            "Outbox dispatcher shut down",
            extra={"event": "outbox_dispatcher_shutdown"},
        )


def main() -> int:
    if sys.platform == "win32":
        return asyncio.run(_run(), loop_factory=asyncio.SelectorEventLoop)
    return asyncio.run(_run())


if __name__ == "__main__":
    raise SystemExit(main())
