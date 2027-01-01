"""Task registration package (TASK 1.7.4: diagnostic ping & transport probe ONLY)."""

from taskiq_worker.tasks.diagnostics import platform_ping, platform_transport_probe

__all__ = ["platform_ping", "platform_transport_probe"]
