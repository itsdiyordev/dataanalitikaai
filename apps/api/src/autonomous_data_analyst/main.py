"""ASGI entry point exposing the FastAPI application instance."""

from autonomous_data_analyst.bootstrap.app import create_app

app = create_app()

__all__ = ["app", "create_app"]
