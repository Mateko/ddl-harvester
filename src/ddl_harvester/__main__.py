"""Allow running the CLI with ``python -m ddl_harvester``."""

from __future__ import annotations

from ddl_harvester.cli.app import app

if __name__ == "__main__":  # pragma: no cover
    app()
