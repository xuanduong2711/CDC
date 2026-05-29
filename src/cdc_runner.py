"""Auto-run entrypoint for the CDC pipeline.

Usage:
    python -m src.cdc_runner
"""
import logging
import subprocess
import sys
from pathlib import Path
from typing import Sequence

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _run_command(command: Sequence[str]) -> None:
    logger.info("Running command: %s", " ".join(command))
    subprocess.run(command, cwd=PROJECT_ROOT, check=True)


def start_cdc_stack() -> None:
    """Start the Docker services required by the CDC pipeline."""
    _run_command(["docker", "compose", "up", "-d"])


def run_cdc(start_stack: bool = True, bootstrap: bool = True) -> None:
    """Run the full CDC flow.

    The function starts Docker infrastructure, optionally runs the one-time
    bootstrap load, then runs the continuous Spark stream processor.
    """
    if start_stack:
        start_cdc_stack()

    if bootstrap:
        from src.spark.bootstrap_load import main as bootstrap_main

        bootstrap_main()

    from src.spark.stream_processor import main as stream_main

    stream_main()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(levelname)s - %(message)s",
    )
    try:
        run_cdc()
    except KeyboardInterrupt:
        logger.info("CDC runner stopped by user")
    except subprocess.CalledProcessError as exc:
        logger.error("Command failed with exit code %s: %s", exc.returncode, exc.cmd)
        sys.exit(exc.returncode)
    except Exception as exc:
        logger.error("CDC runner failed: %s", exc, exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
