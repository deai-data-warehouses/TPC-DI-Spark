import logging


def setup_logging(level: int = logging.INFO) -> None:
    """Configure root logging. Call once from the entry point, not at import time."""
    logging.basicConfig(
        level=level,
        format="%(name)s %(levelname)s: %(message)s",
    )
