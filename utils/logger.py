import logging
import os
import sys
from typing import Optional

COLORS = {
    "DEBUG":    "\033[36m",   # Cyan
    "INFO":     "\033[32m",   # Green
    "WARNING":  "\033[33m",   # Yellow
    "ERROR":    "\033[31m",   # Red
    "CRITICAL": "\033[35m",   # Magenta
    "RESET":    "\033[0m",
}


class ColoredFormatter(logging.Formatter):
    """Custom formatter that adds ANSI color codes to log level names."""

    def format(self, record: logging.LogRecord) -> str:
        level_color = COLORS.get(record.levelname, COLORS["RESET"])
        reset = COLORS["RESET"]

        record.levelname = f"{level_color}{record.levelname:8}{reset}"
        record.name = f"\033[34m{record.name}\033[0m"
        return super().format(record)


def get_logger(name: str, level: Optional[str] = None) -> logging.Logger:
    """
    Factory function that returns a named logger with consistent formatting.

    Args:
        name:  Logger name, typically __name__ from the calling module.
        level: Override log level. Defaults to LOG_LEVEL env var or INFO.

    Returns:
        Configured Logger instance.
    """
    log_level_str = level or os.getenv("LOG_LEVEL", "INFO")
    log_level = getattr(logging, log_level_str.upper(), logging.INFO)

    logger = logging.getLogger(name)

    if logger.handlers:
        return logger

    logger.setLevel(log_level)

    handler = logging.StreamHandler(sys.stdout)
    handler.setLevel(log_level)

    formatter = ColoredFormatter(
        fmt="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    handler.setFormatter(formatter)
    logger.addHandler(handler)

    # Prevent duplicate output from the root logger
    logger.propagate = False

    return logger
