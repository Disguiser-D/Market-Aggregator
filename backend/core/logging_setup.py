from __future__ import annotations

import logging
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any


def configure_logging(config: dict[str, Any]) -> None:
    level_text = str(config.get("level", "INFO")).upper()
    level = getattr(logging, level_text, logging.INFO)
    fmt = str(config.get("format", "%(asctime)s [%(levelname)s] %(name)s: %(message)s"))

    root_logger = logging.getLogger()
    root_logger.setLevel(level)

    if _has_configured_handler(root_logger):
        return

    formatter = logging.Formatter(fmt)
    stream_handler = logging.StreamHandler()
    stream_handler.setLevel(level)
    stream_handler.setFormatter(formatter)
    setattr(stream_handler, "_ma_configured", True)
    root_logger.addHandler(stream_handler)

    log_file = config.get("file")
    if isinstance(log_file, str) and log_file.strip():
        max_bytes = _parse_size_to_bytes(config.get("max_size", "50MB"), default=50 * 1024 * 1024)
        backup_count = _parse_positive_int(config.get("backup_count", 5), default=5)
        log_path = Path(log_file)
        log_path.parent.mkdir(parents=True, exist_ok=True)

        file_handler = RotatingFileHandler(
            log_path,
            maxBytes=max_bytes,
            backupCount=backup_count,
            encoding="utf-8",
        )
        file_handler.setLevel(level)
        file_handler.setFormatter(formatter)
        setattr(file_handler, "_ma_configured", True)
        root_logger.addHandler(file_handler)


def _has_configured_handler(root_logger: logging.Logger) -> bool:
    return any(getattr(handler, "_ma_configured", False) for handler in root_logger.handlers)


def _parse_positive_int(value: Any, default: int) -> int:
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return default
    if parsed <= 0:
        return default
    return parsed


def _parse_size_to_bytes(value: Any, default: int) -> int:
    if isinstance(value, (int, float)):
        parsed = int(value)
        return parsed if parsed > 0 else default

    if not isinstance(value, str):
        return default

    candidate = value.strip().upper()
    if not candidate:
        return default

    units = (
        ("GB", 1024 * 1024 * 1024),
        ("MB", 1024 * 1024),
        ("KB", 1024),
        ("B", 1),
    )
    for unit, multiplier in units:
        if not candidate.endswith(unit):
            continue
        number_text = candidate[: -len(unit)].strip()
        if not number_text:
            return default
        try:
            number = float(number_text)
        except ValueError:
            return default
        converted = int(number * multiplier)
        return converted if converted > 0 else default

    try:
        parsed = int(candidate)
    except ValueError:
        return default
    return parsed if parsed > 0 else default
