from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Any

import yaml


ENV_PATTERN = re.compile(r"\$\{([A-Z0-9_]+)\}")


class ConfigError(RuntimeError):
    pass


def load_settings(path: str | Path | None = None) -> dict[str, Any]:
    settings_path = Path(path) if path else Path("config/settings.yaml")
    if not settings_path.exists():
        raise ConfigError(f"settings file not found: {settings_path}")

    with settings_path.open("r", encoding="utf-8") as file:
        raw = yaml.safe_load(file) or {}

    return _resolve_env(raw)


def _resolve_env(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: _resolve_env(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_resolve_env(item) for item in value]
    if isinstance(value, str):
        return _replace_env_vars(value)
    return value


def _replace_env_vars(text: str) -> str:
    def replacement(match: re.Match[str]) -> str:
        var_name = match.group(1)
        if var_name not in os.environ:
            raise ConfigError(f"environment variable not set: {var_name}")
        return os.environ[var_name]

    return ENV_PATTERN.sub(replacement, text)

