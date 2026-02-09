import os

import pytest

from config.loader import ConfigError, load_settings


def test_load_settings_with_env_replacement(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MARKET_REST_API_KEY", "secret-key")
    settings = load_settings("config/settings.yaml")

    assert settings["channels"]["market_rest"]["config"]["api_key"] == "secret-key"
    assert settings["channels"]["binance_realtime"]["class"] == "channels.binance_realtime.BinanceRealtimeChannel"


def test_load_settings_raises_when_env_missing(monkeypatch: pytest.MonkeyPatch, tmp_path) -> None:
    content = 'value: "${MISSING_ENV}"\n'
    settings_file = tmp_path / "settings.yaml"
    settings_file.write_text(content, encoding="utf-8")

    monkeypatch.delenv("MISSING_ENV", raising=False)

    with pytest.raises(ConfigError):
        load_settings(settings_file)
