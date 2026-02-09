from __future__ import annotations

import importlib
from typing import Any

from channels.base import BaseChannel
from core.registry import ChannelRegistry


class ChannelFactoryError(RuntimeError):
    pass


def load_channel_class(class_path: str) -> type[BaseChannel]:
    if not class_path or "." not in class_path:
        raise ChannelFactoryError(f"invalid channel class path: {class_path!r}")

    module_name, class_name = class_path.rsplit(".", 1)
    try:
        module = importlib.import_module(module_name)
    except Exception as exc:
        raise ChannelFactoryError(f"failed to import module {module_name!r}") from exc

    try:
        channel_cls = getattr(module, class_name)
    except AttributeError as exc:
        raise ChannelFactoryError(
            f"channel class {class_name!r} not found in module {module_name!r}"
        ) from exc

    if not isinstance(channel_cls, type) or not issubclass(channel_cls, BaseChannel):
        raise ChannelFactoryError(
            f"{class_path!r} must be a subclass of channels.base.BaseChannel"
        )
    return channel_cls


def create_channel(channel_id: str, channel_config: dict[str, Any]) -> tuple[BaseChannel, list[str]]:
    class_path = channel_config.get("class")
    if not isinstance(class_path, str) or not class_path:
        raise ChannelFactoryError(f"channel {channel_id!r} missing valid class")

    channel_cls = load_channel_class(class_path)
    config = channel_config.get("config", {})
    if not isinstance(config, dict):
        raise ChannelFactoryError(f"channel {channel_id!r} config must be a dict")

    try:
        channel = channel_cls(channel_id=channel_id, config=config)
    except Exception as exc:
        raise ChannelFactoryError(f"failed to initialize channel {channel_id!r}") from exc

    expected_type = channel_config.get("type")
    if expected_type is not None:
        if not isinstance(expected_type, str):
            raise ChannelFactoryError(f"channel {channel_id!r} type must be a string")
        if channel.channel_type.value != expected_type:
            raise ChannelFactoryError(
                f"channel {channel_id!r} type mismatch: config={expected_type!r}, "
                f"actual={channel.channel_type.value!r}"
            )

    exchanges = channel_config.get("exchanges")
    if exchanges is None:
        exchanges = channel.get_supported_exchanges()
    if not isinstance(exchanges, list) or not all(isinstance(item, str) for item in exchanges):
        raise ChannelFactoryError(f"channel {channel_id!r} exchanges must be list[str]")

    return channel, exchanges


def build_registry(settings: dict[str, Any]) -> ChannelRegistry:
    channels_config = settings.get("channels", {})
    if not isinstance(channels_config, dict):
        raise ChannelFactoryError("settings.channels must be a mapping")

    registry = ChannelRegistry()
    for channel_id, channel_config in channels_config.items():
        if not isinstance(channel_id, str):
            raise ChannelFactoryError("channel id must be a string")
        if not isinstance(channel_config, dict):
            raise ChannelFactoryError(f"channel {channel_id!r} config must be a mapping")

        channel, exchanges = create_channel(channel_id, channel_config)
        registry.register_channel(channel, exchanges)

    return registry
