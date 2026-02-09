from __future__ import annotations

from channels.base import BaseChannel, ChannelType, QueryChannel, RealtimeChannel


class ChannelRegistry:
    def __init__(self) -> None:
        self._exchange_channels: dict[str, list[tuple[BaseChannel, ChannelType]]] = {}
        self._channels: dict[str, BaseChannel] = {}
        self._channel_exchanges: dict[str, list[str]] = {}

    def register_channel(self, channel: BaseChannel, exchanges: list[str]) -> None:
        self._channels[channel.channel_id] = channel
        self._channel_exchanges[channel.channel_id] = list(exchanges)
        for exchange in exchanges:
            if exchange not in self._exchange_channels:
                self._exchange_channels[exchange] = []
            self._exchange_channels[exchange].append((channel, channel.channel_type))

    def get_realtime_channels(self, exchange: str) -> list[RealtimeChannel]:
        return [
            channel
            for channel, channel_type in self._exchange_channels.get(exchange, [])
            if channel_type == ChannelType.REALTIME
        ]

    def get_query_channels(self, exchange: str) -> list[QueryChannel]:
        return [
            channel
            for channel, channel_type in self._exchange_channels.get(exchange, [])
            if channel_type == ChannelType.QUERY
        ]

    def get_all_realtime_channels(self) -> list[RealtimeChannel]:
        return [
            channel
            for channel in self._channels.values()
            if channel.channel_type == ChannelType.REALTIME
        ]

    def get_all_query_channels(self) -> list[QueryChannel]:
        return [
            channel
            for channel in self._channels.values()
            if channel.channel_type == ChannelType.QUERY
        ]

    def get_all_exchanges(self) -> list[str]:
        return list(self._exchange_channels.keys())

    def get_channel(self, channel_id: str) -> BaseChannel | None:
        return self._channels.get(channel_id)

    def get_channel_exchanges(self, channel_id: str) -> list[str]:
        return list(self._channel_exchanges.get(channel_id, []))
