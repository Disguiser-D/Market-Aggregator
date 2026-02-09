from __future__ import annotations

import asyncio
import inspect
import logging
import time
from dataclasses import dataclass
from typing import Any

from channels.base import ChannelStatus, RealtimeChannel
from core.cache import DataCache
from core.registry import ChannelRegistry
from transport.protocol import QueryRequest, QueryResponse
from transport.publisher import ZMQPublisher
from transport.query_server import ZMQQueryServer


logger = logging.getLogger(__name__)

DEFAULT_DATA_TYPES = ["ticker", "ohlcv", "orderbook", "trades"]


@dataclass(slots=True)
class EngineStatus:
    running: bool
    realtime_channels: dict[str, str]
    exchanges: list[str]
    active_tasks: int


class Engine:
    def __init__(self, registry: ChannelRegistry, config: dict[str, Any]):
        self.registry = registry
        self.config = config

        engine_config = config.get("engine", {}) if isinstance(config, dict) else {}
        cache_config = engine_config.get("cache", {}) if isinstance(engine_config, dict) else {}
        self.cache = DataCache(cache_config)

        zmq_config = config.get("zmq", {}) if isinstance(config, dict) else {}
        publisher_config = zmq_config.get("publisher", {}) if isinstance(zmq_config, dict) else {}
        query_server_config = (
            zmq_config.get("query_server", {}) if isinstance(zmq_config, dict) else {}
        )

        self._publisher = ZMQPublisher(publisher_config)
        self._query_server = ZMQQueryServer(
            query_server_config,
            query_handler=self.handle_query,
        )

        self._tasks: list[asyncio.Task[None]] = []
        self._stopped = True

    async def start(self) -> None:
        if not self._stopped:
            return

        self._stopped = False
        await self._publisher.start()
        await self._query_server.start()

        for channel in self.registry.get_all_realtime_channels():
            channel.set_on_data_callback(self._on_realtime_data)
            task = asyncio.create_task(self._run_realtime_channel(channel))
            self._tasks.append(task)

    async def stop(self) -> None:
        if self._stopped:
            return
        self._stopped = True

        for channel in self.registry.get_all_realtime_channels():
            try:
                await channel.disconnect()
            except Exception:
                logger.exception("failed to disconnect channel %s", channel.channel_id)

        if self._tasks:
            for task in self._tasks:
                task.cancel()
            await asyncio.gather(*self._tasks, return_exceptions=True)
            self._tasks.clear()

        for channel in self.registry.get_all_query_channels():
            close = getattr(channel, "close", None)
            if close is None:
                continue

            try:
                close_result = close()
                if inspect.isawaitable(close_result):
                    await close_result
            except Exception:
                logger.exception("failed to close query channel %s", channel.channel_id)

        await self._query_server.stop()
        await self._publisher.stop()

    async def _run_realtime_channel(self, channel: RealtimeChannel) -> None:
        backoff = max(int(channel.config.get("reconnect_interval", 1)), 1)
        max_backoff = max(int(channel.config.get("max_reconnect_interval", 60)), 1)

        while not self._stopped:
            try:
                await channel.connect()
                await self._subscribe_channel(channel)
                backoff = max(int(channel.config.get("reconnect_interval", 1)), 1)
                await channel.run()

                if self._stopped:
                    break

                channel.status = ChannelStatus.DISCONNECTED
                channel_exchanges = self.registry.get_channel_exchanges(channel.channel_id)
                if channel_exchanges:
                    for exchange in channel_exchanges:
                        symbols = self._get_exchange_symbols(exchange)
                        if symbols:
                            try:
                                await channel.unsubscribe(
                                    exchange=exchange,
                                    symbols=symbols,
                                    data_types=DEFAULT_DATA_TYPES,
                                )
                            except Exception:
                                logger.exception(
                                    "unsubscribe failed channel=%s exchange=%s",
                                    channel.channel_id,
                                    exchange,
                                )
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("channel loop error: %s", channel.channel_id)
                channel.status = ChannelStatus.RECONNECTING
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, max_backoff)

    async def _subscribe_channel(self, channel: RealtimeChannel) -> None:
        exchanges = self.registry.get_channel_exchanges(channel.channel_id)
        if not exchanges:
            exchanges = channel.get_supported_exchanges()

        for exchange in exchanges:
            symbols = self._get_exchange_symbols(exchange)
            if not symbols:
                continue
            await channel.subscribe(
                exchange=exchange,
                symbols=symbols,
                data_types=DEFAULT_DATA_TYPES,
            )

    def _get_exchange_symbols(self, exchange: str) -> list[str]:
        exchanges_config = self.config.get("exchanges", {})
        exchange_config = exchanges_config.get(exchange, {}) if isinstance(exchanges_config, dict) else {}
        symbols = exchange_config.get("symbols", []) if isinstance(exchange_config, dict) else []
        if not isinstance(symbols, list):
            return []
        return [symbol for symbol in symbols if isinstance(symbol, str)]

    async def _on_realtime_data(self, data) -> None:
        self.cache.update(data)
        await self._publisher.publish(data)

    async def handle_query(self, request: QueryRequest) -> QueryResponse:
        channels = self.registry.get_query_channels(request.exchange)
        if not channels:
            return QueryResponse.fail(
                request.request_id,
                f"No query channel available for exchange: {request.exchange}",
            )

        channel = channels[0]
        started = time.perf_counter()
        try:
            data = await channel.query(
                exchange=request.exchange,
                symbol=request.symbol,
                data_type=request.data_type,
                params=request.params,
            )
        except Exception as exc:
            logger.exception("query failed channel=%s", channel.channel_id)
            return QueryResponse.fail(request.request_id, str(exc))

        elapsed_ms = (time.perf_counter() - started) * 1000
        return QueryResponse.success(
            request_id=request.request_id,
            data=data,
            meta={
                "exchange": request.exchange,
                "symbol": request.symbol,
                "channel": channel.channel_id,
                "query_time_ms": elapsed_ms,
            },
        )

    def status(self) -> EngineStatus:
        realtime_channels = {
            channel.channel_id: channel.status.value
            for channel in self.registry.get_all_realtime_channels()
        }
        return EngineStatus(
            running=not self._stopped,
            realtime_channels=realtime_channels,
            exchanges=self.registry.get_all_exchanges(),
            active_tasks=len(self._tasks),
        )
