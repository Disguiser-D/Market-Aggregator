from __future__ import annotations

import asyncio
import inspect
import logging
import time
from dataclasses import dataclass
from typing import Any

from channels.base import ChannelStatus, RealtimeChannel
from core.cache import DataCache
from core.logging_setup import configure_logging
from core.realtime_subscription_manager import RealtimeSubscriptionManager
from core.registry import ChannelRegistry
from core.request_validator import RequestValidator
from transport.protocol import QueryRequest, QueryResponse
from transport.publisher import ZMQPublisher
from transport.query_server import ZMQQueryServer


logger = logging.getLogger(__name__)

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

        logging_config = config.get("logging", {}) if isinstance(config, dict) else {}
        if isinstance(logging_config, dict):
            configure_logging(logging_config)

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
            status_handler=self.status_payload,
        )

        self._tasks: list[asyncio.Task[None]] = []
        self._stopped = True
        self._started_at_monotonic: float | None = None
        self._request_validator = RequestValidator(self.registry)
        self._subscription_manager = RealtimeSubscriptionManager()
        self._metrics: dict[str, int] = {
            "query_total": 0,
            "query_failed_total": 0,
            "reconnect_total": 0,
            "realtime_msg_total": 0,
            "subscription_total": 0,
            "subscription_failed_total": 0,
            "unsubscription_total": 0,
            "unsubscription_failed_total": 0,
        }

    async def start(self) -> None:
        if not self._stopped:
            return

        self._stopped = False
        self._started_at_monotonic = time.monotonic()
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
        max_failures = max(int(channel.config.get("max_reconnect_failures", 0)), 0)
        consecutive_failures = 0

        while not self._stopped:
            try:
                await channel.connect()
                await self._restore_realtime_subscriptions(channel)
                backoff = max(int(channel.config.get("reconnect_interval", 1)), 1)
                consecutive_failures = 0
                await channel.run()

                if self._stopped:
                    break

                channel.status = ChannelStatus.DISCONNECTED
            except asyncio.CancelledError:
                raise
            except Exception:
                consecutive_failures += 1
                self._metrics["reconnect_total"] += 1
                logger.exception(
                    "channel loop error: %s failures=%s backoff=%ss",
                    channel.channel_id,
                    consecutive_failures,
                    backoff,
                )
                if max_failures > 0 and consecutive_failures >= max_failures:
                    channel.status = ChannelStatus.ERROR
                    logger.error(
                        "channel entered error status after reconnect failures: %s failures=%s",
                        channel.channel_id,
                        consecutive_failures,
                    )
                    break

                channel.status = ChannelStatus.RECONNECTING
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, max_backoff)

    async def _restore_realtime_subscriptions(self, channel: RealtimeChannel) -> None:
        snapshot = self._subscription_manager.snapshot_for_channel(channel.channel_id)
        for exchange, payload in snapshot.items():
            symbols, data_types = payload
            if not symbols:
                continue
            await channel.subscribe(
                exchange=exchange,
                symbols=symbols,
                data_types=data_types or ["ticker"],
            )

    async def _on_realtime_data(self, data) -> None:
        self._metrics["realtime_msg_total"] += 1
        self.cache.update(data)
        await self._publisher.publish(data)

    async def handle_query(self, request: QueryRequest) -> QueryResponse:
        if request.action == "subscribe":
            return await self._handle_subscribe(request)
        if request.action == "unsubscribe":
            return await self._handle_unsubscribe(request)

        self._metrics["query_total"] += 1
        started = time.perf_counter()
        try:
            normalized = self._request_validator.validate_query(request)
            data = await normalized.channel.query(
                exchange=normalized.exchange,
                symbol=normalized.symbol,
                data_type=normalized.data_type,
                params=normalized.params,
            )
        except Exception as exc:
            self._metrics["query_failed_total"] += 1
            logger.exception("query failed exchange=%s", request.exchange)
            return QueryResponse.fail(request.request_id, str(exc))

        elapsed_ms = (time.perf_counter() - started) * 1000
        return QueryResponse.success(
            request_id=request.request_id,
            data=data,
            meta={
                "exchange": normalized.exchange,
                "symbol": normalized.symbol,
                "channel": normalized.channel.channel_id,
                "query_time_ms": elapsed_ms,
            },
        )

    async def _handle_subscribe(self, request: QueryRequest) -> QueryResponse:
        self._metrics["subscription_total"] += 1
        try:
            normalized_results = self._request_validator.validate_realtime_subscription(request)
            result_items: list[dict[str, Any]] = []
            for normalized in normalized_results:
                symbols_to_add, data_types_to_add = self._subscription_manager.subscribe(
                    channel_id=normalized.channel.channel_id,
                    exchange=normalized.exchange,
                    symbols=normalized.symbols,
                    data_types=normalized.data_types,
                    client_id=normalized.client_id,
                )
                if symbols_to_add:
                    await normalized.channel.subscribe(
                        exchange=normalized.exchange,
                        symbols=symbols_to_add,
                        data_types=data_types_to_add,
                    )

                result_items.append(
                    {
                        "channel": normalized.channel.channel_id,
                        "exchange": normalized.exchange,
                        "symbols": normalized.symbols,
                        "data_types": normalized.data_types,
                        "activated_symbols": symbols_to_add,
                        "activated_data_types": data_types_to_add,
                    }
                )

            return QueryResponse.success(
                request.request_id,
                {
                    "action": "subscribe",
                    "items": result_items,
                    "active_subscriptions": self._subscription_manager.active_entries,
                },
            )
        except Exception as exc:
            self._metrics["subscription_failed_total"] += 1
            logger.exception("subscribe failed exchange=%s", request.exchange)
            return QueryResponse.fail(request.request_id, str(exc))

    async def _handle_unsubscribe(self, request: QueryRequest) -> QueryResponse:
        self._metrics["unsubscription_total"] += 1
        try:
            normalized_results = self._request_validator.validate_realtime_subscription(request)
            result_items: list[dict[str, Any]] = []
            for normalized in normalized_results:
                symbols_to_remove, data_types_to_remove = self._subscription_manager.unsubscribe(
                    channel_id=normalized.channel.channel_id,
                    exchange=normalized.exchange,
                    symbols=normalized.symbols,
                    data_types=normalized.data_types,
                    client_id=normalized.client_id,
                )
                if symbols_to_remove:
                    await normalized.channel.unsubscribe(
                        exchange=normalized.exchange,
                        symbols=symbols_to_remove,
                        data_types=data_types_to_remove,
                    )

                result_items.append(
                    {
                        "channel": normalized.channel.channel_id,
                        "exchange": normalized.exchange,
                        "symbols": normalized.symbols,
                        "data_types": normalized.data_types,
                        "deactivated_symbols": symbols_to_remove,
                        "deactivated_data_types": data_types_to_remove,
                    }
                )

            return QueryResponse.success(
                request.request_id,
                {
                    "action": "unsubscribe",
                    "items": result_items,
                    "active_subscriptions": self._subscription_manager.active_entries,
                },
            )
        except Exception as exc:
            self._metrics["unsubscription_failed_total"] += 1
            logger.exception("unsubscribe failed exchange=%s", request.exchange)
            return QueryResponse.fail(request.request_id, str(exc))

    def status_payload(self) -> dict[str, Any]:
        if self._started_at_monotonic is None:
            uptime_seconds = 0.0
        elif self._stopped:
            uptime_seconds = 0.0
        else:
            uptime_seconds = max(time.monotonic() - self._started_at_monotonic, 0.0)

        realtime_channels = {
            channel.channel_id: channel.status.value
            for channel in self.registry.get_all_realtime_channels()
        }
        query_channels = {
            channel.channel_id: channel.status.value
            for channel in self.registry.get_all_query_channels()
        }

        return {
            "running": not self._stopped,
            "realtime_channels": realtime_channels,
            "query_channels": query_channels,
            "active_realtime_subscriptions": self._subscription_manager.active_entries,
            "exchanges": self.registry.get_all_exchanges(),
            "active_tasks": len(self._tasks),
            "uptime_seconds": round(uptime_seconds, 3),
            "metrics": dict(self._metrics),
        }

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
