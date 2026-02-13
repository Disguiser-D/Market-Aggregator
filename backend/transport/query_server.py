from __future__ import annotations

import asyncio
import inspect
import logging
from collections.abc import Awaitable, Callable
from typing import Any

import msgpack
import zmq
import zmq.asyncio

from .protocol import QueryRequest, QueryResponse


logger = logging.getLogger(__name__)


class ZMQQueryServer:
    def __init__(
        self,
        config: dict,
        query_handler: Callable[[QueryRequest], Awaitable[QueryResponse]],
        status_handler: Callable[[], dict[str, Any] | Awaitable[dict[str, Any]]] | None = None,
    ):
        self.bind_address = config["bind_address"]
        self.hwm = config.get("hwm", 100)
        self.timeout = config.get("timeout", 30)
        self._query_handler = query_handler
        self._status_handler = status_handler

        self._ctx: zmq.asyncio.Context | None = None
        self._socket: zmq.asyncio.Socket | None = None
        self._recv_task: asyncio.Task[None] | None = None
        self._request_tasks: set[asyncio.Task[None]] = set()

    async def start(self) -> None:
        if self._socket is not None:
            return

        self._ctx = zmq.asyncio.Context()
        self._socket = self._ctx.socket(zmq.ROUTER)
        self._socket.set_hwm(self.hwm)
        self._socket.bind(self.bind_address)
        self._recv_task = asyncio.create_task(self._recv_loop())

    async def stop(self) -> None:
        if self._recv_task is not None:
            self._recv_task.cancel()
            await asyncio.gather(self._recv_task, return_exceptions=True)
            self._recv_task = None

        if self._request_tasks:
            for task in list(self._request_tasks):
                task.cancel()
            await asyncio.gather(*self._request_tasks, return_exceptions=True)
            self._request_tasks.clear()

        if self._socket is not None:
            self._socket.close(linger=0)
            self._socket = None

        if self._ctx is not None:
            self._ctx.term()
            self._ctx = None

    async def _recv_loop(self) -> None:
        assert self._socket is not None

        while True:
            frames = await self._socket.recv_multipart()
            if len(frames) != 4:
                logger.warning("invalid ROUTER frame count: %s", len(frames))
                continue

            identity, empty, request_id, payload = frames
            task = asyncio.create_task(
                self._handle_request(identity, empty, request_id, payload)
            )
            self._request_tasks.add(task)
            task.add_done_callback(self._request_tasks.discard)

    async def _handle_request(
        self,
        identity: bytes,
        empty: bytes,
        request_id: bytes,
        payload: bytes,
    ) -> None:
        if self._socket is None:
            return

        request_id_text = request_id.decode("utf-8", errors="replace")
        try:
            request_data = msgpack.unpackb(payload, raw=False)
            if not isinstance(request_data, dict):
                raise ValueError("request payload must be a dict")

            action = request_data.get("action", "query")
            if action == "status":
                if self._status_handler is None:
                    raise ValueError("status handler is not configured")

                status_payload = self._status_handler()
                if inspect.isawaitable(status_payload):
                    status_payload = await asyncio.wait_for(status_payload, timeout=self.timeout)

                response = QueryResponse.success(request_id_text, status_payload)
            else:
                request = QueryRequest.from_payload(request_data, request_id=request_id_text)
                response = await asyncio.wait_for(
                    self._query_handler(request),
                    timeout=self.timeout,
                )

            if not isinstance(response, QueryResponse):
                raise TypeError("query handler must return QueryResponse")
            response_payload = msgpack.packb(response.to_dict(), use_bin_type=True)
            await self._socket.send_multipart(
                [identity, empty, request_id, response_payload]
            )
        except asyncio.TimeoutError:
            error_response = QueryResponse.fail(request_id_text, "Query timeout")
            await self._send_error(identity, empty, request_id, error_response)
        except Exception as exc:
            logger.exception("request handling error")
            error_response = QueryResponse.fail(request_id_text, str(exc))
            await self._send_error(identity, empty, request_id, error_response)

    async def _send_error(
        self,
        identity: bytes,
        empty: bytes,
        request_id: bytes,
        response: QueryResponse,
    ) -> None:
        if self._socket is None:
            return

        payload = msgpack.packb(response.to_dict(), use_bin_type=True)
        await self._socket.send_multipart([identity, empty, request_id, payload])
