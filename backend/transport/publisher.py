from __future__ import annotations

import msgpack
import zmq
import zmq.asyncio

from core.models import MarketData


class ZMQPublisher:
    def __init__(self, config: dict):
        self.bind_address = config["bind_address"]
        self.hwm = config.get("hwm", 1000)
        self._ctx: zmq.asyncio.Context | None = None
        self._socket: zmq.asyncio.Socket | None = None

    async def start(self) -> None:
        if self._socket is not None:
            return

        self._ctx = zmq.asyncio.Context()
        self._socket = self._ctx.socket(zmq.PUB)
        self._socket.set_hwm(self.hwm)
        self._socket.bind(self.bind_address)

    async def stop(self) -> None:
        if self._socket is not None:
            self._socket.close(linger=0)
            self._socket = None
        if self._ctx is not None:
            self._ctx.term()
            self._ctx = None

    async def publish(self, data: MarketData) -> None:
        if self._socket is None:
            raise RuntimeError("publisher not started")

        topic = f"{data.exchange}.{data.symbol}.{data.data_type}".encode("utf-8")
        payload = msgpack.packb(data.to_dict(), use_bin_type=True)
        await self._socket.send_multipart([topic, payload])

