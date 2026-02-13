import asyncio
import socket

import msgpack
import pytest
import zmq
import zmq.asyncio

from core.models import TickerData
from transport.protocol import QueryResponse
from transport.publisher import ZMQPublisher
from transport.query_server import ZMQQueryServer


def _free_tcp_address() -> str:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    return f"tcp://127.0.0.1:{port}"


def _make_ticker() -> TickerData:
    return TickerData(
        exchange="binance",
        symbol="BTC-USDT",
        channel="crypto_ws",
        timestamp=1739000000000.0,
        received_at=1739000000100.0,
        last_price=45000.1,
        bid_price=44999.9,
        ask_price=45000.2,
        bid_size=1.2,
        ask_size=0.8,
        volume_24h=123456.7,
        high_24h=47000.0,
        low_24h=43000.0,
        change_pct_24h=1.52,
    )


@pytest.mark.asyncio
async def test_zmq_publisher_publish() -> None:
    address = _free_tcp_address()
    publisher = ZMQPublisher({"bind_address": address, "hwm": 100})

    ctx = zmq.asyncio.Context()
    sub = ctx.socket(zmq.SUB)
    sub.setsockopt(zmq.SUBSCRIBE, b"binance.BTC-USDT")
    sub.connect(address)

    try:
        await publisher.start()
        await asyncio.sleep(0.1)

        data = _make_ticker()
        recv_task = asyncio.ensure_future(sub.recv_multipart())
        try:
            for _ in range(20):
                await publisher.publish(data)
                done, _ = await asyncio.wait({recv_task}, timeout=0.1)
                if done:
                    break
            topic, payload = await asyncio.wait_for(recv_task, timeout=0.2)
        finally:
            if not recv_task.done():
                recv_task.cancel()
        unpacked = msgpack.unpackb(payload, raw=False)

        assert topic.decode("utf-8") == "binance.BTC-USDT.ticker"
        assert unpacked["exchange"] == "binance"
        assert unpacked["symbol"] == "BTC-USDT"
        assert unpacked["data_type"] == "ticker"
    finally:
        sub.close(linger=0)
        ctx.term()
        await publisher.stop()


@pytest.mark.asyncio
async def test_zmq_query_server_success() -> None:
    address = _free_tcp_address()

    async def handler(request):
        assert request.exchange == "bitget"
        return QueryResponse.success(request.request_id, _make_ticker(), meta={"channel": "demo"})

    server = ZMQQueryServer(
        {"bind_address": address, "hwm": 100, "timeout": 2},
        query_handler=handler,
    )
    await server.start()

    ctx = zmq.asyncio.Context()
    dealer = ctx.socket(zmq.DEALER)
    dealer.connect(address)
    try:
        await asyncio.sleep(0.1)

        request_id = b"req-123"
        payload = msgpack.packb(
            {
                "action": "query",
                "exchange": "bitget",
                "symbol": "BTC-USDT",
                "data_type": "ticker",
            },
            use_bin_type=True,
        )
        await dealer.send_multipart([b"", request_id, payload])

        empty, response_id, response_payload = await asyncio.wait_for(
            dealer.recv_multipart(),
            timeout=2,
        )
        response = msgpack.unpackb(response_payload, raw=False)

        assert empty == b""
        assert response_id == request_id
        assert response["status"] == "ok"
        assert response["request_id"] == "req-123"
        assert response["meta"] == {"channel": "demo"}
        assert response["data"]["data_type"] == "ticker"
    finally:
        dealer.close(linger=0)
        ctx.term()
        await server.stop()


@pytest.mark.asyncio
async def test_zmq_query_server_timeout() -> None:
    address = _free_tcp_address()

    async def handler(_request):
        await asyncio.sleep(0.2)
        return QueryResponse.success("late", _make_ticker())

    server = ZMQQueryServer(
        {"bind_address": address, "hwm": 100, "timeout": 0.05},
        query_handler=handler,
    )
    await server.start()

    ctx = zmq.asyncio.Context()
    dealer = ctx.socket(zmq.DEALER)
    dealer.connect(address)
    try:
        await asyncio.sleep(0.1)

        request_id = b"req-timeout"
        payload = msgpack.packb(
            {
                "action": "query",
                "exchange": "bitget",
                "symbol": "BTC-USDT",
                "data_type": "ticker",
            },
            use_bin_type=True,
        )
        await dealer.send_multipart([b"", request_id, payload])

        empty, response_id, response_payload = await asyncio.wait_for(
            dealer.recv_multipart(),
            timeout=2,
        )
        response = msgpack.unpackb(response_payload, raw=False)

        assert empty == b""
        assert response_id == request_id
        assert response["status"] == "error"
        assert response["request_id"] == "req-timeout"
        assert response["error"] == "Query timeout"
    finally:
        dealer.close(linger=0)
        ctx.term()
        await server.stop()


@pytest.mark.asyncio
async def test_zmq_query_server_status_action() -> None:
    address = _free_tcp_address()

    async def handler(_request):
        return QueryResponse.fail("unexpected", "query should not be called")

    server = ZMQQueryServer(
        {"bind_address": address, "hwm": 100, "timeout": 2},
        query_handler=handler,
        status_handler=lambda: {
            "running": True,
            "metrics": {"query_total": 1, "query_failed_total": 0},
        },
    )
    await server.start()

    ctx = zmq.asyncio.Context()
    dealer = ctx.socket(zmq.DEALER)
    dealer.connect(address)
    try:
        await asyncio.sleep(0.1)

        request_id = b"req-status"
        payload = msgpack.packb(
            {
                "action": "status",
            },
            use_bin_type=True,
        )
        await dealer.send_multipart([b"", request_id, payload])

        empty, response_id, response_payload = await asyncio.wait_for(
            dealer.recv_multipart(),
            timeout=2,
        )
        response = msgpack.unpackb(response_payload, raw=False)

        assert empty == b""
        assert response_id == request_id
        assert response["status"] == "ok"
        assert response["request_id"] == "req-status"
        assert response["data"]["running"] is True
        assert response["data"]["metrics"]["query_total"] == 1
    finally:
        dealer.close(linger=0)
        ctx.term()
        await server.stop()


@pytest.mark.asyncio
async def test_zmq_query_server_subscribe_action() -> None:
    address = _free_tcp_address()

    async def handler(request):
        assert request.action == "subscribe"
        assert request.exchange == "binance"
        assert request.symbols == ["BTC-USDT"]
        assert request.data_types == ["ticker"]
        return QueryResponse.success(
            request.request_id,
            {"action": "subscribe", "active_subscriptions": 1},
            meta={"channel": "rt"},
        )

    server = ZMQQueryServer(
        {"bind_address": address, "hwm": 100, "timeout": 2},
        query_handler=handler,
    )
    await server.start()

    ctx = zmq.asyncio.Context()
    dealer = ctx.socket(zmq.DEALER)
    dealer.connect(address)
    try:
        await asyncio.sleep(0.1)

        request_id = b"req-sub"
        payload = msgpack.packb(
            {
                "action": "subscribe",
                "exchange": "binance",
                "symbols": ["BTC-USDT"],
                "data_types": ["ticker"],
            },
            use_bin_type=True,
        )
        await dealer.send_multipart([b"", request_id, payload])

        empty, response_id, response_payload = await asyncio.wait_for(
            dealer.recv_multipart(),
            timeout=2,
        )
        response = msgpack.unpackb(response_payload, raw=False)

        assert empty == b""
        assert response_id == request_id
        assert response["status"] == "ok"
        assert response["request_id"] == "req-sub"
        assert response["data"]["action"] == "subscribe"
        assert response["data"]["active_subscriptions"] == 1
    finally:
        dealer.close(linger=0)
        ctx.term()
        await server.stop()
