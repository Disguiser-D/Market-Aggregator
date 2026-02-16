from __future__ import annotations

from unittest.mock import AsyncMock, patch

import pytest

from channels.polymarket_query import PolymarketQueryChannel
from core.models import TradeData


class FakeResponse:
    def __init__(self, status: int, payload):
        self.status = status
        self._payload = payload

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return None

    async def json(self, content_type=None):
        return self._payload

    async def text(self):
        return str(self._payload)


class FakeSession:
    def __init__(self, responses: list[FakeResponse]):
        self._responses = list(responses)
        self.calls: list[tuple[str, str, dict | None, dict | None, float]] = []
        self.closed = False

    def _pop(self) -> FakeResponse:
        if not self._responses:
            raise RuntimeError("no fake response configured")
        return self._responses.pop(0)

    def get(self, url: str, params: dict | None = None, headers: dict | None = None, timeout: float = 10):
        self.calls.append(("get", url, params, headers, timeout))
        return self._pop()

    def post(self, url: str, json: dict | None = None, headers: dict | None = None, timeout: float = 10):
        self.calls.append(("post", url, json, headers, timeout))
        return self._pop()

    async def close(self):
        self.closed = True


@pytest.mark.asyncio
async def test_query_data_api_by_token_and_date_aggregates_1s() -> None:
    channel = PolymarketQueryChannel(
        channel_id="pm_q",
        config={
            "exchanges": ["polymarket"],
            "data_api_page_limit": 2,
            "data_api_max_pages": 10,
        },
    )
    fake_session = FakeSession(
        [
            FakeResponse(
                200,
                [
                    {"id": "1", "asset": "111", "timestamp": 1707436801, "price": 0.6, "size": 1.0, "side": "BUY"},
                    {"id": "2", "asset": "111", "timestamp": 1707436801, "price": 0.7, "size": 2.0, "side": "SELL"},
                ],
            ),
            FakeResponse(
                200,
                [
                    {"id": "3", "asset": "111", "timestamp": 1707436802, "price": 0.65, "size": 3.0, "side": "BUY"}
                ],
            ),
        ]
    )
    channel._session = fake_session

    with patch("channels.polymarket_query.time.time", return_value=1707523300.5):
        result = await channel.query(
            exchange="polymarket",
            symbol="111",
            data_type="trades",
            params={
                "date": "2024-02-09",
                "token_id": "111",
                "price_mode": "last",
            },
        )

    assert isinstance(result, TradeData)
    assert len(result.trades) == 2
    assert result.trades[0]["timestamp"] == 1707436801000.0
    assert result.trades[0]["price"] == 0.7
    assert result.trades[0]["size"] == 3.0
    assert result.trades[0]["side"] == "sell"
    assert result.trades[1]["timestamp"] == 1707436802000.0

    first_call = fake_session.calls[0]
    assert first_call[0] == "get"
    assert first_call[2]["startTs"] == 1707436800
    assert first_call[2]["endTs"] == 1707523200
    assert first_call[2]["asset"] == "111"

    await channel.close()
    assert fake_session.closed is True


@pytest.mark.asyncio
async def test_query_slug_resolves_token_via_gamma_and_outcome() -> None:
    channel = PolymarketQueryChannel(
        channel_id="pm_q",
        config={
            "exchanges": ["polymarket"],
            "data_api_page_limit": 100,
        },
    )
    fake_session = FakeSession(
        [
            FakeResponse(
                200,
                [
                    {
                        "slug": "eth-updown-15m-1770626700",
                        "active": True,
                        "conditionId": "0xabc",
                        "outcomes": '["Yes", "No"]',
                        "clobTokenIds": '["111", "222"]',
                    }
                ],
            ),
            FakeResponse(
                200,
                [
                    {
                        "id": "x",
                        "asset": "222",
                        "conditionId": "0xabc",
                        "timestamp": 1707436801,
                        "price": 0.31,
                        "size": 1.5,
                        "side": "SELL",
                    }
                ],
            ),
        ]
    )
    channel._session = fake_session

    result = await channel.query(
        exchange="polymarket",
        symbol="eth-updown-15m-1770626700",
        data_type="trades",
        params={
            "date": "2024-02-09",
            "outcome": "No",
            "source": "data_api",
        },
    )

    assert isinstance(result, TradeData)
    assert result.symbol == "eth-updown-15m-1770626700:No"
    assert len(result.trades) == 1
    data_api_call = fake_session.calls[1]
    assert data_api_call[0] == "get"
    assert data_api_call[2]["asset"] == "222"
    assert data_api_call[2]["market"] == "0xabc"


@pytest.mark.asyncio
async def test_query_graph_source_parses_payload() -> None:
    channel = PolymarketQueryChannel(
        channel_id="pm_q",
        config={
            "exchanges": ["polymarket"],
            "graph_url": "https://graph.example/graphql",
            "graph_entity": "transactions",
            "graph_request_method": "post",
        },
    )
    fake_session = FakeSession(
        [
            FakeResponse(
                200,
                {
                    "data": {
                        "transactions": [
                            {
                                "id": "g-1",
                                "timestamp": "1707436801",
                                "tradeAmount": "2.0",
                                "pricePerShare": "0.4",
                                "outcomeIndex": "1",
                                "side": "BUY",
                            }
                        ]
                    }
                },
            )
        ]
    )
    channel._session = fake_session

    result = await channel.query(
        exchange="polymarket",
        symbol="0xabc",
        data_type="trades",
        params={
            "date": "2024-02-09",
            "source": "graph",
            "condition_id": "0xabc",
            "outcome_index": 1,
        },
    )

    assert isinstance(result, TradeData)
    assert len(result.trades) == 1
    assert result.trades[0]["timestamp"] == 1707436801000.0
    assert result.trades[0]["price"] == 0.4
    assert result.trades[0]["size"] == 2.0

    graph_call = fake_session.calls[0]
    assert graph_call[0] == "post"
    assert graph_call[1] == "https://graph.example/graphql"
    assert "transactions" in graph_call[2]["query"]
    assert 'outcomeIndex: "1"' in graph_call[2]["query"]


@pytest.mark.asyncio
async def test_query_clob_source_paginates_until_older_than_start() -> None:
    channel = PolymarketQueryChannel(
        channel_id="pm_q",
        config={
            "exchanges": ["polymarket"],
            "clob_api_key": "demo-key",
            "clob_page_limit": 2,
            "clob_max_pages": 10,
            "clob_sleep_seconds": 0,
        },
    )
    fake_session = FakeSession(
        [
            FakeResponse(
                200,
                [
                    {"id": "10", "asset": "111", "timestamp": 1707523205, "price": 0.6, "size": 1.0, "side": "BUY"},
                    {"id": "9", "asset": "111", "timestamp": 1707436801, "price": 0.55, "size": 2.0, "side": "SELL"},
                ],
            ),
            FakeResponse(
                200,
                [
                    {"id": "8", "asset": "111", "timestamp": 1707436799, "price": 0.52, "size": 3.0, "side": "BUY"}
                ],
            ),
        ]
    )
    channel._session = fake_session

    result = await channel.query(
        exchange="polymarket",
        symbol="111",
        data_type="trades",
        params={
            "date": "2024-02-09",
            "token_id": "111",
            "source": "clob",
        },
    )

    assert isinstance(result, TradeData)
    assert len(result.trades) == 1
    assert result.trades[0]["timestamp"] == 1707436801000.0
    assert result.trades[0]["price"] == 0.55

    assert len(fake_session.calls) == 2
    first_call = fake_session.calls[0]
    second_call = fake_session.calls[1]
    assert first_call[0] == "get"
    assert first_call[2]["market"] == "111"
    assert second_call[2]["after"] == "9"
    assert first_call[3] is not None
    assert first_call[3].get("X-Api-Key") == "demo-key"


@pytest.mark.asyncio
async def test_query_clob_requires_token_id() -> None:
    channel = PolymarketQueryChannel(
        channel_id="pm_q",
        config={
            "exchanges": ["polymarket"],
            "clob_api_key": "demo-key",
        },
    )
    fake_session = FakeSession([FakeResponse(200, [])])
    channel._session = fake_session

    with pytest.raises(ValueError, match="requires token_id"):
        await channel.query(
            exchange="polymarket",
            symbol="topic-slug",
            data_type="trades",
            params={
                "date": "2024-02-09",
                "source": "clob",
            },
        )

    assert len(fake_session.calls) == 1
    assert fake_session.calls[0][1].endswith("/markets")


@pytest.mark.asyncio
async def test_query_require_complete_without_subgraph_url_fails_early() -> None:
    channel = PolymarketQueryChannel(
        channel_id="pm_q",
        config={
            "exchanges": ["polymarket"],
            "subgraph_url": "",
        },
    )

    with pytest.raises(ValueError, match="requires subgraph_url"):
        await channel.query(
            exchange="polymarket",
            symbol="111",
            data_type="trades",
            params={
                "date": "2024-02-09",
                "source": "data_api",
                "require_complete": True,
            },
        )


@pytest.mark.asyncio
async def test_query_require_complete_forces_subgraph_source() -> None:
    channel = PolymarketQueryChannel(
        channel_id="pm_q",
        config={
            "exchanges": ["polymarket"],
        },
    )

    subgraph_mock = AsyncMock(
        return_value=[
            {
                "id": "s-1",
                "timestamp_sec": 1707436801,
                "price": 0.55,
                "size": 2.0,
                "side": "sell",
                "asset": "111",
                "condition_id": None,
                "outcome_index": None,
            }
        ]
    )
    with patch.object(channel, "_query_subgraph_trades", subgraph_mock):
        result = await channel.query(
            exchange="polymarket",
            symbol="111",
            data_type="trades",
            params={
                "date": "2024-02-09",
                "source": "data_api",
                "require_complete": True,
            },
        )

    assert isinstance(result, TradeData)
    assert len(result.trades) == 1
    subgraph_mock.assert_awaited_once()
    assert subgraph_mock.await_args.kwargs["token_id"] == "111"


@pytest.mark.asyncio
async def test_query_require_complete_subgraph_incomplete_raises() -> None:
    channel = PolymarketQueryChannel(
        channel_id="pm_q",
        config={
            "exchanges": ["polymarket"],
        },
    )

    subgraph_mock = AsyncMock(side_effect=RuntimeError("incomplete"))
    with patch.object(channel, "_query_subgraph_trades", subgraph_mock):
        with pytest.raises(RuntimeError, match="incomplete"):
            await channel.query(
                exchange="polymarket",
                symbol="111",
                data_type="trades",
                params={
                    "date": "2024-02-09",
                    "source": "data_api",
                    "require_complete": True,
                },
            )


@pytest.mark.asyncio
async def test_query_data_api_token_id_symbol_does_not_trigger_gamma_lookup() -> None:
    channel = PolymarketQueryChannel(
        channel_id="pm_q",
        config={
            "exchanges": ["polymarket"],
            "data_api_page_limit": 100,
        },
    )
    fake_session = FakeSession(
        [
            FakeResponse(
                200,
                [
                    {
                        "id": "x",
                        "asset": "111",
                        "timestamp": 1707436801,
                        "price": 0.4,
                        "size": 2.0,
                        "side": "BUY",
                    }
                ],
            )
        ]
    )
    channel._session = fake_session

    result = await channel.query(
        exchange="polymarket",
        symbol="111",
        data_type="trades",
        params={
            "date": "2024-02-09",
            "source": "data_api",
        },
    )

    assert isinstance(result, TradeData)
    assert len(result.trades) == 1
    assert len(fake_session.calls) == 1
    assert fake_session.calls[0][1].endswith("/trades")
