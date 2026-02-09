import msgpack

from core.models import MarketData, TickerData


def test_market_data_to_from_dict_roundtrip() -> None:
    ticker = TickerData(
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

    packed = msgpack.packb(ticker.to_dict(), use_bin_type=True)
    unpacked = msgpack.unpackb(packed, raw=False)
    restored = MarketData.from_dict(unpacked)

    assert isinstance(restored, TickerData)
    assert restored.exchange == "binance"
    assert restored.symbol == "BTC-USDT"
    assert restored.last_price == 45000.1

