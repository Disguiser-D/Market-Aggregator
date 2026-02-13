from core.realtime_subscription_manager import RealtimeSubscriptionManager


def test_subscription_manager_reference_count_without_client_id() -> None:
    manager = RealtimeSubscriptionManager()

    added_symbols, added_types = manager.subscribe(
        channel_id="rt",
        exchange="binance",
        symbols=["BTC-USDT"],
        data_types=["ticker"],
        client_id=None,
    )
    assert added_symbols == ["BTC-USDT"]
    assert added_types == ["ticker"]
    assert manager.active_entries == 1

    added_symbols, added_types = manager.subscribe(
        channel_id="rt",
        exchange="binance",
        symbols=["BTC-USDT"],
        data_types=["ticker"],
        client_id=None,
    )
    assert added_symbols == []
    assert added_types == []
    assert manager.active_entries == 1

    removed_symbols, removed_types = manager.unsubscribe(
        channel_id="rt",
        exchange="binance",
        symbols=["BTC-USDT"],
        data_types=["ticker"],
        client_id=None,
    )
    assert removed_symbols == []
    assert removed_types == []
    assert manager.active_entries == 1

    removed_symbols, removed_types = manager.unsubscribe(
        channel_id="rt",
        exchange="binance",
        symbols=["BTC-USDT"],
        data_types=["ticker"],
        client_id=None,
    )
    assert removed_symbols == ["BTC-USDT"]
    assert removed_types == ["ticker"]
    assert manager.active_entries == 0


def test_subscription_manager_with_client_id_deduplicates() -> None:
    manager = RealtimeSubscriptionManager()

    added_symbols, added_types = manager.subscribe(
        channel_id="rt",
        exchange="binance",
        symbols=["ETH-USDT"],
        data_types=["ticker"],
        client_id="c1",
    )
    assert added_symbols == ["ETH-USDT"]
    assert added_types == ["ticker"]

    added_symbols, added_types = manager.subscribe(
        channel_id="rt",
        exchange="binance",
        symbols=["ETH-USDT"],
        data_types=["ticker"],
        client_id="c1",
    )
    assert added_symbols == []
    assert added_types == []

    snapshot = manager.snapshot_for_channel("rt")
    assert snapshot == {"binance": (["ETH-USDT"], ["ticker"])}

    removed_symbols, removed_types = manager.unsubscribe(
        channel_id="rt",
        exchange="binance",
        symbols=["ETH-USDT"],
        data_types=["ticker"],
        client_id="c1",
    )
    assert removed_symbols == ["ETH-USDT"]
    assert removed_types == ["ticker"]
    assert manager.snapshot_for_channel("rt") == {}

