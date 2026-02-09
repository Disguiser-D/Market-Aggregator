from __future__ import annotations

from pathlib import Path

from channels.binance_archive import BinanceArchiveDataSource


def test_merge_ranges_merges_overlap_and_adjacency(tmp_path: Path) -> None:
    source = BinanceArchiveDataSource(
        base_url="https://data.binance.vision",
        cache_dir=str(tmp_path),
        timeout=10,
        max_retries=1,
        retry_interval=0,
    )

    merged = source._merge_ranges([(1, 2), (3, 5), (10, 10), (8, 9), (12, 15)])
    assert merged == [(1, 5), (8, 10), (12, 15)]


def test_day_token_to_ms_returns_full_day_range(tmp_path: Path) -> None:
    source = BinanceArchiveDataSource(
        base_url="https://data.binance.vision",
        cache_dir=str(tmp_path),
        timeout=10,
        max_retries=1,
        retry_interval=0,
    )

    start_ms, end_ms = source._day_token_to_ms("2024-01-02")
    assert end_ms - start_ms == 86_400_000 - 1

