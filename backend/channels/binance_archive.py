from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import aiohttp


@dataclass(slots=True)
class ArchiveAggTrades1sResult:
    rows: list[dict[str, Any]]
    missing_ranges: list[tuple[int, int]]


class BinanceArchiveDataSource:
    _MARKET_PATHS = {
        "spot": "spot",
        "um": "futures/um",
    }

    def __init__(
        self,
        *,
        base_url: str,
        cache_dir: str,
        timeout: float,
        max_retries: int,
        retry_interval: float,
    ):
        self._base_url = base_url.rstrip("/")
        self._cache_dir = Path(cache_dir)
        self._timeout = timeout
        self._max_retries = max(max_retries, 1)
        self._retry_interval = max(retry_interval, 0.0)
        self._session: aiohttp.ClientSession | None = None

    async def close(self) -> None:
        session = self._session
        self._session = None
        if session is not None and not session.closed:
            await session.close()

    async def fetch_aggtrades_1s(
        self,
        *,
        symbol: str,
        market: str,
        start_time_ms: int,
        end_time_ms: int,
    ) -> ArchiveAggTrades1sResult:
        if end_time_ms < start_time_ms:
            return ArchiveAggTrades1sResult(rows=[], missing_ranges=[])

        market_path = self._MARKET_PATHS.get(market)
        if market_path is None:
            raise ValueError(f"unsupported archive market: {market}")

        results: list[dict[str, Any]] = []
        missing_months: set[str] = set()
        missing_ranges: list[tuple[int, int]] = []

        for month_token in self._iter_month_tokens(start_time_ms, end_time_ms):
            zip_path = await self._ensure_period_zip(
                market_path=market_path,
                symbol=symbol,
                level="monthly",
                period_token=month_token,
            )
            if zip_path is None:
                missing_months.add(month_token)
                continue

            rows = await asyncio.to_thread(
                self._parse_archive_zip_to_1s,
                zip_path,
                start_time_ms,
                end_time_ms,
            )
            results.extend(rows)

        for day_token in self._iter_day_tokens(start_time_ms, end_time_ms):
            month_token = day_token[:7]
            if month_token not in missing_months:
                continue

            zip_path = await self._ensure_period_zip(
                market_path=market_path,
                symbol=symbol,
                level="daily",
                period_token=day_token,
            )
            if zip_path is None:
                day_start_ms, day_end_ms = self._day_token_to_ms(day_token)
                missing_ranges.append(
                    (
                        max(day_start_ms, start_time_ms),
                        min(day_end_ms, end_time_ms),
                    )
                )
                continue

            rows = await asyncio.to_thread(
                self._parse_archive_zip_to_1s,
                zip_path,
                start_time_ms,
                end_time_ms,
            )
            results.extend(rows)

        if not results:
            merged_missing = self._merge_ranges(missing_ranges)
            return ArchiveAggTrades1sResult(rows=[], missing_ranges=merged_missing)

        deduped: dict[int, dict[str, Any]] = {}
        for row in results:
            ts = int(row.get("timestamp", 0))
            deduped[ts] = row

        merged_missing = self._merge_ranges(missing_ranges)
        return ArchiveAggTrades1sResult(
            rows=[deduped[key] for key in sorted(deduped.keys())],
            missing_ranges=merged_missing,
        )

    async def _ensure_period_zip(
        self,
        *,
        market_path: str,
        symbol: str,
        level: str,
        period_token: str,
    ) -> Path | None:
        file_name = f"{symbol}-aggTrades-{period_token}.zip"
        relative = Path("data") / market_path / level / "aggTrades" / symbol / file_name
        cache_path = self._cache_dir / relative
        if cache_path.exists():
            return cache_path

        url = f"{self._base_url}/{relative.as_posix()}"
        return await self._download_with_cache(url=url, cache_path=cache_path)

    async def _download_with_cache(self, *, url: str, cache_path: Path) -> Path | None:
        cache_path.parent.mkdir(parents=True, exist_ok=True)

        last_error: Exception | None = None
        for attempt in range(self._max_retries):
            try:
                session = await self._ensure_session()
                async with session.get(url, timeout=self._timeout) as response:
                    if response.status == 404:
                        return None
                    if response.status != 200:
                        response_text = await response.text()
                        raise RuntimeError(
                            f"archive download failed: HTTP {response.status} {response_text}".strip()
                        )

                    content = await response.read()
                    tmp_path = cache_path.with_suffix(cache_path.suffix + ".tmp")
                    tmp_path.write_bytes(content)
                    tmp_path.replace(cache_path)
                    return cache_path
            except asyncio.CancelledError:
                raise
            except (aiohttp.ClientError, asyncio.TimeoutError, OSError, RuntimeError) as exc:
                last_error = exc
                if attempt + 1 >= self._max_retries:
                    break
                if self._retry_interval > 0:
                    await asyncio.sleep(self._retry_interval)

        if last_error is None:
            return None
        raise RuntimeError(str(last_error)) from last_error

    async def _ensure_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession()
        return self._session

    def _parse_archive_zip_to_1s(
        self,
        zip_path: Path,
        start_time_ms: int,
        end_time_ms: int,
    ) -> list[dict[str, Any]]:
        try:
            import pandas as pd
        except ImportError as exc:
            raise RuntimeError("pandas is required for archive-based 1s aggregation") from exc

        try:
            raw = pd.read_csv(
                zip_path,
                compression="zip",
                header=None,
                usecols=[0, 1, 2, 5, 6],
                names=["agg_id", "price", "qty", "timestamp", "is_buyer_maker"],
                low_memory=False,
            )
        except ValueError:
            raw = pd.read_csv(
                zip_path,
                compression="zip",
                header=None,
                usecols=[0, 1, 2, 5],
                names=["agg_id", "price", "qty", "timestamp"],
                low_memory=False,
            )
            raw["is_buyer_maker"] = False

        if raw.empty:
            return []

        frame = raw.copy()
        frame["timestamp"] = pd.to_numeric(frame["timestamp"], errors="coerce")
        frame["price"] = pd.to_numeric(frame["price"], errors="coerce")
        frame["qty"] = pd.to_numeric(frame["qty"], errors="coerce")
        frame["agg_id"] = pd.to_numeric(frame["agg_id"], errors="coerce")
        frame = frame.dropna(subset=["timestamp", "price", "qty"])
        if frame.empty:
            return []

        max_ts = float(frame["timestamp"].abs().max())
        if max_ts >= 10_000_000_000_000:
            frame["timestamp"] = (frame["timestamp"] // 1000).astype("int64")
        else:
            frame["timestamp"] = frame["timestamp"].astype("int64")

        frame = frame[(frame["timestamp"] >= start_time_ms) & (frame["timestamp"] <= end_time_ms)]
        if frame.empty:
            return []

        frame = frame.sort_values(["timestamp", "agg_id"], ascending=[True, True])

        side_raw = frame["is_buyer_maker"].astype(str).str.lower()
        frame["side"] = side_raw.isin({"true", "1", "t"}).map({True: "sell", False: "buy"})
        frame["datetime"] = pd.to_datetime(frame["timestamp"], unit="ms", utc=True)
        frame = frame.set_index("datetime")

        ohlc = frame["price"].resample("1s").ohlc()
        volume = frame["qty"].resample("1s").sum().rename("volume")
        notional = (frame["price"] * frame["qty"]).resample("1s").sum().rename("notional")
        side = frame["side"].resample("1s").last().rename("side")

        merged = pd.concat([ohlc, volume, notional, side], axis=1)
        merged = merged.dropna(subset=["open", "close"])  # no trades in this second
        merged = merged[merged["volume"] > 0]
        if merged.empty:
            return []

        merged["vwap"] = merged["notional"] / merged["volume"]
        timestamps_ms = merged.index.asi8 // 1_000_000

        rows: list[dict[str, Any]] = []
        for idx, second_ts in enumerate(timestamps_ms):
            row = merged.iloc[idx]
            rows.append(
                {
                    "timestamp": int(second_ts),
                    "open": float(row["open"]),
                    "high": float(row["high"]),
                    "low": float(row["low"]),
                    "close": float(row["close"]),
                    "volume": float(row["volume"]),
                    "vwap": float(row["vwap"]),
                    "side": str(row["side"]),
                }
            )
        return rows

    def _iter_month_tokens(self, start_time_ms: int, end_time_ms: int) -> list[str]:
        start_dt = datetime.fromtimestamp(start_time_ms / 1000, tz=timezone.utc)
        end_dt = datetime.fromtimestamp(end_time_ms / 1000, tz=timezone.utc)

        month_tokens: list[str] = []
        year = start_dt.year
        month = start_dt.month

        while (year, month) <= (end_dt.year, end_dt.month):
            month_tokens.append(f"{year:04d}-{month:02d}")
            if month == 12:
                year += 1
                month = 1
            else:
                month += 1

        return month_tokens

    def _iter_day_tokens(self, start_time_ms: int, end_time_ms: int) -> list[str]:
        start_dt = datetime.fromtimestamp(start_time_ms / 1000, tz=timezone.utc)
        end_dt = datetime.fromtimestamp(end_time_ms / 1000, tz=timezone.utc)

        start_day = datetime(start_dt.year, start_dt.month, start_dt.day, tzinfo=timezone.utc)
        end_day = datetime(end_dt.year, end_dt.month, end_dt.day, tzinfo=timezone.utc)

        day_tokens: list[str] = []
        current_day = start_day
        while current_day <= end_day:
            day_tokens.append(current_day.strftime("%Y-%m-%d"))
            current_day = current_day + timedelta(days=1)

        return day_tokens

    def _day_token_to_ms(self, day_token: str) -> tuple[int, int]:
        dt = datetime.strptime(day_token, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        start_ms = int(dt.timestamp() * 1000)
        end_ms = int((dt + timedelta(days=1)).timestamp() * 1000) - 1
        return start_ms, end_ms

    def _merge_ranges(self, ranges: list[tuple[int, int]]) -> list[tuple[int, int]]:
        sanitized = [(start, end) for start, end in ranges if end >= start]
        if not sanitized:
            return []

        merged: list[tuple[int, int]] = []
        for start, end in sorted(sanitized):
            if not merged:
                merged.append((start, end))
                continue

            last_start, last_end = merged[-1]
            if start <= last_end + 1:
                merged[-1] = (last_start, max(last_end, end))
                continue

            merged.append((start, end))
        return merged
