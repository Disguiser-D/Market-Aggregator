from __future__ import annotations

import argparse
import csv
import json
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import msgpack
import zmq


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Fetch Binance symbol 1s trades for a custom UTC time range",
        formatter_class=argparse.RawTextHelpFormatter,
        epilog=(
            "Examples:\n"
            "  # 拉取 BTCUSDT 在指定 UTC 时间段内的秒级成交聚合\n"
            "  python examples/fetch_binance_symbol_1s_range.py \\\n"
            "    --symbol BTCUSDT --start-time 2026-02-12T00:00:00Z --end-time 2026-02-12T00:10:00Z \\\n"
            "    --source auto --market spot --output examples/btcusdt_10m_1s.csv\n"
            "\n"
            "  # 使用 Unix 毫秒时间戳\n"
            "  python examples/fetch_binance_symbol_1s_range.py \\\n"
            "    --symbol ETHUSDT --start-time 1770854400000 --end-time 1770855000000 --price-mode vwap\n"
        ),
    )
    parser.add_argument("--address", default="tcp://localhost:5556", help="ZMQ query server")
    parser.add_argument("--exchange", default="binance")
    parser.add_argument("--symbol", required=True)
    parser.add_argument("--start-time", required=True, help="UTC ISO8601 or Unix seconds/ms")
    parser.add_argument(
        "--end-time",
        required=True,
        help="UTC ISO8601 or Unix seconds/ms (exclusive)",
    )
    parser.add_argument("--market", default="spot", help="spot | um")
    parser.add_argument("--source", default="auto", help="auto | archive | api")
    parser.add_argument("--price-mode", default="last", help="last | vwap")
    parser.add_argument("--chunk-minutes", type=int, default=60, help="Query chunk size in minutes")
    parser.add_argument(
        "--output",
        default=None,
        help="Output CSV path, default: examples/{symbol}_{start}_{end}_1s.csv",
    )
    return parser.parse_args()


def parse_utc_timestamp_ms(text: str) -> int:
    candidate = text.strip()
    if not candidate:
        raise ValueError("timestamp text must not be empty")

    try:
        numeric = float(candidate)
    except ValueError:
        normalized = candidate.replace("Z", "+00:00")
        dt = datetime.fromisoformat(normalized)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp() * 1000)

    if abs(numeric) >= 1_000_000_000_000:
        return int(numeric)
    return int(numeric * 1000)


def query_once(
    dealer: zmq.Socket,
    *,
    exchange: str,
    symbol: str,
    market: str,
    source: str,
    price_mode: str,
    start_time_ms: int,
    end_time_ms: int,
) -> dict[str, Any]:
    request_id = str(uuid.uuid4())
    payload = {
        "action": "query",
        "exchange": exchange,
        "symbol": symbol,
        "data_type": "trades",
        "params": {
            "granularity": "1s",
            "market": market,
            "source": source,
            "price_mode": price_mode,
            "start_time": start_time_ms,
            "end_time": end_time_ms,
        },
    }

    dealer.send_multipart(
        [
            b"",
            request_id.encode("utf-8"),
            msgpack.packb(payload, use_bin_type=True),
        ]
    )

    frames = dealer.recv_multipart()
    if len(frames) != 3:
        raise RuntimeError(f"unexpected response frames: {len(frames)}")

    _, response_id, response_payload = frames
    if response_id.decode("utf-8", errors="replace") != request_id:
        raise RuntimeError("response_id mismatch")

    response = msgpack.unpackb(response_payload, raw=False)
    if not isinstance(response, dict):
        raise RuntimeError("invalid response payload")
    return response


def fetch_range(args: argparse.Namespace) -> list[dict[str, Any]]:
    start_ms = parse_utc_timestamp_ms(args.start_time)
    end_ms = parse_utc_timestamp_ms(args.end_time)
    if end_ms <= start_ms:
        raise ValueError("end_time must be greater than start_time")

    chunk_minutes = max(int(args.chunk_minutes), 1)
    chunk_ms = chunk_minutes * 60 * 1000

    ctx = zmq.Context()
    dealer = ctx.socket(zmq.DEALER)
    dealer.connect(args.address)

    rows_by_ts: dict[int, dict[str, Any]] = {}
    try:
        cursor = start_ms
        while cursor < end_ms:
            chunk_end_exclusive = min(cursor + chunk_ms, end_ms)
            request_end = chunk_end_exclusive - 1
            response = query_once(
                dealer,
                exchange=args.exchange,
                symbol=args.symbol,
                market=args.market,
                source=args.source,
                price_mode=args.price_mode,
                start_time_ms=cursor,
                end_time_ms=request_end,
            )

            if response.get("status") != "ok":
                raise RuntimeError(
                    f"query failed at chunk [{cursor}, {chunk_end_exclusive}): {response.get('error')}"
                )

            data = response.get("data")
            if not isinstance(data, dict):
                raise RuntimeError("response.data is invalid")

            trades = data.get("trades", [])
            if not isinstance(trades, list):
                raise RuntimeError("response.data.trades is invalid")

            for trade in trades:
                if not isinstance(trade, dict):
                    continue
                timestamp = trade.get("timestamp")
                try:
                    ts = int(float(timestamp))
                except (TypeError, ValueError):
                    continue
                if ts < start_ms or ts >= end_ms:
                    continue
                rows_by_ts[ts] = trade

            cursor = chunk_end_exclusive
    finally:
        dealer.close(linger=0)
        ctx.term()

    return [rows_by_ts[key] for key in sorted(rows_by_ts.keys())]


def write_csv(rows: list[dict[str, Any]], output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", newline="", encoding="utf-8") as fp:
        writer = csv.writer(fp)
        writer.writerow(["timestamp", "timestamp_iso_utc", "price", "size", "side"])
        for row in rows:
            timestamp = int(float(row.get("timestamp", 0)))
            iso_ts = datetime.fromtimestamp(timestamp / 1000, tz=timezone.utc).isoformat()
            writer.writerow(
                [
                    timestamp,
                    iso_ts,
                    row.get("price", 0.0),
                    row.get("size", 0.0),
                    row.get("side", ""),
                ]
            )


def default_output(symbol: str, start_ms: int, end_ms: int) -> str:
    return f"examples/{symbol.lower()}_{start_ms}_{end_ms}_1s.csv"


def main() -> None:
    args = parse_args()
    start_ms = parse_utc_timestamp_ms(args.start_time)
    end_ms = parse_utc_timestamp_ms(args.end_time)
    rows = fetch_range(args)

    output = args.output or default_output(args.symbol, start_ms, end_ms)
    output_path = Path(output)
    write_csv(rows, output_path)

    summary = {
        "symbol": args.symbol,
        "start_time_ms": start_ms,
        "end_time_ms": end_ms,
        "rows": len(rows),
        "output": str(output_path),
        "first_ts": rows[0]["timestamp"] if rows else None,
        "last_ts": rows[-1]["timestamp"] if rows else None,
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
