from __future__ import annotations

import argparse
import csv
import json
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import msgpack
import zmq


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Fetch Binance BTC 1s prices by day via Market Aggregator query service",
        formatter_class=argparse.RawTextHelpFormatter,
        epilog=(
            "Examples:\n"
            "  # 拉取 2026-02-01 (UTC) BTCUSDT 秒级数据并保存到 CSV\n"
            "  python examples/fetch_binance_btc_1s_daily.py --date 2026-02-01 \\\n"
            "    --symbol BTCUSDT --output examples/btcusdt_2026-02-01_1s.csv\n"
            "\n"
            "  # 查询 U 本位合约归档（自动归档优先 + API 兜底）\n"
            "  python examples/fetch_binance_btc_1s_daily.py --date 2026-02-01 \\\n"
            "    --market um --source auto --price-mode vwap\n"
        ),
    )
    parser.add_argument("--address", default="tcp://localhost:5556", help="ZMQ query server")
    parser.add_argument("--exchange", default="binance")
    parser.add_argument("--symbol", default="BTCUSDT")
    parser.add_argument("--date", required=True, help="UTC date, format: YYYY-MM-DD")
    parser.add_argument("--market", default="spot", help="spot | um")
    parser.add_argument("--source", default="auto", help="auto | archive | api")
    parser.add_argument("--price-mode", default="last", help="last | vwap")
    parser.add_argument("--chunk-hours", type=int, default=1, help="Query chunk size in hours")
    parser.add_argument(
        "--output",
        default=None,
        help="Output CSV path, default: examples/{symbol}_{date}_1s.csv",
    )
    return parser.parse_args()


def parse_utc_day(day_text: str) -> tuple[int, int]:
    day = datetime.strptime(day_text, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    start_ms = int(day.timestamp() * 1000)
    end_ms = int((day + timedelta(days=1)).timestamp() * 1000) - 1
    return start_ms, end_ms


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


def fetch_day(args: argparse.Namespace) -> list[dict[str, Any]]:
    day_start_ms, day_end_ms = parse_utc_day(args.date)
    chunk_hours = max(int(args.chunk_hours), 1)
    chunk_ms = chunk_hours * 3600 * 1000

    ctx = zmq.Context()
    dealer = ctx.socket(zmq.DEALER)
    dealer.connect(args.address)

    rows_by_ts: dict[int, dict[str, Any]] = {}
    try:
        cursor = day_start_ms
        while cursor <= day_end_ms:
            chunk_end = min(cursor + chunk_ms - 1, day_end_ms)

            response = query_once(
                dealer,
                exchange=args.exchange,
                symbol=args.symbol,
                market=args.market,
                source=args.source,
                price_mode=args.price_mode,
                start_time_ms=cursor,
                end_time_ms=chunk_end,
            )

            if response.get("status") != "ok":
                raise RuntimeError(
                    f"query failed at chunk [{cursor}, {chunk_end}]: {response.get('error')}"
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
                    second_ts = int(float(timestamp))
                except (TypeError, ValueError):
                    continue
                if second_ts < day_start_ms or second_ts > day_end_ms:
                    continue
                rows_by_ts[second_ts] = trade

            cursor = chunk_end + 1
    finally:
        dealer.close(linger=0)
        ctx.term()

    return [rows_by_ts[k] for k in sorted(rows_by_ts.keys())]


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


def main() -> None:
    args = parse_args()
    rows = fetch_day(args)

    output = args.output
    if output is None:
        output = f"examples/{args.symbol.lower()}_{args.date}_1s.csv"
    output_path = Path(output)

    write_csv(rows, output_path)

    summary = {
        "date": args.date,
        "symbol": args.symbol,
        "rows": len(rows),
        "output": str(output_path),
        "first_ts": rows[0]["timestamp"] if rows else None,
        "last_ts": rows[-1]["timestamp"] if rows else None,
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()

