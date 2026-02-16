from __future__ import annotations

import argparse
import json
import uuid
from typing import Any

import msgpack
import zmq


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="ZMQ DEALER query client example",
        formatter_class=argparse.RawTextHelpFormatter,
        epilog=(
            "Examples:\n"
            "  # Binance 最近 5 根 1h K 线\n"
            "  python examples/query_client.py --exchange binance --symbol BTC-USDT \\\n"
            "    --data-type ohlcv --interval 1h --limit 5\n"
            "\n"
            "  # Binance 指定时间区间 K 线 (Unix ms)\n"
            "  python examples/query_client.py --exchange binance --symbol BTC-USDT \\\n"
            "    --data-type ohlcv --interval 1m --start-time 1715300000000 --end-time 1715303600000\n"
            "\n"
            "  # Binance 秒级价格序列（按秒聚合 trades）\n"
            "  python examples/query_client.py --exchange binance --symbol BTCUSDT \\\n"
            "    --data-type trades --granularity 1s --price-mode last --limit 1000\n"
            "\n"
            "  # Binance 秒级历史优先归档（需 start/end）\n"
            "  python examples/query_client.py --exchange binance --symbol BTCUSDT \\\n"
            "    --data-type trades --granularity 1s --source auto --market spot \\\n"
            "    --start-time 1715300000000 --end-time 1715303600000\n"
            "\n"
            "  # 通过 --params 传 JSON (会与便捷参数合并，便捷参数优先)\n"
            "  python examples/query_client.py --exchange binance --symbol BTCUSDT \\\n"
            "    --data-type ohlcv --params '{\"interval\":\"4h\",\"limit\":10}'\n"
            "\n"
            "  # Polymarket 指定话题某日秒级成交（自动源选择）\n"
            "  python examples/query_client.py --exchange polymarket \\\n"
            "    --symbol eth-updown-15m-1770626700 --data-type trades \\\n"
            "    --date 2026-02-09 --outcome Yes --price-mode last\n"
        ),
    )
    parser.add_argument("--address", default="tcp://localhost:5556")
    parser.add_argument("--exchange", default="bitget")
    parser.add_argument("--symbol", default="BTC-USDT")
    parser.add_argument("--data-type", default="ticker")
    parser.add_argument("--params", default=None, help="JSON string for query params")
    parser.add_argument("--interval", default=None)
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--start-time", type=int, default=None)
    parser.add_argument("--end-time", type=int, default=None)
    parser.add_argument("--from-id", type=int, default=None)
    parser.add_argument("--granularity", default=None, help="e.g. 1s for trades")
    parser.add_argument("--price-mode", default=None, help="trades 1s mode: last or vwap")
    parser.add_argument("--source", default=None, help="trades source: auto | archive | api")
    parser.add_argument("--market", default=None, help="archive market: spot | um")
    parser.add_argument("--date", default=None, help="UTC date (YYYY-MM-DD)")
    parser.add_argument("--token-id", default=None, help="Polymarket token/asset id")
    parser.add_argument("--topic", default=None, help="Polymarket topic/slug")
    parser.add_argument("--outcome", default=None, help="Polymarket outcome name or index")
    parser.add_argument("--outcome-index", type=int, default=None, help="Polymarket outcome index")
    parser.add_argument("--condition-id", default=None, help="Polymarket condition id (0x...) ")
    parser.add_argument(
        "--require-complete",
        action="store_true",
        help="Require complete range retrieval when supported",
    )
    return parser.parse_args()


def build_params(args: argparse.Namespace) -> dict[str, Any] | None:
    params: dict[str, Any] = {}
    if args.params is not None:
        try:
            parsed = json.loads(args.params)
        except json.JSONDecodeError as exc:
            raise ValueError(f"--params is not valid JSON: {exc}") from exc

        if not isinstance(parsed, dict):
            raise ValueError("--params must be a JSON object")
        params.update(parsed)

    if args.interval is not None:
        params["interval"] = args.interval
    if args.limit is not None:
        params["limit"] = args.limit
    if args.start_time is not None:
        params["start_time"] = args.start_time
    if args.end_time is not None:
        params["end_time"] = args.end_time
    if args.from_id is not None:
        params["from_id"] = args.from_id
    if args.granularity is not None:
        params["granularity"] = args.granularity
    if args.price_mode is not None:
        params["price_mode"] = args.price_mode
    if args.source is not None:
        params["source"] = args.source
    if args.market is not None:
        params["market"] = args.market
    if args.date is not None:
        params["date"] = args.date
    if args.token_id is not None:
        params["token_id"] = args.token_id
    if args.topic is not None:
        params["topic"] = args.topic
    if args.outcome is not None:
        params["outcome"] = args.outcome
    if args.outcome_index is not None:
        params["outcome_index"] = args.outcome_index
    if args.condition_id is not None:
        params["condition_id"] = args.condition_id
    if args.require_complete:
        params["require_complete"] = True

    return params or None


def main() -> None:
    args = parse_args()
    params = build_params(args)

    ctx = zmq.Context()
    dealer = ctx.socket(zmq.DEALER)
    dealer.connect(args.address)

    request_id = str(uuid.uuid4())
    payload = {
        "action": "query",
        "exchange": args.exchange,
        "symbol": args.symbol,
        "data_type": args.data_type,
    }
    if params is not None:
        payload["params"] = params

    dealer.send_multipart(
        [
            b"",
            request_id.encode("utf-8"),
            msgpack.packb(payload, use_bin_type=True),
        ]
    )

    try:
        _, response_id, response_payload = dealer.recv_multipart()
        response = msgpack.unpackb(response_payload, raw=False)
        print(f"request_id={request_id} response_id={response_id.decode('utf-8')}")
        print(response)
    finally:
        dealer.close(linger=0)
        ctx.term()


if __name__ == "__main__":
    main()
