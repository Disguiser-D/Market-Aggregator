from __future__ import annotations

import argparse
import asyncio
import os
import signal
from typing import Any

from core.channel_factory import build_registry
from core.engine import Engine


def _optional_env_int(*names: str, default: int | None = None) -> int | None:
    for name in names:
        raw = os.environ.get(name)
        if raw is None:
            continue
        text = raw.strip()
        if not text:
            continue
        try:
            return int(text)
        except ValueError:
            continue
    return default


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run a minimal query server for examples")
    parser.add_argument("--query-bind", default="tcp://*:5556", help="Query server bind address")
    parser.add_argument("--pub-bind", default="tcp://*:5555", help="Publisher bind address")
    parser.add_argument(
        "--query-timeout",
        type=float,
        default=300,
        help="Per-request timeout seconds for query server",
    )
    parser.add_argument(
        "--clob-api-key",
        default=os.environ.get("POLYMARKET_CLOB_API_KEY", ""),
        help="Optional Polymarket CLOB API key override",
    )
    parser.add_argument(
        "--clob-private-key",
        default=os.environ.get("POLYMARKET_PRIVATE_KEY", os.environ.get("PRIVATE_KEY", "")),
        help="Polymarket private key for auto-deriving CLOB credentials",
    )
    parser.add_argument(
        "--clob-chain-id",
        type=int,
        default=_optional_env_int("POLYMARKET_CLOB_CHAIN_ID", "POLYMARKET_CHAIN_ID", default=137),
        help="CLOB chain id for credential derivation (default: 137)",
    )
    parser.add_argument(
        "--clob-nonce",
        type=int,
        default=_optional_env_int("POLYMARKET_CLOB_NONCE", default=None),
        help="Optional nonce for create_or_derive_api_creds",
    )
    parser.add_argument(
        "--subgraph-url",
        default=os.environ.get(
            "POLYMARKET_SUBGRAPH_URL",
            "https://api.goldsky.com/api/public/project_cl6mb8i9h0003e201j6li0diw/subgraphs/orderbook-subgraph/0.0.1/gn",
        ),
        help="Subgraph endpoint for market-level historical trades",
    )
    return parser.parse_args()


def build_settings(args: argparse.Namespace) -> dict[str, Any]:
    return {
        "channels": {
            "binance_query": {
                "class": "channels.binance_query.BinanceQueryChannel",
                "type": "query",
                "exchanges": ["binance"],
                "config": {
                    "base_url": "https://api.binance.com",
                    "timeout": 10,
                    "max_retries": 3,
                    "retry_interval": 1,
                    "archive_enabled": True,
                    "archive_base_url": "https://data.binance.vision",
                    "archive_cache_dir": ".cache/binance-archive",
                    "archive_market": "spot",
                    "archive_timeout": 20,
                    "archive_max_retries": 3,
                    "archive_retry_interval": 1,
                    "archive_lag_hours": 12,
                    "trade_source": "auto",
                },
            },
            "polymarket_query": {
                "class": "channels.polymarket_query.PolymarketQueryChannel",
                "type": "query",
                "exchanges": ["polymarket"],
                "config": {
                    "timeout": 15,
                    "max_retries": 3,
                    "retry_interval": 1,
                    "trade_source": "auto",
                    "auto_graph_lookback_days": 14,
                    "clob_base_url": "https://clob.polymarket.com",
                    "clob_api_key": args.clob_api_key,
                    "clob_private_key": args.clob_private_key,
                    "clob_chain_id": args.clob_chain_id,
                    "clob_nonce": args.clob_nonce,
                    "clob_page_limit": 100,
                    "clob_max_pages": 5000,
                    "clob_sleep_seconds": 0.2,
                    "data_api_base_url": "https://data-api.polymarket.com",
                    "data_api_page_limit": 500,
                    "data_api_max_pages": 1000,
                    "gamma_base_url": "https://gamma-api.polymarket.com",
                    "subgraph_url": args.subgraph_url,
                    "subgraph_page_size": 1000,
                    "subgraph_max_pages": 5000,
                    "subgraph_sleep_seconds": 0.1,
                    "subgraph_usdc_decimals": 1000000,
                    "graph_url": "",
                    "graph_api_key": "",
                    "graph_request_method": "post",
                    "graph_entity": "transactions",
                    "graph_market_field": "market",
                    "graph_timestamp_field": "timestamp",
                    "graph_size_field": "tradeAmount",
                    "graph_price_field": "pricePerShare",
                    "graph_outcome_field": "outcomeIndex",
                    "graph_side_field": "side",
                    "graph_page_size": 1000,
                    "graph_max_pages": 500,
                },
            },
        },
        "zmq": {
            "publisher": {"bind_address": args.pub_bind, "hwm": 1000},
            "query_server": {
                "bind_address": args.query_bind,
                "hwm": 100,
                "timeout": max(float(args.query_timeout), 1.0),
            },
        },
        "engine": {"cache": {"enabled": True, "max_items_per_symbol": 100, "ttl": 300}},
        "logging": {
            "level": "INFO",
            "format": "%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        },
    }


async def run_server(args: argparse.Namespace) -> None:
    settings = build_settings(args)
    registry = build_registry(settings)
    engine = Engine(registry, settings)

    await engine.start()
    print(f"query server started at {args.query_bind}", flush=True)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            continue

    try:
        await stop_event.wait()
    finally:
        await engine.stop()


def main() -> None:
    args = parse_args()
    asyncio.run(run_server(args))


if __name__ == "__main__":
    main()
