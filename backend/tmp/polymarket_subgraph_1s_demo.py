from __future__ import annotations

import argparse
import csv
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

DEFAULT_SUBGRAPH_URL = "https://api.goldsky.com/api/public/project_cl6mb8i9h0003e201j6li0diw/subgraphs/orderbook-subgraph/0.0.1/gn"
DEFAULT_GAMMA_BASE_URL = "https://gamma-api.polymarket.com"
DECIMALS = 1_000_000


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Demo: fetch Polymarket topic all outcomes 1s data via subgraph orderFilledEvents",
    )
    parser.add_argument("--topic", required=True, help="Polymarket topic slug")
    parser.add_argument("--start-time", required=True, help="UTC ISO8601 or unix seconds/ms")
    parser.add_argument("--end-time", required=True, help="UTC ISO8601 or unix seconds/ms (exclusive)")
    parser.add_argument("--subgraph-url", default=DEFAULT_SUBGRAPH_URL)
    parser.add_argument("--gamma-base-url", default=DEFAULT_GAMMA_BASE_URL)
    parser.add_argument("--page-size", type=int, default=1000)
    parser.add_argument("--max-pages", type=int, default=200)
    parser.add_argument("--sleep-ms", type=int, default=100)
    parser.add_argument("--price-mode", default="last", choices=["last", "vwap"])
    parser.add_argument("--output-dir", default="tmp/polymarket_subgraph_demo")
    return parser.parse_args()


def parse_utc_timestamp_sec(text: str) -> int:
    value = text.strip()
    if not value:
        raise ValueError("timestamp text must not be empty")
    try:
        numeric = float(value)
        if abs(numeric) >= 1_000_000_000_000:
            numeric = numeric / 1000
        return int(numeric)
    except ValueError:
        normalized = value.replace("Z", "+00:00")
        dt = datetime.fromisoformat(normalized)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp())


def http_get_json(url: str, params: dict[str, Any]) -> Any:
    full_url = f"{url}?{urlencode(params)}"
    request = Request(full_url, headers={"User-Agent": "Mozilla/5.0"}, method="GET")
    with urlopen(request, timeout=30) as response:
        return json.loads(response.read().decode("utf-8"))


def http_post_json(url: str, payload: dict[str, Any]) -> Any:
    body = json.dumps(payload).encode("utf-8")
    request = Request(
        url,
        data=body,
        headers={
            "Content-Type": "application/json",
            "User-Agent": "Mozilla/5.0",
        },
        method="POST",
    )
    with urlopen(request, timeout=30) as response:
        return json.loads(response.read().decode("utf-8"))


def fetch_gamma_market(topic: str, gamma_base_url: str) -> dict[str, Any]:
    payload = http_get_json(
        f"{gamma_base_url.rstrip('/')}/markets",
        {"slug": topic, "limit": 20},
    )
    if not isinstance(payload, list) or not payload:
        raise RuntimeError(f"topic not found in gamma: {topic}")

    first_item: dict[str, Any] | None = None
    for item in payload:
        if not isinstance(item, dict):
            continue
        if first_item is None:
            first_item = item
        if bool(item.get("active", False)):
            return item
    if first_item is None:
        raise RuntimeError(f"topic payload invalid in gamma: {topic}")
    return first_item


def parse_market_outcomes(market_item: dict[str, Any]) -> list[dict[str, Any]]:
    outcomes_raw = market_item.get("outcomes")
    token_ids_raw = market_item.get("clobTokenIds")

    if isinstance(outcomes_raw, str):
        outcomes = json.loads(outcomes_raw)
    elif isinstance(outcomes_raw, list):
        outcomes = outcomes_raw
    else:
        outcomes = []

    if isinstance(token_ids_raw, str):
        token_ids = json.loads(token_ids_raw)
    elif isinstance(token_ids_raw, list):
        token_ids = token_ids_raw
    else:
        token_ids = []

    if not isinstance(outcomes, list) or not isinstance(token_ids, list):
        raise RuntimeError("invalid gamma outcomes/token payload")
    if not token_ids:
        raise RuntimeError("topic has no clobTokenIds")

    pairs: list[dict[str, Any]] = []
    for index, token in enumerate(token_ids):
        token_id = str(token).strip()
        if not token_id:
            continue
        outcome_name = str(outcomes[index]) if index < len(outcomes) else f"outcome_{index}"
        pairs.append({"outcome_index": index, "outcome": outcome_name, "token_id": token_id})

    if not pairs:
        raise RuntimeError("no valid outcome/token pairs in topic")
    return pairs


def fetch_order_filled_events(
    subgraph_url: str,
    token_id: str,
    start_ts_sec: int,
    end_ts_sec: int,
    *,
    side_field: str,
    page_size: int,
    max_pages: int,
    sleep_ms: int,
) -> list[dict[str, Any]]:
    if side_field not in {"makerAssetId", "takerAssetId"}:
        raise ValueError(f"unsupported side field: {side_field}")

    query = f"""
query($first:Int!, $skip:Int!, $asset:String!, $start:BigInt!, $end:BigInt!) {{
  orderFilledEvents(
    first:$first,
    skip:$skip,
    orderBy:timestamp,
    orderDirection:asc,
    where:{{{side_field}:$asset, timestamp_gte:$start, timestamp_lt:$end}}
  ) {{
    id
    timestamp
    makerAssetId
    takerAssetId
    makerAmountFilled
    takerAmountFilled
    transactionHash
  }}
}}
""".strip()

    events: list[dict[str, Any]] = []
    for page in range(max_pages):
        payload = http_post_json(
            subgraph_url,
            {
                "query": query,
                "variables": {
                    "first": page_size,
                    "skip": page * page_size,
                    "asset": token_id,
                    "start": start_ts_sec,
                    "end": end_ts_sec,
                },
            },
        )
        if not isinstance(payload, dict):
            raise RuntimeError("subgraph response must be an object")
        if isinstance(payload.get("errors"), list) and payload["errors"]:
            raise RuntimeError(f"subgraph query error: {payload['errors'][0]}")

        data = payload.get("data")
        batch = data.get("orderFilledEvents") if isinstance(data, dict) else None
        if not isinstance(batch, list):
            raise RuntimeError("subgraph response missing data.orderFilledEvents")

        events.extend(item for item in batch if isinstance(item, dict))

        if len(batch) < page_size:
            break
        if sleep_ms > 0:
            time.sleep(sleep_ms / 1000)
    return events


def normalize_trade_event(raw: dict[str, Any], token_id: str) -> dict[str, Any] | None:
    maker_asset = str(raw.get("makerAssetId") or "")
    taker_asset = str(raw.get("takerAssetId") or "")

    maker_amount = int(raw.get("makerAmountFilled") or 0)
    taker_amount = int(raw.get("takerAmountFilled") or 0)
    ts_sec = int(raw.get("timestamp") or 0)
    if ts_sec <= 0:
        return None

    token_qty = 0.0
    usdc_qty = 0.0
    side = ""

    if maker_asset == token_id and taker_asset == "0":
        token_qty = maker_amount / DECIMALS
        usdc_qty = taker_amount / DECIMALS
        side = "sell"
    elif taker_asset == token_id and maker_asset == "0":
        token_qty = taker_amount / DECIMALS
        usdc_qty = maker_amount / DECIMALS
        side = "buy"
    else:
        return None

    if token_qty <= 0 or usdc_qty <= 0:
        return None

    return {
        "id": str(raw.get("id") or ""),
        "timestamp_sec": ts_sec,
        "price": usdc_qty / token_qty,
        "size": token_qty,
        "side": side,
    }


def aggregate_to_1s_rows(events: list[dict[str, Any]], start_ts_sec: int, end_ts_sec: int, price_mode: str) -> list[dict[str, Any]]:
    buckets: dict[int, dict[str, Any]] = {}
    for event in events:
        ts_sec = int(event["timestamp_sec"])
        if ts_sec < start_ts_sec or ts_sec >= end_ts_sec:
            continue
        price = float(event["price"])
        size = float(event["size"])
        side = str(event.get("side") or "buy")
        if size <= 0 or price <= 0:
            continue

        ts_ms = ts_sec * 1000
        bucket = buckets.get(ts_ms)
        if bucket is None:
            buckets[ts_ms] = {
                "timestamp": float(ts_ms),
                "sum_qty": size,
                "sum_notional": price * size,
                "last_price": price,
                "last_side": side,
            }
            continue

        bucket["sum_qty"] = float(bucket["sum_qty"]) + size
        bucket["sum_notional"] = float(bucket["sum_notional"]) + price * size
        bucket["last_price"] = price
        bucket["last_side"] = side

    rows: list[dict[str, Any]] = []
    for ts_ms in sorted(buckets.keys()):
        bucket = buckets[ts_ms]
        qty = float(bucket["sum_qty"])
        if qty <= 0:
            continue
        if price_mode == "vwap":
            price = float(bucket["sum_notional"]) / qty
        else:
            price = float(bucket["last_price"])
        rows.append(
            {
                "timestamp": float(ts_ms),
                "price": price,
                "size": qty,
                "side": str(bucket["last_side"]),
            }
        )
    return rows


def write_rows_csv(rows: list[dict[str, Any]], output_path: Path, outcome: str | None = None) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    include_outcome_col = outcome is not None or any("outcome" in row for row in rows)

    with output_path.open("w", newline="", encoding="utf-8") as fp:
        writer = csv.writer(fp)
        headers = ["timestamp", "timestamp_iso_utc", "price", "size", "side"]
        if include_outcome_col:
            headers = ["outcome"] + headers
        writer.writerow(headers)

        for row in rows:
            ts_ms = int(float(row.get("timestamp", 0)))
            iso_ts = datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc).isoformat()
            line = [ts_ms, iso_ts, row.get("price", 0.0), row.get("size", 0.0), row.get("side", "")]
            if include_outcome_col:
                line = [outcome if outcome is not None else str(row.get("outcome", ""))] + line
            writer.writerow(line)


def safe_name(text: str) -> str:
    return "".join(ch if ch.isalnum() or ch in {"-", "_", "."} else "_" for ch in text).strip("_") or "outcome"


def main() -> None:
    args = parse_args()
    start_ts_sec = parse_utc_timestamp_sec(args.start_time)
    end_ts_sec = parse_utc_timestamp_sec(args.end_time)
    if end_ts_sec <= start_ts_sec:
        raise ValueError("end_time must be greater than start_time")

    market = fetch_gamma_market(args.topic, args.gamma_base_url)
    outcomes = parse_market_outcomes(market)

    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    combined: list[dict[str, Any]] = []
    summary: list[dict[str, Any]] = []

    for item in outcomes:
        token_id = str(item["token_id"])
        outcome = str(item["outcome"])
        outcome_index = int(item["outcome_index"])

        maker_events = fetch_order_filled_events(
            args.subgraph_url,
            token_id,
            start_ts_sec,
            end_ts_sec,
            side_field="makerAssetId",
            page_size=max(1, int(args.page_size)),
            max_pages=max(1, int(args.max_pages)),
            sleep_ms=max(0, int(args.sleep_ms)),
        )
        taker_events = fetch_order_filled_events(
            args.subgraph_url,
            token_id,
            start_ts_sec,
            end_ts_sec,
            side_field="takerAssetId",
            page_size=max(1, int(args.page_size)),
            max_pages=max(1, int(args.max_pages)),
            sleep_ms=max(0, int(args.sleep_ms)),
        )

        dedup: dict[str, dict[str, Any]] = {}
        for raw in maker_events + taker_events:
            event_id = str(raw.get("id") or "")
            if not event_id:
                continue
            dedup[event_id] = raw

        normalized: list[dict[str, Any]] = []
        skipped = 0
        for raw in dedup.values():
            event = normalize_trade_event(raw, token_id)
            if event is None:
                skipped += 1
                continue
            normalized.append(event)

        normalized.sort(key=lambda x: (int(x["timestamp_sec"]), str(x.get("id") or "")))
        rows = aggregate_to_1s_rows(normalized, start_ts_sec, end_ts_sec, args.price_mode)

        outcome_file = output_dir / f"{safe_name(args.topic)}__{outcome_index}_{safe_name(outcome)}_1s.csv"
        write_rows_csv(rows, outcome_file)

        for row in rows:
            combined.append({"outcome": outcome, **row})

        summary.append(
            {
                "outcome": outcome,
                "outcome_index": outcome_index,
                "token_id": token_id,
                "maker_raw_events": len(maker_events),
                "taker_raw_events": len(taker_events),
                "dedup_raw_events": len(dedup),
                "normalized_events": len(normalized),
                "skipped_events": skipped,
                "rows_1s": len(rows),
                "output": str(outcome_file),
            }
        )

    combined.sort(key=lambda x: (str(x.get("outcome", "")), int(float(x.get("timestamp", 0)))))
    combined_file = output_dir / f"{safe_name(args.topic)}__all_outcomes_1s.csv"
    write_rows_csv(combined, combined_file, outcome=None)

    result = {
        "topic": args.topic,
        "start_ts_sec": start_ts_sec,
        "end_ts_sec": end_ts_sec,
        "subgraph_url": args.subgraph_url,
        "price_mode": args.price_mode,
        "combined_output": str(combined_file),
        "outcomes": summary,
    }
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    try:
        main()
    except (HTTPError, URLError) as exc:
        print(json.dumps({"error": f"network error: {exc}"}, ensure_ascii=False, indent=2))
        raise
