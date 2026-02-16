from __future__ import annotations

import argparse
import csv
import json
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import msgpack
import zmq


DEFAULT_GAMMA_BASE_URL = "https://gamma-api.polymarket.com"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Fetch per-second Polymarket data for all outcomes across all markets in one event "
            "within a UTC range"
        ),
        formatter_class=argparse.RawTextHelpFormatter,
        epilog=(
            "Examples:\n"
            "  # 按事件 slug 抓取事件内全部 market/outcome 的秒级数据（默认完整模式）\n"
            "  python examples/fetch_polymarket_event_all_markets_1s_range.py \\\n"
            "    --event-slug microstrategy-sell-any-bitcoin-in-2025 \\\n"
            "    --start-time 2026-02-10T00:00:00Z --end-time 2026-02-10T00:30:00Z \\\n"
            "    --source subgraph --output examples/pm_event_1s.csv\n"
            "\n"
            "  # 按事件 id 抓取，允许非完整模式（不强制 require_complete）\n"
            "  python examples/fetch_polymarket_event_all_markets_1s_range.py \\\n"
            "    --event-id 16167 \\\n"
            "    --start-time 1767139200000 --end-time 1767141000000 \\\n"
            "    --source data_api --allow-incomplete\n"
        ),
    )
    parser.add_argument("--address", default="tcp://localhost:5556", help="ZMQ query server")
    parser.add_argument("--exchange", default="polymarket")
    parser.add_argument("--event-id", default=None, help="Polymarket event id")
    parser.add_argument("--event-slug", default=None, help="Polymarket event slug")
    parser.add_argument(
        "--gamma-base-url",
        default=DEFAULT_GAMMA_BASE_URL,
        help="Gamma API base URL for resolving event markets/outcomes",
    )
    parser.add_argument("--start-time", required=True, help="UTC ISO8601 or Unix seconds/ms")
    parser.add_argument("--end-time", required=True, help="UTC ISO8601 or Unix seconds/ms (exclusive)")
    parser.add_argument("--source", default="subgraph", help="auto | data_api | subgraph | clob | graph")
    parser.add_argument("--price-mode", default="last", help="last | vwap")
    parser.add_argument("--chunk-minutes", type=int, default=60, help="Query chunk size in minutes")
    parser.add_argument(
        "--allow-incomplete",
        action="store_true",
        help="Disable require_complete, keep source behavior as configured",
    )
    parser.add_argument(
        "--output",
        default=None,
        help="Output CSV path, default: examples/polymarket_event_{event}_{start}_{end}_1s.csv",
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


def parse_json_list(value: Any) -> list[Any]:
    if isinstance(value, list):
        return value
    if not isinstance(value, str):
        return []
    text = value.strip()
    if not text:
        return []
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        return []
    return parsed if isinstance(parsed, list) else []


def fetch_gamma_event(
    *,
    gamma_base_url: str,
    event_id: str | None,
    event_slug: str | None,
) -> dict[str, Any]:
    if not event_id and not event_slug:
        raise ValueError("one of --event-id/--event-slug is required")

    params: dict[str, Any] = {"limit": 20}
    if event_id:
        params["id"] = event_id
    if event_slug:
        params["slug"] = event_slug

    url = f"{gamma_base_url.rstrip('/')}/events?{urlencode(params)}"
    request = Request(
        url,
        headers={
            "User-Agent": "Mozilla/5.0",
            "Accept": "application/json",
        },
        method="GET",
    )
    try:
        with urlopen(request, timeout=20) as response:
            payload = json.loads(response.read().decode("utf-8"))
    except HTTPError as exc:
        body = ""
        try:
            body = exc.read().decode("utf-8", errors="replace")
        except Exception:
            body = str(exc)
        raise RuntimeError(f"gamma request failed: HTTP {exc.code} {body}".strip()) from exc
    except URLError as exc:
        raise RuntimeError(f"gamma request failed: {exc}") from exc

    if not isinstance(payload, list) or not payload:
        identity = event_id or event_slug or "unknown"
        raise RuntimeError(f"event not found in gamma: {identity}")

    exact: dict[str, Any] | None = None
    first_item: dict[str, Any] | None = None
    for item in payload:
        if not isinstance(item, dict):
            continue
        if first_item is None:
            first_item = item

        item_id = str(item.get("id") or "").strip()
        item_slug = str(item.get("slug") or "").strip()
        id_match = bool(event_id and item_id == str(event_id).strip())
        slug_match = bool(event_slug and item_slug == str(event_slug).strip())

        if event_id and event_slug:
            if id_match and slug_match:
                exact = item
                break
        elif id_match or slug_match:
            exact = item
            break

    if exact is not None:
        return exact

    for item in payload:
        if isinstance(item, dict) and bool(item.get("active", False)):
            return item

    if first_item is None:
        identity = event_id or event_slug or "unknown"
        raise RuntimeError(f"event payload invalid in gamma: {identity}")
    return first_item


def parse_event_market_outcomes(event_item: dict[str, Any]) -> list[dict[str, Any]]:
    event_id = str(event_item.get("id") or "").strip()
    event_slug = str(event_item.get("slug") or "").strip()
    event_title = str(event_item.get("title") or event_slug or event_id)

    markets = parse_json_list(event_item.get("markets"))
    if not markets:
        raise RuntimeError("event has no markets in gamma payload")

    rows: list[dict[str, Any]] = []
    seen: set[tuple[str, int, str]] = set()

    for market_index, market in enumerate(markets):
        if not isinstance(market, dict):
            continue

        market_id = str(market.get("id") or "").strip() or f"market_{market_index}"
        market_slug = str(market.get("slug") or "").strip()
        market_question = str(market.get("question") or "").strip()
        condition_id = str(market.get("conditionId") or "").strip()
        market_active = bool(market.get("active", False))
        market_closed = bool(market.get("closed", False))

        outcomes = parse_json_list(market.get("outcomes"))
        token_ids = parse_json_list(market.get("clobTokenIds"))
        if not token_ids:
            continue

        for outcome_index, raw_token_id in enumerate(token_ids):
            token_id = str(raw_token_id).strip()
            if not token_id:
                continue

            outcome_name = (
                str(outcomes[outcome_index]) if outcome_index < len(outcomes) else f"outcome_{outcome_index}"
            )
            dedup_key = (market_id, outcome_index, token_id)
            if dedup_key in seen:
                continue
            seen.add(dedup_key)

            rows.append(
                {
                    "event_id": event_id,
                    "event_slug": event_slug,
                    "event_title": event_title,
                    "market_id": market_id,
                    "market_slug": market_slug,
                    "market_question": market_question,
                    "condition_id": condition_id,
                    "market_active": market_active,
                    "market_closed": market_closed,
                    "outcome_index": outcome_index,
                    "outcome": outcome_name,
                    "token_id": token_id,
                }
            )

    if not rows:
        raise RuntimeError("event has no valid outcome/token pairs")
    rows.sort(key=lambda item: (item["market_id"], int(item["outcome_index"])))
    return rows


def query_once(
    dealer: zmq.Socket,
    *,
    exchange: str,
    symbol: str,
    source: str,
    require_complete: bool,
    price_mode: str,
    token_id: str,
    condition_id: str | None,
    outcome: str,
    outcome_index: int,
    start_time_ms: int,
    end_time_ms: int,
) -> dict[str, Any]:
    request_id = str(uuid.uuid4())
    params: dict[str, Any] = {
        "granularity": "1s",
        "source": source,
        "price_mode": price_mode,
        "token_id": token_id,
        "outcome": outcome,
        "outcome_index": outcome_index,
        "start_time": start_time_ms,
        "end_time": end_time_ms,
    }
    if require_complete:
        params["require_complete"] = True
    if condition_id:
        params["condition_id"] = condition_id

    payload = {
        "action": "query",
        "exchange": exchange,
        "symbol": symbol,
        "data_type": "trades",
        "params": params,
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


def fetch_outcome_trade_seconds(
    dealer: zmq.Socket,
    args: argparse.Namespace,
    spec: dict[str, Any],
    *,
    start_ms: int,
    end_ms: int,
) -> dict[int, dict[str, Any]]:
    chunk_minutes = max(int(args.chunk_minutes), 1)
    chunk_ms = chunk_minutes * 60 * 1000

    rows_by_ts: dict[int, dict[str, Any]] = {}
    cursor = start_ms
    while cursor < end_ms:
        chunk_end_exclusive = min(cursor + chunk_ms, end_ms)
        response = query_once(
            dealer,
            exchange=args.exchange,
            symbol=str(spec.get("market_slug") or spec["token_id"]),
            source=args.source,
            require_complete=not bool(args.allow_incomplete),
            price_mode=args.price_mode,
            token_id=str(spec["token_id"]),
            condition_id=str(spec.get("condition_id") or "").strip() or None,
            outcome=str(spec["outcome"]),
            outcome_index=int(spec["outcome_index"]),
            start_time_ms=cursor,
            end_time_ms=chunk_end_exclusive,
        )

        if response.get("status") != "ok":
            raise RuntimeError(
                "query failed for "
                f"market={spec.get('market_slug') or spec.get('market_id')} "
                f"outcome={spec.get('outcome')} "
                f"chunk=[{cursor},{chunk_end_exclusive}): {response.get('error')}"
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

    return rows_by_ts


def build_dense_rows(
    spec: dict[str, Any],
    trade_rows_by_ts: dict[int, dict[str, Any]],
    *,
    start_ms: int,
    end_ms: int,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for ts in range(start_ms, end_ms, 1000):
        trade = trade_rows_by_ts.get(ts)
        if trade is None:
            price: float | None = None
            size: float = 0.0
            side = ""
        else:
            raw_price = trade.get("price")
            try:
                price = float(raw_price) if raw_price is not None else None
            except (TypeError, ValueError):
                price = None
            raw_size = trade.get("size", 0.0)
            try:
                size = float(raw_size)
            except (TypeError, ValueError):
                size = 0.0
            side = str(trade.get("side") or "")

        rows.append(
            {
                "event_id": spec["event_id"],
                "event_slug": spec["event_slug"],
                "event_title": spec["event_title"],
                "market_id": spec["market_id"],
                "market_slug": spec["market_slug"],
                "market_question": spec["market_question"],
                "condition_id": spec["condition_id"],
                "market_active": spec["market_active"],
                "market_closed": spec["market_closed"],
                "outcome_index": spec["outcome_index"],
                "outcome": spec["outcome"],
                "token_id": spec["token_id"],
                "timestamp": ts,
                "price": price,
                "size": size,
                "side": side,
            }
        )
    return rows


def write_csv(rows: list[dict[str, Any]], output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", newline="", encoding="utf-8") as fp:
        writer = csv.writer(fp)
        writer.writerow(
            [
                "event_id",
                "event_slug",
                "event_title",
                "market_id",
                "market_slug",
                "market_question",
                "condition_id",
                "market_active",
                "market_closed",
                "outcome_index",
                "outcome",
                "token_id",
                "timestamp",
                "timestamp_iso_utc",
                "price",
                "size",
                "side",
            ]
        )

        for row in rows:
            timestamp = int(row["timestamp"])
            iso_ts = datetime.fromtimestamp(timestamp / 1000, tz=timezone.utc).isoformat()
            writer.writerow(
                [
                    row["event_id"],
                    row["event_slug"],
                    row["event_title"],
                    row["market_id"],
                    row["market_slug"],
                    row["market_question"],
                    row["condition_id"],
                    row["market_active"],
                    row["market_closed"],
                    row["outcome_index"],
                    row["outcome"],
                    row["token_id"],
                    timestamp,
                    iso_ts,
                    row["price"],
                    row["size"],
                    row["side"],
                ]
            )


def default_output(event_key: str, start_ms: int, end_ms: int) -> str:
    safe_key = event_key.replace("/", "_")
    return f"examples/polymarket_event_{safe_key}_{start_ms}_{end_ms}_1s.csv"


def main() -> None:
    args = parse_args()
    if not args.event_id and not args.event_slug:
        raise ValueError("one of --event-id/--event-slug is required")

    start_ms = parse_utc_timestamp_ms(args.start_time)
    end_ms = parse_utc_timestamp_ms(args.end_time)
    if end_ms <= start_ms:
        raise ValueError("end_time must be greater than start_time")
    if (end_ms - start_ms) % 1000 != 0:
        raise ValueError("start_time/end_time must align to whole-second boundaries")

    event_item = fetch_gamma_event(
        gamma_base_url=args.gamma_base_url,
        event_id=str(args.event_id).strip() if args.event_id else None,
        event_slug=str(args.event_slug).strip() if args.event_slug else None,
    )
    specs = parse_event_market_outcomes(event_item)

    all_rows: list[dict[str, Any]] = []
    per_outcome_summary: list[dict[str, Any]] = []
    seconds_per_series = (end_ms - start_ms) // 1000

    ctx = zmq.Context()
    dealer = ctx.socket(zmq.DEALER)
    dealer.connect(args.address)
    try:
        for spec in specs:
            by_second = fetch_outcome_trade_seconds(
                dealer,
                args,
                spec,
                start_ms=start_ms,
                end_ms=end_ms,
            )
            dense_rows = build_dense_rows(
                spec,
                by_second,
                start_ms=start_ms,
                end_ms=end_ms,
            )
            all_rows.extend(dense_rows)
            per_outcome_summary.append(
                {
                    "market_id": spec["market_id"],
                    "market_slug": spec["market_slug"],
                    "outcome_index": spec["outcome_index"],
                    "outcome": spec["outcome"],
                    "token_id": spec["token_id"],
                    "seconds": seconds_per_series,
                    "traded_seconds": len(by_second),
                    "empty_seconds": seconds_per_series - len(by_second),
                }
            )
    finally:
        dealer.close(linger=0)
        ctx.term()

    all_rows.sort(
        key=lambda row: (
            str(row.get("market_slug") or ""),
            int(row.get("outcome_index") or 0),
            int(row.get("timestamp") or 0),
        )
    )

    event_key = str(event_item.get("slug") or event_item.get("id") or "event")
    output = args.output or default_output(event_key, start_ms, end_ms)
    output_path = Path(output)
    write_csv(all_rows, output_path)

    unique_market_ids = {str(item["market_id"]) for item in specs}
    total_rows = len(all_rows)
    traded_rows = sum(int(item["traded_seconds"]) for item in per_outcome_summary)

    summary = {
        "event_id": event_item.get("id"),
        "event_slug": event_item.get("slug"),
        "event_title": event_item.get("title"),
        "source": args.source,
        "require_complete": not bool(args.allow_incomplete),
        "start_time_ms": start_ms,
        "end_time_ms": end_ms,
        "seconds_per_series": seconds_per_series,
        "markets": len(unique_market_ids),
        "outcomes": len(specs),
        "rows": total_rows,
        "traded_rows": traded_rows,
        "empty_rows": total_rows - traded_rows,
        "output": str(output_path),
        "series": per_outcome_summary,
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
