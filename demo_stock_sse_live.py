#!/usr/bin/env python3
"""通过 SSE 持续获取 EastMoney 实时数据流（行情/逐笔/分时）。"""

from __future__ import annotations

import argparse
import json
import threading
import time
from dataclasses import dataclass
from typing import Any

from curl_cffi import requests

from eastmoney_fxx_mapper import SseTickMapper


UA_CHROME_124 = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/124.0.0.0 Safari/537.36"
)

COMMON_HEADERS = {
    "Accept": "*/*",
    "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
    "Cache-Control": "no-cache",
    "Pragma": "no-cache",
    "Referer": "https://quote.eastmoney.com/",
    "User-Agent": UA_CHROME_124,
}


@dataclass
class SymbolTarget:
    code: str
    market: int
    secid: str
    note: str


def resolve_symbol(code_or_name: str, market: int | None = None) -> SymbolTarget:
    raw = code_or_name.strip()
    alias = {
        "万科A": "000002",
        "万科": "000002",
        "中国平安": "601318",
        "平安银行": "000001",
    }
    code = alias.get(raw, raw)

    if not code.isdigit() or len(code) != 6:
        raise ValueError(f"仅支持 6 位证券代码，收到: {code_or_name}")

    if market is None:
        market = 1 if code.startswith(("5", "6", "9")) else 0

    note = ""
    if code == "000001" and market == 0:
        note = "000001 在深市是平安银行；中国平安是 601318（沪市）。"
    if code == "000001" and market == 1:
        note = "1.000001 通常是上证指数，不是中国平安。"

    return SymbolTarget(code=code, market=market, secid=f"{market}.{code}", note=note)


def parse_detail_row(row: str) -> dict[str, Any] | None:
    parts = row.split(",")
    if len(parts) < 5:
        return None

    side_map = {"1": "卖盘", "2": "买盘", "4": "中性盘"}
    time_text, price_text, volume_text, count_text, side_code = parts[:5]

    try:
        price = float(price_text)
    except ValueError:
        price = price_text

    try:
        volume_hand = float(volume_text)
    except ValueError:
        volume_hand = volume_text

    return {
        "时间": time_text,
        "成交价": price,
        "成交量(手)": volume_hand,
        "成交量(股)": int(volume_hand * 100) if isinstance(volume_hand, (int, float)) else None,
        "笔数": int(count_text) if count_text.isdigit() else count_text,
        "方向代码": side_code,
        "方向": side_map.get(side_code, "未知"),
    }


class SseStreams:
    def __init__(
        self,
        secid: str,
        print_lock: threading.Lock,
        *,
        details_size: int = 13,
        details_source_mode: bool = False,
        max_reconnect_errors: int = 200,
    ) -> None:
        self.secid = secid
        self.print_lock = print_lock
        self.stop_event = threading.Event()
        self.mapper = SseTickMapper()
        self.details_size = max(1, details_size)
        self.details_source_mode = details_source_mode
        self.max_reconnect_errors = max_reconnect_errors
        self._details_buffer: list[str] = []
        self._details_pre_price: float | int = 0

    def _log(self, tag: str, payload: Any) -> None:
        with self.print_lock:
            print(f"[{time.strftime('%H:%M:%S')}] {tag}")
            if isinstance(payload, str):
                print(payload)
            else:
                print(json.dumps(payload, ensure_ascii=False, indent=2))

    def _stream_loop(self, tag: str, url: str, params: dict[str, str], handler) -> None:
        error_count = 0
        while not self.stop_event.is_set():
            if error_count >= self.max_reconnect_errors:
                self._log(tag, {"error": "reconnect limit reached", "count": error_count})
                return
            response = None
            try:
                response = requests.get(
                    url,
                    params=params,
                    headers=COMMON_HEADERS,
                    impersonate="chrome124",
                    stream=True,
                    timeout=40,
                )
                response.raise_for_status()

                for raw_line in response.iter_lines():
                    if self.stop_event.is_set():
                        return
                    if not raw_line:
                        continue

                    line = raw_line.decode("utf-8", errors="ignore")
                    if not line.startswith("data: "):
                        continue

                    event = json.loads(line[6:].strip())
                    if not isinstance(event, dict):
                        continue
                    handler(event)
            except Exception as exc:
                error_count += 1
                self._log(
                    tag,
                    {
                        "error": str(exc),
                        "action": "1秒后重连",
                        "error_count": error_count,
                        "max": self.max_reconnect_errors,
                    },
                )
                time.sleep(1)
            finally:
                if response is not None:
                    response.close()

    def run_quote(self) -> None:
        fields = (
            "f58,f107,f57,f43,f59,f169,f170,f152,f46,f60,f44,f45,f47,f48,"
            "f19,f532,f39,f161,f49,f171,f50,f86,f600,f601,f154,f84,f85,f168,"
            "f108,f116,f167,f164,f92,f71,f117,f292,f113,f114,f115,f119,f120,"
            "f121,f122,f296"
        )

        def handle(event: dict[str, Any]) -> None:
            mapped = self.mapper.on_event(event, keep_unknown=False)
            self._log("QUOTE", mapped)

        self._stream_loop(
            "QUOTE",
            "https://23.push2.eastmoney.com/api/qt/stock/sse",
            {
                "fields": fields,
                "mpi": "1000",
                "invt": "2",
                "fltt": "1",
                "secid": self.secid,
                "ut": "fa5fd1943c7b386f172d6893dbfba10b",
                "dect": "1",
                "wbp2u": "|0|0|0|web",
            },
            handle,
        )

    def run_details(self) -> None:
        def handle(event: dict[str, Any]) -> None:
            data = event.get("data")
            if not isinstance(data, dict):
                return

            full = event.get("full")
            details = data.get("details")
            if not isinstance(details, list):
                return

            if full == 1:
                self._details_buffer = details
                self._details_pre_price = data.get("prePrice", 0)
            elif full == 0:
                if self.details_source_mode:
                    self._details_buffer = self._details_buffer + details
                else:
                    keep = self.details_size + 1
                    self._details_buffer = (self._details_buffer + details)[-keep:]
            else:
                return

            rows = []
            if self.details_source_mode:
                selected = self._details_buffer
            else:
                selected = list(reversed(self._details_buffer))[: self.details_size]

            for row in selected:
                if isinstance(row, str):
                    parsed = parse_detail_row(row)
                    if parsed is not None:
                        rows.append(parsed)
            if rows:
                self._log("DETAILS", rows)

        params = {
            "fields1": "f1,f2,f3,f4",
            "fields2": "f51,f52,f53,f54,f55",
            "ut": "bd1d9ddb04089700cf9c27f6f7426281",
            "fltt": "2",
            "pos": f"-{self.details_size + 1}",
            "secid": self.secid,
            "wbp2u": "|0|0|0|web",
        }

        if self.details_source_mode:
            params["mpi"] = "2000"
        else:
            params["mpi"] = "1000"
            params["dect"] = "1"

        self._stream_loop(
            "DETAILS",
            "https://92.push2.eastmoney.com/api/qt/stock/details/sse",
            params,
            handle,
        )

    def run_trends(self) -> None:
        def handle(event: dict[str, Any]) -> None:
            data = event.get("data")
            if not isinstance(data, dict):
                return
            trends = data.get("trends")
            if not isinstance(trends, list) or not trends:
                return
            last = trends[-1]
            self._log("TRENDS", {"latest": last, "count": len(trends), "full": event.get("full")})

        self._stream_loop(
            "TRENDS",
            "https://push2.eastmoney.com/api/qt/stock/trends2/sse",
            {
                "fields1": "f1,f2,f3,f4,f5,f6,f7,f8,f9,f10,f11,f12,f13,f17",
                "fields2": "f51,f52,f53,f54,f55,f56,f57,f58",
                "mpi": "1000",
                "ut": "fa5fd1943c7b386f172d6893dbfba10b",
                "secid": self.secid,
                "ndays": "1",
                "iscr": "0",
                "iscca": "0",
                "wbp2u": "|0|0|0|web",
            },
            handle,
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="SSE 实时数据流监听")
    parser.add_argument("symbol", help="证券代码或名称，如 000002 / 601318 / 中国平安")
    parser.add_argument("--market", type=int, choices=[0, 1], help="市场: 0=深市, 1=沪市")
    parser.add_argument(
        "--streams",
        default="all",
        choices=["quote", "details", "trends", "all"],
        help="监听流类型",
    )
    parser.add_argument("--details-size", type=int, default=13, help="逐笔列表长度，网页默认 13")
    parser.add_argument(
        "--details-source",
        action="store_true",
        help="使用源码 fscj_source_sse 模式（mpi=2000，返回累积原始列表）",
    )
    parser.add_argument("--duration", type=int, default=0, help="运行秒数，0 表示持续运行")
    args = parser.parse_args()

    target = resolve_symbol(args.symbol, market=args.market)
    print(f"开始 SSE 监听: symbol={args.symbol} secid={target.secid} streams={args.streams}")
    if target.note:
        print(f"提示: {target.note}")

    streams = SseStreams(
        target.secid,
        print_lock=threading.Lock(),
        details_size=args.details_size,
        details_source_mode=args.details_source,
        max_reconnect_errors=200,
    )

    thread_targets: list[tuple[str, Any]] = []
    if args.streams in ("quote", "all"):
        thread_targets.append(("quote", streams.run_quote))
    if args.streams in ("details", "all"):
        thread_targets.append(("details", streams.run_details))
    if args.streams in ("trends", "all"):
        thread_targets.append(("trends", streams.run_trends))

    threads = [threading.Thread(target=fn, name=name, daemon=True) for name, fn in thread_targets]
    for thread in threads:
        thread.start()

    try:
        if args.duration > 0:
            time.sleep(args.duration)
            streams.stop_event.set()
        else:
            while True:
                time.sleep(1)
    except KeyboardInterrupt:
        streams.stop_event.set()
        print("\n用户中断，停止监听...")

    for thread in threads:
        thread.join(timeout=2)


if __name__ == "__main__":
    main()
