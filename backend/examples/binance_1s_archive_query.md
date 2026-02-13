# Binance 1s 历史查询（归档优先）

## 场景说明

当你要查询 Binance 某标的的秒级历史价格序列时，推荐使用：

- `data_type=trades`
- `granularity=1s`
- `source=auto`（默认）

该模式会优先使用 `data.binance.vision` 的 `aggTrades` 归档数据，只有当归档未覆盖（通常是最近时间段）时才回退到 API 查询。

## 请求参数模板

`params` 常用字段：

```json
{
  "granularity": "1s",
  "source": "auto",
  "market": "spot",
  "price_mode": "last",
  "start_time": 1715300000000,
  "end_time": 1715303600000
}
```

字段说明：

- `granularity`: 固定 `1s`
- `source`: `auto | archive | api`
  - `auto`: 归档优先 + API 兜底（推荐）
  - `archive`: 只查归档（必须提供 `start_time/end_time`）
  - `api`: 只走 Binance `aggTrades` API
- `market`: `spot | um`（`um` 表示 U 本位合约归档路径）
- `price_mode`: `last | vwap`
- `start_time/end_time`: Unix 毫秒时间戳

## 通过 query_client 发起请求

```bash
python examples/query_client.py \
  --exchange binance \
  --symbol BTCUSDT \
  --data-type trades \
  --granularity 1s \
  --source auto \
  --market spot \
  --price-mode last \
  --start-time 1715300000000 \
  --end-time 1715303600000
```

## ZMQ Query 原始请求模板

```json
{
  "action": "query",
  "exchange": "binance",
  "symbol": "BTCUSDT",
  "data_type": "trades",
  "params": {
    "granularity": "1s",
    "source": "auto",
    "market": "spot",
    "price_mode": "last",
    "start_time": 1715300000000,
    "end_time": 1715303600000
  }
}
```

## 返回示例（节选）

```json
{
  "status": "ok",
  "request_id": "f52f3d0c-xxxx-xxxx-xxxx-7f9d3a5a9abc",
  "data": {
    "exchange": "binance",
    "symbol": "BTC-USDT",
    "channel": "binance_query",
    "timestamp": 1715303600000.0,
    "received_at": 1715303600456.0,
    "trades": [
      {
        "id": "BTC-USDT-1715303598000",
        "price": 63250.12,
        "size": 1.284,
        "side": "buy",
        "timestamp": 1715303598000.0
      },
      {
        "id": "BTC-USDT-1715303599000",
        "price": 63249.98,
        "size": 0.772,
        "side": "sell",
        "timestamp": 1715303599000.0
      }
    ],
    "data_type": "trades"
  },
  "meta": {
    "exchange": "binance",
    "symbol": "BTCUSDT",
    "channel": "binance_query",
    "query_time_ms": 123.45
  }
}
```

## 备注

- 建议历史大区间使用 `source=auto` + 明确的 `start_time/end_time`。
- 若只验证归档链路可用性，可使用 `source=archive`。
- 若你只要实时近端区间，可使用 `source=api`。
