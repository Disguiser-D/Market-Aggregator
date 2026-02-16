# Market Aggregator Backend

基于 `asyncio + ZeroMQ` 的市场数据聚合后端。

## 当前能力（代码主导）

### 实时渠道

- `BinanceRealtimeChannel`：`exchange=binance`，当前输出 `ticker`
- `EastMoneyRealtimeChannel`：`exchange=eastmoney`，当前输出 `ticker`

### 查询渠道

- `BinanceQueryChannel`：`ticker/orderbook/ohlcv/trades`
  - `trades` 支持 `granularity=1s`
  - `source=auto|archive|api`
  - `price_mode=last|vwap`
- `TDXQueryChannel`：`ticker/orderbook/ohlcv/trades`
- `PolymarketQueryChannel`：仅 `trades`，秒级聚合输出
  - `source=auto|subgraph|clob|graph|data_api`

## 文档与示例

- 架构文档：`docs/architecture.md`
- Binance 秒级归档优先说明：`backend/examples/binance_1s_archive_query.md`
- 查询客户端：`backend/examples/query_client.py`
- 订阅客户端：`backend/examples/subscriber.py`
- 最小查询服务启动脚本：`backend/examples/run_query_server_minimal.py`
- Binance 秒级按日抓取：`backend/examples/fetch_binance_btc_1s_daily.py`
- Binance 秒级按时间段抓取：`backend/examples/fetch_binance_symbol_1s_range.py`
- Polymarket 事件内全市场全结果秒级按时间段抓取（补齐空秒）：`backend/examples/fetch_polymarket_event_all_markets_1s_range.py`

## 快速安装（backend 目录）

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e .[dev]
```

## 查询示例

```bash
# 先启动仅含 Binance + Polymarket 查询通道的最小服务
# 默认已配置可用 Subgraph，直接启动即可
python examples/run_query_server_minimal.py

# 新开一个终端执行查询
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

# Binance 指定时间段秒级 CSV 导出（需先启动 query server）
python examples/fetch_binance_symbol_1s_range.py \
  --symbol BTCUSDT \
  --start-time 2026-02-12T00:00:00Z \
  --end-time 2026-02-12T00:10:00Z \
  --source auto

# Polymarket 指定事件下全部市场全部 outcome 秒级 CSV 导出（空秒补齐）
python examples/fetch_polymarket_event_all_markets_1s_range.py \
  --event-slug microstrategy-sell-any-bitcoin-in-2025 \
  --start-time 2025-12-30T00:00:00Z \
  --end-time 2025-12-30T12:00:00Z \
  --source subgraph

# 允许非完整模式（不强制 require_complete）
python examples/fetch_polymarket_event_all_markets_1s_range.py \
  --event-id 16167 \
  --start-time 2025-12-30T00:00:00Z \
  --end-time 2025-12-30T12:00:00Z \
  --source data_api \
  --allow-incomplete
```

## 实时订阅模式

- 按需订阅：服务启动后不会自动订阅任何实时标的。
- 需要客户端发送 `action=subscribe` 才会开始拉取指定标的。
- 支持 `action=unsubscribe` 取消订阅。

示例请求体（msgpack 前的字典结构）：

```python
{
  "action": "subscribe",
  "exchange": "binance",
  "symbol": "BTC-USDT",
  "data_type": "ticker",
  "client_id": "client-a"
}
```

## 配置注意事项

`config/settings.yaml` 中包含以下占位渠道：

- `channels.internal_collector.InternalCollectorChannel`
- `channels.market_rest.MarketRESTChannel`

当前仓库未提供这两个模块文件。若直接加载完整配置，会在动态导入渠道时失败。请先移除或补齐对应实现。
