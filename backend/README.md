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
  - `source=auto|clob|graph|data_api`

## 文档与示例

- 架构文档：`docs/architecture.md`
- Binance 秒级归档优先说明：`backend/examples/binance_1s_archive_query.md`
- 查询客户端：`backend/examples/query_client.py`
- 订阅客户端：`backend/examples/subscriber.py`
- Binance 秒级按日抓取：`backend/examples/fetch_binance_btc_1s_daily.py`
- Polymarket 秒级按日抓取：`backend/examples/fetch_polymarket_topic_1s_daily.py`

## 快速安装（backend 目录）

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e .[dev]
```

## 查询示例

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
