# Market Aggregator - 架构与实现对齐文档（代码主导）

> 本文档以当前仓库 `backend/` 代码为准，用于替代偏设计稿式说明。

## 1. 当前实现范围

当前代码实现了一个基于 `asyncio + ZeroMQ` 的市场数据聚合后端，包含：

- 实时通道（`RealtimeChannel`）：`binance_realtime`、`eastmoney_realtime`
- 查询通道（`QueryChannel`）：`binance_query`、`tdx_query`、`polymarket_query`
- 引擎与缓存：`core.engine`、`core.cache`
- 传输层：`transport.publisher`（PUB）、`transport.query_server`（ROUTER）

## 2. 模块结构

```text
backend/
├── channels/
│   ├── base.py
│   ├── binance_realtime.py
│   ├── eastmoney_realtime.py
│   ├── binance_query.py
│   ├── binance_archive.py
│   ├── tdx_query.py
│   └── polymarket_query.py
├── core/
│   ├── models.py
│   ├── cache.py
│   ├── registry.py
│   ├── channel_factory.py
│   ├── engine.py
│   └── logging_setup.py
├── transport/
│   ├── protocol.py
│   ├── publisher.py
│   └── query_server.py
├── config/
│   ├── loader.py
│   └── settings.yaml
└── examples/
```

## 3. 运行链路

标准运行链路如下：

1. `config.loader.load_settings()` 读取配置，并替换 `${ENV_VAR}`。
2. `core.channel_factory.build_registry()` 动态导入并实例化渠道。
3. `core.engine.Engine.start()`：
   - 启动 `ZMQPublisher`
   - 启动 `ZMQQueryServer`
   - 拉起全部实时渠道任务（含自动重连）
   - 按需订阅：仅在收到订阅请求后拉取标的实时数据

### 3.1 实时路径

```text
RealtimeChannel.run() -> emit_data(MarketData)
  -> Engine._on_realtime_data()
     -> DataCache.update()
     -> ZMQPublisher.publish()
```

### 3.2 查询路径

```text
DEALER -> ROUTER(ZMQQueryServer)
  -> QueryRequest.from_payload()
  -> Engine.handle_query()
  -> action=query: RequestValidator -> channel.validate_query() -> channel.query(...)
  -> action=subscribe/unsubscribe: RequestValidator -> channel.validate_subscription() -> SubscriptionManager
  -> QueryResponse -> ROUTER 返回
```

## 4. 数据模型（`core.models`）

基础模型 `MarketData` 字段：

- `exchange`
- `symbol`
- `channel`
- `timestamp`（ms）
- `received_at`（ms）

子模型：

- `TickerData`（`data_type=ticker`）
- `OHLCVData`（`data_type=ohlcv`）
- `OrderBookData`（`data_type=orderbook`）
- `TradeData`（`data_type=trades`）

序列化：`to_dict()/from_dict()`，配合 `msgpack` 使用。

## 5. 渠道能力矩阵

### 5.1 实时渠道

1. `BinanceRealtimeChannel`

- 交易所：`binance`
- 当前支持数据：`ticker`
- 通过 `@ticker`、`@bookTicker`、`@avgPrice` 融合生成标准 `TickerData`

2. `EastMoneyRealtimeChannel`

- 交易所：默认 `eastmoney`
- 当前支持数据：`ticker`
- SSE 数据源：`/api/qt/stock/sse`
- 支持多种 A 股符号输入（如 `000001`、`sh601318`、`0.300750`）

### 5.2 查询渠道

1. `BinanceQueryChannel`

- 交易所：`binance`
- 支持 `ticker/orderbook/ohlcv/trades`
- `trades` 支持秒级聚合：`granularity=1s`
- 秒级查询支持 `source=auto|archive|api`
- 归档能力由 `BinanceArchiveDataSource` 提供，来源 `data.binance.vision`
- 支持 `price_mode=last|vwap`

2. `TDXQueryChannel`

- 交易所：`tdx`
- 支持 `ticker/orderbook/ohlcv/trades`
- 依赖 HTTP 服务接口：`/api/quote`、`/api/kline`、`/api/trade`

3. `PolymarketQueryChannel`

- 交易所：`polymarket`
- 仅支持 `trades`
- 输出粒度仅支持秒级（`granularity=1s` 或不传）
- 数据源：`auto|clob|graph|data_api`
- 支持 `topic/token_id/condition_id/outcome` 参数解析

## 6. Engine 行为（`core.engine.Engine`）

关键行为：

- 启动时统一订阅数据类型：`ticker/ohlcv/orderbook/trades`（渠道内部做过滤）
- 实时数据处理：缓存 + PUB 广播
- 查询路由：按交易所取首个 query channel
- 内置状态与指标：
  - `running`
  - `realtime_channels` / `query_channels`
  - `uptime_seconds`
  - `metrics`（`query_total/query_failed_total/reconnect_total/realtime_msg_total`）

`QueryServer` 支持 `action=status`，可直接返回引擎状态载荷。

## 7. 缓存策略（`core.cache.DataCache`）

- 键格式：`exchange.symbol.data_type`
- `ticker/orderbook`：只保留最新一条
- `trades/ohlcv`：按队列保留，长度受 `max_items_per_symbol` 控制
- 过期策略：`ttl`（秒）转毫秒后统一清理

## 8. ZMQ 协议（按代码）

### 8.1 PUB/SUB

- Topic：`{exchange}.{symbol}.{data_type}`
- 帧：`[topic, msgpack(MarketData.to_dict())]`

### 8.2 DEALER/ROUTER

客户端发送：

```text
[b"", request_id_bytes, msgpack_payload]
```

服务端接收：

```text
[identity, b"", request_id_bytes, msgpack_payload]
```

支持动作：

- `action=query`
- `action=status`
- `action=subscribe`
- `action=unsubscribe`

统一响应结构：`QueryResponse.to_dict()`。

## 9. 配置说明（现状）

主配置文件：`backend/config/settings.yaml`。

包含：

- `exchanges`
- `channels`
- `zmq.publisher` / `zmq.query_server`
- `engine.cache`
- `logging`

### 9.1 当前配置中的已知不一致

配置里存在：

- `channels.internal_collector.InternalCollectorChannel`
- `channels.market_rest.MarketRESTChannel`

当前仓库没有这两个模块文件。若直接使用完整默认配置构建 registry，会在导入阶段失败。使用时需补齐实现或从配置中移除。

## 10. 示例脚本

- `backend/examples/query_client.py`：DEALER 查询客户端
- `backend/examples/subscriber.py`：SUB 订阅客户端
- `backend/examples/fetch_binance_btc_1s_daily.py`：Binance 秒级按日抓取
- `backend/examples/fetch_polymarket_topic_1s_daily.py`：Polymarket 秒级按日抓取
