# Market Aggregator - 架构设计与开发文档

## 1. 项目概述

### 1.1 项目定位

Market Aggregator 是一个 Python 市场数据聚合服务，从多个数据渠道（第三方 API 和自研采集服务）获取不同交易所的市场数据，统一标准化后通过 ZeroMQ 对外分发。

### 1.2 核心能力

- **多交易所支持**：聚合多个交易所的行情数据
- **多渠道接入**：每个交易所可由多个数据渠道提供数据，渠道与交易所是多对多关系
- **双模式数据获取**：
  - **实时模式**：渠道持续推送数据（WebSocket/Stream）
  - **查询模式**：按需请求指定交易所、指定标的的数据（REST API）
- **双协议分发**：
  - **ZMQ PUB/SUB**：推送实时数据流
  - **ZMQ DEALER/ROUTER**：请求-响应式查询
- **多数据类型**：Ticker、OHLCV（K线）、OrderBook（深度）、Trades（成交记录）

### 1.3 设计原则

| 原则 | 说明 |
|------|------|
| 职责分离 | 渠道适配、数据标准化、调度、传输各自独立 |
| 开闭原则 | 新增渠道/交易所只需添加配置 + Adapter 类，不改现有代码 |
| 异步优先 | 基于 asyncio，实时与查询互不阻塞 |
| 简单部署 | 单机运行，单进程 asyncio 事件循环 |

---

## 2. 系统架构

### 2.1 分层架构

```
┌─────────────────────────────────────────────────────────────────────────┐
│                          Market Aggregator                              │
│                                                                         │
│  ┌─────────────── Layer 1: Channel Adapters (渠道适配层) ────────────┐   │
│  │                                                                   │   │
│  │  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐           │   │
│  │  │  Channel A   │  │  Channel B   │  │  Channel C   │   ...     │   │
│  │  │  (Realtime)  │  │  (Query)     │  │  (Query)     │           │   │
│  │  └──────┬───────┘  └──────┬───────┘  └──────┬───────┘           │   │
│  └─────────┼─────────────────┼─────────────────┼────────────────────┘   │
│            │                 │                 │                         │
│            ▼                 ▼                 ▼                         │
│  ┌─────────────── Layer 2: Normalization (数据标准化层) ─────────────┐   │
│  │           raw data  ──▶  Unified MarketData Models               │   │
│  └──────────────────────────────┬────────────────────────────────────┘   │
│                                 │                                        │
│                                 ▼                                        │
│  ┌─────────────── Layer 3: Core Engine (核心引擎) ──────────────────┐   │
│  │                                                                   │   │
│  │  ┌────────────┐   ┌────────────┐   ┌────────────┐               │   │
│  │  │  Registry  │   │ Dispatcher │   │   Cache    │               │   │
│  │  │ (注册中心)  │   │  (调度器)   │   │ (数据缓存) │               │   │
│  │  └────────────┘   └────────────┘   └────────────┘               │   │
│  └──────────────────────────┬────────────────────────────────────────┘   │
│                             │                                            │
│                             ▼                                            │
│  ┌─────────────── Layer 4: ZMQ Transport (传输层) ──────────────────┐   │
│  │                                                                   │   │
│  │  ┌──────────────────┐       ┌───────────────────┐                │   │
│  │  │   PUB Socket     │       │  ROUTER Socket    │                │   │
│  │  │  (实时数据广播)   │       │  (查询请求处理)    │                │   │
│  │  │  tcp://*:5555    │       │  tcp://*:5556     │                │   │
│  │  └──────────────────┘       └───────────────────┘                │   │
│  └───────────────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────────┘
```

### 2.2 数据流

#### 实时数据流（Realtime → PUB/SUB）

```
RealtimeChannel ──stream──▶ normalize() ──▶ Engine ──┬──▶ ZMQ PUB ──▶ Subscribers
                                                      │
                                                      └──▶ Cache (缓存最新快照)
```

1. RealtimeChannel 通过 WebSocket/Stream 持续接收原始数据
2. 渠道内置的 normalize() 将原始数据转为统一 MarketData 模型
3. Engine 接收标准化数据，更新内存缓存
4. Engine 将数据发布到 ZMQ PUB socket，附带 topic

#### 查询数据流（DEALER/ROUTER）

```
Client ──DEALER──▶ ZMQ ROUTER ──▶ Engine.handle_query()
                                        │
                                        ▼
                                  Registry.find_query_channel(exchange)
                                        │
                                        ▼
                                  QueryChannel.query(exchange, symbol, ...)
                                        │
                                        ▼
                                   normalize() ──▶ ROUTER response ──▶ Client
```

1. 客户端通过 DEALER socket 发送查询请求
2. ROUTER socket 接收请求，交由 Engine 处理
3. Engine 通过 Registry 找到支持该交易所查询的渠道
4. 调用 QueryChannel.query()，获取原始数据
5. 标准化后通过 ROUTER socket 返回给客户端

---

## 3. 数据模型

### 3.1 统一标的格式

不同交易所/渠道使用不同的标的命名规范，系统内部统一使用 `{BASE}-{QUOTE}` 格式：

| 来源 | 原始格式 | 统一格式 |
|------|---------|---------|
| Binance | `BTCUSDT` | `BTC-USDT` |
| OKX | `BTC-USDT` | `BTC-USDT` |
| Bitget | `BTCUSDT_SPBL` | `BTC-USDT` |

每个 Channel Adapter 负责自身的格式转换。

### 3.2 MarketData 模型层次

```
MarketData (base)
├── TickerData      - 行情快照
├── OHLCVData       - K线数据
├── OrderBookData   - 订单簿深度
└── TradeData       - 成交记录
```

### 3.3 基础模型

```python
@dataclass
class MarketData:
    exchange: str       # 交易所标识, e.g. "binance"
    symbol: str         # 统一格式标的, e.g. "BTC-USDT"
    data_type: str      # "ticker" | "ohlcv" | "orderbook" | "trades"
    channel: str        # 数据来源渠道标识, e.g. "channel_a"
    timestamp: float    # 数据源时间戳 (Unix ms)
    received_at: float  # 本地接收时间戳 (Unix ms)
```

### 3.4 Ticker 数据

```python
@dataclass
class TickerData(MarketData):
    data_type: str = "ticker"

    last_price: float       # 最新成交价
    bid_price: float        # 买一价
    ask_price: float        # 卖一价
    bid_size: float         # 买一量
    ask_size: float         # 卖一量
    volume_24h: float       # 24h成交量
    high_24h: float         # 24h最高价
    low_24h: float          # 24h最低价
    change_pct_24h: float   # 24h涨跌幅 (百分比)
```

### 3.5 OHLCV 数据（K线）

```python
@dataclass
class OHLCVData(MarketData):
    data_type: str = "ohlcv"

    interval: str       # K线周期: "1m", "5m", "15m", "1h", "4h", "1d"
    open: float         # 开盘价
    high: float         # 最高价
    low: float          # 最低价
    close: float        # 收盘价
    volume: float       # 成交量
    open_time: float    # 开盘时间 (Unix ms)
    close_time: float   # 收盘时间 (Unix ms)
```

### 3.6 OrderBook 数据（订单簿）

```python
@dataclass
class OrderBookData(MarketData):
    data_type: str = "orderbook"

    bids: list[list[float]]   # [[price, size], ...] 买盘，价格降序
    asks: list[list[float]]   # [[price, size], ...] 卖盘，价格升序
    depth: int                 # 档位数
```

### 3.7 Trade 数据（成交记录）

```python
@dataclass
class TradeData(MarketData):
    data_type: str = "trades"

    trades: list[dict]
    # 每条 trade:
    # {
    #     "id": str,           # 成交ID (可选)
    #     "price": float,      # 成交价
    #     "size": float,       # 成交量
    #     "side": str,         # "buy" | "sell"
    #     "timestamp": float   # 成交时间 (Unix ms)
    # }
```

### 3.8 序列化约定

所有 MarketData 使用 **msgpack** 序列化，遵循以下规则：

- 浮点数使用 float64
- 时间戳统一为 Unix 毫秒 (float)
- 字符串使用 UTF-8 编码
- `MarketData.to_dict()` → `dict` → `msgpack.packb(dict)`
- `MarketData.from_dict(dict)` ← `dict` ← `msgpack.unpackb(bytes)`

---

## 4. 配置规范

### 4.1 配置文件路径

`config/settings.yaml` 为主配置文件。

### 4.2 配置结构

```yaml
# ============================================================
# Market Aggregator 配置文件
# ============================================================

# 交易所定义
exchanges:
  binance:
    name: "Binance"
    symbols:
      - "BTC-USDT"
      - "ETH-USDT"
      - "SOL-USDT"

  okx:
    name: "OKX"
    symbols:
      - "BTC-USDT"
      - "ETH-USDT"

  bitget:
    name: "Bitget"
    symbols:
      - "BTC-USDT"

# 渠道定义
channels:
  # 实时渠道示例：第三方 WebSocket API
  crypto_ws:
    class: "channels.crypto_ws.CryptoWSChannel"
    type: "realtime"
    exchanges:
      - binance
      - okx
    config:
      reconnect_interval: 5        # 重连间隔基数 (秒)
      max_reconnect_interval: 60   # 最大重连间隔 (秒)
      heartbeat_interval: 30       # 心跳间隔 (秒)

  # 查询渠道示例：自研采集服务
  internal_collector:
    class: "channels.internal_collector.InternalCollectorChannel"
    type: "query"
    exchanges:
      - bitget
    config:
      base_url: "http://localhost:8080"
      timeout: 10                  # 查询超时 (秒)
      max_retries: 3               # 最大重试次数

  # 查询渠道示例：第三方 REST API
  market_rest:
    class: "channels.market_rest.MarketRESTChannel"
    type: "query"
    exchanges:
      - okx
      - bitget
    config:
      api_key: "${MARKET_REST_API_KEY}"   # 支持环境变量引用
      rate_limit: 10                       # 每秒最大请求数
      timeout: 15

# ZeroMQ 传输层配置
zmq:
  publisher:
    bind_address: "tcp://*:5555"
    hwm: 1000                  # High Water Mark (消息缓冲上限)

  query_server:
    bind_address: "tcp://*:5556"
    hwm: 100
    timeout: 30                # 查询超时 (秒)

# 引擎配置
engine:
  cache:
    enabled: true
    max_items_per_symbol: 100  # 每个标的最多缓存条数 (用于 trades/ohlcv)
    ttl: 300                   # 缓存过期时间 (秒)

# 日志配置
logging:
  level: "INFO"                # DEBUG | INFO | WARNING | ERROR
  format: "%(asctime)s [%(levelname)s] %(name)s: %(message)s"
  file: "logs/aggregator.log"
  max_size: "50MB"
  backup_count: 5
```

### 4.3 环境变量支持

配置中的 `${VAR_NAME}` 会在加载时替换为对应的环境变量值，用于敏感信息（API Key 等）。

---

## 5. 核心模块设计

### 5.1 Channel 适配层 (`channels/`)

#### 5.1.1 基类定义

```python
# channels/base.py

from abc import ABC, abstractmethod
from enum import Enum
from typing import AsyncIterator, Callable

class ChannelType(str, Enum):
    REALTIME = "realtime"
    QUERY = "query"

class ChannelStatus(str, Enum):
    IDLE = "idle"                  # 初始状态
    CONNECTING = "connecting"      # 正在连接
    CONNECTED = "connected"        # 已连接（仅实时渠道）
    DISCONNECTED = "disconnected"  # 已断开
    RECONNECTING = "reconnecting"  # 正在重连
    ERROR = "error"                # 异常状态

class BaseChannel(ABC):
    """所有渠道的抽象基类"""

    def __init__(self, channel_id: str, config: dict):
        self.channel_id = channel_id
        self.config = config
        self.status = ChannelStatus.IDLE

    @property
    @abstractmethod
    def channel_type(self) -> ChannelType:
        """渠道类型: realtime 或 query"""
        ...

    @abstractmethod
    def get_supported_exchanges(self) -> list[str]:
        """返回该渠道支持的交易所标识列表"""
        ...


class RealtimeChannel(BaseChannel):
    """实时数据渠道基类"""

    @property
    def channel_type(self) -> ChannelType:
        return ChannelType.REALTIME

    @abstractmethod
    async def connect(self) -> None:
        """建立连接"""
        ...

    @abstractmethod
    async def disconnect(self) -> None:
        """断开连接"""
        ...

    @abstractmethod
    async def subscribe(
        self,
        exchange: str,
        symbols: list[str],
        data_types: list[str],
    ) -> None:
        """订阅指定交易所的标的数据"""
        ...

    @abstractmethod
    async def unsubscribe(
        self,
        exchange: str,
        symbols: list[str],
        data_types: list[str],
    ) -> None:
        """取消订阅"""
        ...

    def set_on_data_callback(
        self,
        callback: Callable[["MarketData"], None],
    ) -> None:
        """设置数据回调，Engine 注入"""
        self._on_data = callback

    async def emit_data(self, data: "MarketData") -> None:
        """子类在收到数据后调用，触发回调"""
        if hasattr(self, "_on_data"):
            await self._on_data(data)


class QueryChannel(BaseChannel):
    """手动查询渠道基类"""

    @property
    def channel_type(self) -> ChannelType:
        return ChannelType.QUERY

    @abstractmethod
    async def query(
        self,
        exchange: str,
        symbol: str,
        data_type: str,
        params: dict | None = None,
    ) -> "MarketData":
        """
        查询指定交易所的标的数据

        Args:
            exchange: 交易所标识
            symbol: 统一格式标的 (e.g. "BTC-USDT")
            data_type: 数据类型 ("ticker", "ohlcv", "orderbook", "trades")
            params: 额外查询参数，如 interval, limit, depth 等

        Returns:
            标准化的 MarketData 对象

        Raises:
            QueryError: 查询失败
        """
        ...
```

#### 5.1.2 具体渠道实现示例

```python
# channels/crypto_ws.py

class CryptoWSChannel(RealtimeChannel):
    """示例：通过 WebSocket 获取加密货币实时行情"""

    def get_supported_exchanges(self) -> list[str]:
        return ["binance", "okx"]

    async def connect(self) -> None:
        self.status = ChannelStatus.CONNECTING
        # 建立 WebSocket 连接
        # ...
        self.status = ChannelStatus.CONNECTED

    async def disconnect(self) -> None:
        # 关闭 WebSocket
        # ...
        self.status = ChannelStatus.DISCONNECTED

    async def subscribe(self, exchange, symbols, data_types) -> None:
        # 构建订阅消息，发送给 WebSocket
        # ...
        pass

    async def unsubscribe(self, exchange, symbols, data_types) -> None:
        # 构建取消订阅消息
        # ...
        pass

    async def _message_loop(self) -> None:
        """内部消息循环，解析 WebSocket 消息并 emit"""
        async for raw_msg in self._ws:
            data = self._normalize(raw_msg)  # 转为 MarketData
            await self.emit_data(data)

    def _normalize(self, raw: dict) -> "MarketData":
        """将原始 WebSocket 消息转为统一 MarketData"""
        # 渠道内部实现格式转换
        ...
```

### 5.2 Registry 注册中心 (`core/registry.py`)

```python
class ChannelRegistry:
    """
    管理交易所与渠道的多对多映射关系。
    根据配置文件构建，提供查找能力。
    """

    def __init__(self):
        # exchange_id -> [(channel_instance, channel_type)]
        self._exchange_channels: dict[str, list[tuple[BaseChannel, ChannelType]]] = {}
        # channel_id -> channel_instance
        self._channels: dict[str, BaseChannel] = {}

    def register_channel(self, channel: BaseChannel, exchanges: list[str]) -> None:
        """注册渠道及其支持的交易所"""
        self._channels[channel.channel_id] = channel
        for exchange in exchanges:
            if exchange not in self._exchange_channels:
                self._exchange_channels[exchange] = []
            self._exchange_channels[exchange].append(
                (channel, channel.channel_type)
            )

    def get_realtime_channels(self, exchange: str) -> list[RealtimeChannel]:
        """获取指定交易所的所有实时渠道"""
        return [
            ch for ch, ct in self._exchange_channels.get(exchange, [])
            if ct == ChannelType.REALTIME
        ]

    def get_query_channels(self, exchange: str) -> list[QueryChannel]:
        """获取指定交易所的所有查询渠道"""
        return [
            ch for ch, ct in self._exchange_channels.get(exchange, [])
            if ct == ChannelType.QUERY
        ]

    def get_all_realtime_channels(self) -> list[RealtimeChannel]:
        """获取所有实时渠道（去重）"""
        ...

    def get_all_exchanges(self) -> list[str]:
        """获取所有已注册的交易所"""
        ...

    def get_channel(self, channel_id: str) -> BaseChannel | None:
        """按 ID 获取渠道实例"""
        return self._channels.get(channel_id)
```

### 5.3 Core Engine (`core/engine.py`)

```python
class Engine:
    """
    核心调度引擎，负责：
    1. 管理所有渠道的生命周期
    2. 接收实时数据并转发给 Publisher
    3. 处理查询请求并路由到合适的 QueryChannel
    4. 维护数据缓存
    """

    def __init__(self, registry: ChannelRegistry, config: dict):
        self.registry = registry
        self.config = config
        self.cache = DataCache(config.get("cache", {}))
        self._publisher: ZMQPublisher | None = None
        self._query_server: ZMQQueryServer | None = None
        self._tasks: list[asyncio.Task] = []

    async def start(self) -> None:
        """启动引擎"""
        # 1. 启动 ZMQ Publisher
        self._publisher = ZMQPublisher(self.config["zmq"]["publisher"])
        await self._publisher.start()

        # 2. 启动 ZMQ Query Server
        self._query_server = ZMQQueryServer(
            self.config["zmq"]["query_server"],
            query_handler=self.handle_query,
        )
        await self._query_server.start()

        # 3. 启动所有实时渠道
        for channel in self.registry.get_all_realtime_channels():
            channel.set_on_data_callback(self._on_realtime_data)
            task = asyncio.create_task(self._run_realtime_channel(channel))
            self._tasks.append(task)

    async def stop(self) -> None:
        """停止引擎"""
        # 停止所有实时渠道
        for channel in self.registry.get_all_realtime_channels():
            await channel.disconnect()
        # 取消所有任务
        for task in self._tasks:
            task.cancel()
        # 停止 ZMQ
        await self._publisher.stop()
        await self._query_server.stop()

    async def _run_realtime_channel(self, channel: RealtimeChannel) -> None:
        """运行实时渠道，包含自动重连逻辑"""
        backoff = 1
        max_backoff = channel.config.get("max_reconnect_interval", 60)

        while True:
            try:
                await channel.connect()
                # 订阅配置的交易所和标的
                for exchange in channel.get_supported_exchanges():
                    symbols = self.config["exchanges"][exchange]["symbols"]
                    await channel.subscribe(exchange, symbols, ["ticker", "ohlcv", "orderbook", "trades"])
                backoff = 1  # 连接成功，重置退避
                await channel.run()  # 阻塞，直到断开
            except Exception as e:
                logger.error(f"Channel {channel.channel_id} error: {e}")
                channel.status = ChannelStatus.RECONNECTING
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, max_backoff)

    async def _on_realtime_data(self, data: MarketData) -> None:
        """实时数据回调：缓存 + 发布"""
        self.cache.update(data)
        await self._publisher.publish(data)

    async def handle_query(self, request: QueryRequest) -> QueryResponse:
        """
        处理查询请求

        1. 查找支持该交易所的 QueryChannel
        2. 调用 channel.query()
        3. 返回标准化结果
        """
        channels = self.registry.get_query_channels(request.exchange)
        if not channels:
            return QueryResponse(
                status="error",
                error=f"No query channel available for exchange: {request.exchange}",
                request_id=request.request_id,
            )

        # 使用第一个可用的查询渠道
        channel = channels[0]
        try:
            data = await channel.query(
                exchange=request.exchange,
                symbol=request.symbol,
                data_type=request.data_type,
                params=request.params,
            )
            return QueryResponse(
                status="ok",
                data=data,
                request_id=request.request_id,
                meta={
                    "exchange": request.exchange,
                    "symbol": request.symbol,
                    "channel": channel.channel_id,
                },
            )
        except Exception as e:
            logger.error(f"Query failed: {e}")
            return QueryResponse(
                status="error",
                error=str(e),
                request_id=request.request_id,
            )
```

### 5.4 ZMQ 传输层 (`transport/`)

#### 5.4.1 Publisher (PUB Socket)

```python
# transport/publisher.py

class ZMQPublisher:
    """
    ZMQ PUB Socket 封装
    负责将实时 MarketData 以 topic 方式广播
    """

    def __init__(self, config: dict):
        self.bind_address = config["bind_address"]
        self.hwm = config.get("hwm", 1000)
        self._ctx: zmq.asyncio.Context | None = None
        self._socket: zmq.asyncio.Socket | None = None

    async def start(self) -> None:
        self._ctx = zmq.asyncio.Context()
        self._socket = self._ctx.socket(zmq.PUB)
        self._socket.set_hwm(self.hwm)
        self._socket.bind(self.bind_address)

    async def stop(self) -> None:
        if self._socket:
            self._socket.close()
        if self._ctx:
            self._ctx.term()

    async def publish(self, data: MarketData) -> None:
        """
        发布数据

        消息格式 (multipart):
          Frame 0: topic (bytes)    e.g. b"binance.BTC-USDT.ticker"
          Frame 1: payload (bytes)  msgpack-encoded MarketData dict
        """
        topic = f"{data.exchange}.{data.symbol}.{data.data_type}".encode("utf-8")
        payload = msgpack.packb(data.to_dict())
        await self._socket.send_multipart([topic, payload])
```

#### 5.4.2 Query Server (ROUTER Socket)

```python
# transport/query_server.py

class ZMQQueryServer:
    """
    ZMQ ROUTER Socket 封装
    接收查询请求，委托给 Engine 处理，返回响应
    """

    def __init__(self, config: dict, query_handler: Callable):
        self.bind_address = config["bind_address"]
        self.hwm = config.get("hwm", 100)
        self.timeout = config.get("timeout", 30)
        self._query_handler = query_handler
        self._ctx: zmq.asyncio.Context | None = None
        self._socket: zmq.asyncio.Socket | None = None

    async def start(self) -> None:
        self._ctx = zmq.asyncio.Context()
        self._socket = self._ctx.socket(zmq.ROUTER)
        self._socket.set_hwm(self.hwm)
        self._socket.bind(self.bind_address)
        asyncio.create_task(self._recv_loop())

    async def stop(self) -> None:
        if self._socket:
            self._socket.close()
        if self._ctx:
            self._ctx.term()

    async def _recv_loop(self) -> None:
        """接收请求循环"""
        while True:
            frames = await self._socket.recv_multipart()
            # ROUTER 收到的帧: [identity, empty, request_id, payload]
            identity = frames[0]
            empty = frames[1]       # 空帧分隔符
            request_id = frames[2]
            payload = frames[3]

            # 异步处理，不阻塞接收
            asyncio.create_task(
                self._handle_request(identity, empty, request_id, payload)
            )

    async def _handle_request(
        self, identity: bytes, empty: bytes, request_id: bytes, payload: bytes
    ) -> None:
        """处理单个查询请求"""
        try:
            request_data = msgpack.unpackb(payload, raw=False)
            request = QueryRequest(
                request_id=request_id.decode("utf-8"),
                exchange=request_data["exchange"],
                symbol=request_data["symbol"],
                data_type=request_data["data_type"],
                params=request_data.get("params"),
            )

            response = await asyncio.wait_for(
                self._query_handler(request),
                timeout=self.timeout,
            )

            response_payload = msgpack.packb(response.to_dict())
            await self._socket.send_multipart([
                identity, empty, request_id, response_payload
            ])

        except asyncio.TimeoutError:
            error_resp = msgpack.packb({
                "status": "error",
                "error": "Query timeout",
                "request_id": request_id.decode("utf-8"),
            })
            await self._socket.send_multipart([
                identity, empty, request_id, error_resp
            ])
        except Exception as e:
            logger.error(f"Request handling error: {e}")
```

---

## 6. ZMQ 协议规范

### 6.1 PUB/SUB 协议

#### Topic 格式

```
{exchange}.{symbol}.{data_type}
```

| 字段 | 说明 | 示例 |
|------|------|------|
| exchange | 交易所标识（小写） | `binance`, `okx`, `bitget` |
| symbol | 统一标的格式 | `BTC-USDT`, `ETH-USDT` |
| data_type | 数据类型 | `ticker`, `ohlcv`, `orderbook`, `trades` |

**完整示例**：`binance.BTC-USDT.ticker`

#### 订阅规则

ZMQ PUB/SUB 使用**前缀匹配**：

| 订阅 Topic | 匹配范围 |
|------------|---------|
| `""` (空) | 接收所有消息 |
| `binance` | Binance 的所有数据 |
| `binance.BTC-USDT` | Binance 所有 BTC-USDT 数据 |
| `binance.BTC-USDT.ticker` | 精确匹配 |

> **注意**：无法直接订阅"所有交易所的 ticker"，需为每个交易所分别订阅或订阅全部后在客户端过滤。

#### 消息帧格式

```
Frame 0 (topic):    b"binance.BTC-USDT.ticker"
Frame 1 (payload):  msgpack bytes
```

Payload 结构（msgpack 编码后的 dict）：

```python
{
    "exchange": "binance",
    "symbol": "BTC-USDT",
    "data_type": "ticker",
    "channel": "crypto_ws",
    "timestamp": 1700000000000.0,    # 数据源时间 (Unix ms)
    "received_at": 1700000000050.0,  # 本地接收时间 (Unix ms)
    "data": {
        # data_type 特定字段，见数据模型定义
        "last_price": 42000.50,
        "bid_price": 42000.00,
        "ask_price": 42001.00,
        ...
    }
}
```

### 6.2 DEALER/ROUTER 协议

#### 请求帧格式（Client → Server）

```
Frame 0 (empty):      b""          # 空帧分隔符
Frame 1 (request_id): b"req-001"   # 请求ID，用于响应关联
Frame 2 (payload):    msgpack bytes
```

请求 Payload 结构：

```python
{
    "action": "query",
    "exchange": "bitget",
    "symbol": "BTC-USDT",
    "data_type": "ticker",        # "ticker" | "ohlcv" | "orderbook" | "trades"
    "params": {                    # 可选，按 data_type 不同
        "interval": "1h",          # ohlcv: K线周期
        "limit": 100,              # ohlcv/trades: 返回条数
        "depth": 20,               # orderbook: 档位数
    }
}
```

#### 响应帧格式（Server → Client）

```
Frame 0 (identity):   <dealer-id>  # ROUTER 自动管理
Frame 1 (empty):      b""
Frame 2 (request_id): b"req-001"   # 回显请求ID
Frame 3 (payload):    msgpack bytes
```

响应 Payload 结构：

```python
# 成功
{
    "status": "ok",
    "request_id": "req-001",
    "data": {
        "exchange": "bitget",
        "symbol": "BTC-USDT",
        "data_type": "ticker",
        "timestamp": 1700000000000.0,
        "data": { ... }            # 具体数据字段
    },
    "meta": {
        "channel": "internal_collector",
        "query_time_ms": 150.5     # 查询耗时
    }
}

# 失败
{
    "status": "error",
    "request_id": "req-001",
    "error": "No query channel available for exchange: unknown_exchange"
}
```

---

## 7. 渠道开发指南

### 7.1 新增渠道步骤

1. **创建渠道文件**：在 `channels/` 下创建 `my_channel.py`
2. **继承基类**：根据渠道类型继承 `RealtimeChannel` 或 `QueryChannel`
3. **实现抽象方法**：实现所有必须的方法
4. **添加配置**：在 `config/settings.yaml` 中注册渠道

### 7.2 实时渠道开发模板

```python
# channels/my_realtime_channel.py

import asyncio
import websockets
from channels.base import RealtimeChannel, ChannelStatus
from core.models import TickerData, MarketData
import time

class MyRealtimeChannel(RealtimeChannel):
    """我的实时数据渠道"""

    def __init__(self, channel_id: str, config: dict):
        super().__init__(channel_id, config)
        self._ws = None
        self._subscriptions: dict[str, list[str]] = {}  # exchange -> symbols

    def get_supported_exchanges(self) -> list[str]:
        return ["binance", "okx"]

    async def connect(self) -> None:
        self.status = ChannelStatus.CONNECTING
        url = self.config.get("ws_url", "wss://example.com/ws")
        self._ws = await websockets.connect(url)
        self.status = ChannelStatus.CONNECTED

    async def disconnect(self) -> None:
        if self._ws:
            await self._ws.close()
        self.status = ChannelStatus.DISCONNECTED

    async def subscribe(self, exchange: str, symbols: list[str], data_types: list[str]) -> None:
        self._subscriptions[exchange] = symbols
        # 发送订阅指令给 WebSocket 服务端
        sub_msg = self._build_subscribe_message(exchange, symbols, data_types)
        await self._ws.send(sub_msg)

    async def unsubscribe(self, exchange: str, symbols: list[str], data_types: list[str]) -> None:
        # 发送取消订阅指令
        ...

    async def run(self) -> None:
        """主消息循环"""
        async for raw_msg in self._ws:
            try:
                data = self._normalize(raw_msg)
                if data:
                    await self.emit_data(data)
            except Exception as e:
                logger.warning(f"Failed to process message: {e}")

    def _normalize(self, raw_msg: str | bytes) -> MarketData | None:
        """
        将原始消息转为统一 MarketData

        这里需要实现：
        1. 解析原始消息格式
        2. 映射交易所内部标的名称到统一格式
        3. 构建对应的 MarketData 子类实例
        """
        parsed = json.loads(raw_msg)
        # ... 根据实际消息格式解析 ...
        return TickerData(
            exchange="binance",
            symbol=self._normalize_symbol(parsed["s"]),
            channel=self.channel_id,
            timestamp=parsed["T"],
            received_at=time.time() * 1000,
            last_price=float(parsed["c"]),
            bid_price=float(parsed["b"]),
            ask_price=float(parsed["a"]),
            # ... 其他字段 ...
        )

    def _normalize_symbol(self, raw_symbol: str) -> str:
        """将交易所原始标的格式转为统一格式"""
        # e.g. "BTCUSDT" -> "BTC-USDT"
        ...
```

### 7.3 查询渠道开发模板

```python
# channels/my_query_channel.py

import aiohttp
from channels.base import QueryChannel
from core.models import MarketData, TickerData, OHLCVData

class MyQueryChannel(QueryChannel):
    """我的查询渠道"""

    def __init__(self, channel_id: str, config: dict):
        super().__init__(channel_id, config)
        self._base_url = config["base_url"]
        self._timeout = config.get("timeout", 10)
        self._session: aiohttp.ClientSession | None = None

    def get_supported_exchanges(self) -> list[str]:
        return ["bitget"]

    async def _ensure_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession()
        return self._session

    async def query(
        self,
        exchange: str,
        symbol: str,
        data_type: str,
        params: dict | None = None,
    ) -> MarketData:
        session = await self._ensure_session()

        url = f"{self._base_url}/api/{exchange}/{data_type}"
        query_params = {
            "symbol": self._to_exchange_symbol(exchange, symbol),
            **(params or {}),
        }

        async with session.get(url, params=query_params, timeout=self._timeout) as resp:
            if resp.status != 200:
                raise QueryError(f"HTTP {resp.status}: {await resp.text()}")
            raw = await resp.json()

        return self._normalize(exchange, symbol, data_type, raw)

    def _normalize(self, exchange: str, symbol: str, data_type: str, raw: dict) -> MarketData:
        """将原始响应转为统一模型"""
        if data_type == "ticker":
            return TickerData(
                exchange=exchange,
                symbol=symbol,
                channel=self.channel_id,
                # ... 映射字段 ...
            )
        elif data_type == "ohlcv":
            return OHLCVData(...)
        # ... 其他类型 ...
```

### 7.4 注册新渠道

在 `config/settings.yaml` 中添加：

```yaml
channels:
  my_channel:
    class: "channels.my_realtime_channel.MyRealtimeChannel"
    type: "realtime"
    exchanges:
      - binance
      - okx
    config:
      ws_url: "wss://example.com/ws"
      reconnect_interval: 5
```

无需修改任何现有代码。Engine 启动时会自动根据配置加载并注册渠道。

---

## 8. 错误处理与重连策略

### 8.1 实时渠道重连

```
策略: 指数退避 (Exponential Backoff)

连接失败 → 等待 1s → 重试
再次失败 → 等待 2s → 重试
再次失败 → 等待 4s → 重试
再次失败 → 等待 8s → 重试
...
上限:     → 等待 60s → 重试 (max_reconnect_interval)

连接成功 → 重置退避为 1s
```

### 8.2 查询渠道重试

```
策略: 固定间隔重试

查询失败 → 等待 1s → 重试 (最多 max_retries 次，默认 3)
全部失败 → 返回 error 响应给客户端
```

### 8.3 渠道健康状态

| 状态 | 含义 | 触发条件 |
|------|------|---------|
| `idle` | 初始化完成，未连接 | 渠道创建后 |
| `connecting` | 正在建立连接 | connect() 调用 |
| `connected` | 连接正常 | 连接成功 |
| `disconnected` | 已断开 | 主动断开或连接丢失 |
| `reconnecting` | 正在重连 | 自动重连触发 |
| `error` | 异常状态 | 连续重连失败超过阈值 |

Engine 可以暴露健康状态供监控使用。

---

## 9. 项目依赖

```
# 核心
pyzmq          # ZeroMQ Python 绑定 (支持 asyncio)
msgpack        # 高性能序列化
pyyaml         # YAML 配置解析
aiohttp        # 异步 HTTP 客户端 (查询渠道)
websockets     # WebSocket 客户端 (实时渠道)

# 工具
loguru         # 日志 (可选，替代标准 logging)

# 开发/测试
pytest
pytest-asyncio
```

---

## 10. 开发计划

### Phase 1 — 基础框架（核心骨架）

| 任务 | 说明 |
|------|------|
| 项目初始化 | 目录结构、依赖管理 (pyproject.toml) |
| 数据模型 | `core/models.py` — MarketData 及子类，序列化/反序列化 |
| Channel 基类 | `channels/base.py` — RealtimeChannel, QueryChannel |
| Registry | `core/registry.py` — 渠道注册与查找 |
| 配置加载 | `config/` — YAML 加载、环境变量替换 |

### Phase 2 — 传输层

| 任务 | 说明 |
|------|------|
| ZMQ Publisher | `transport/publisher.py` — PUB socket 实现 |
| ZMQ Query Server | `transport/query_server.py` — ROUTER socket 实现 |
| 客户端示例 | `examples/subscriber.py`, `examples/query_client.py` |

### Phase 3 — 核心引擎

| 任务 | 说明 |
|------|------|
| Engine | `core/engine.py` — 调度器、生命周期管理 |
| DataCache | `core/cache.py` — 内存缓存实现 |
| 渠道工厂 | 根据配置动态实例化渠道 |

### Phase 4 — 首个渠道实现

| 任务 | 说明 |
|------|------|
| 参考实现 | 实现一个真实的 RealtimeChannel + 一个 QueryChannel |
| 集成测试 | 端到端流程验证 |

### Phase 5 — 健壮性

| 任务 | 说明 |
|------|------|
| 重连机制 | 实时渠道指数退避重连 |
| 错误处理 | 查询重试、超时处理 |
| 日志完善 | 结构化日志、关键链路埋点 |
| 监控接口 | 渠道状态查询、基本指标暴露 |

---

## 附录 A：客户端使用示例

### 订阅实时数据

```python
import zmq
import msgpack

ctx = zmq.Context()
sub = ctx.socket(zmq.SUB)
sub.connect("tcp://localhost:5555")

# 订阅 Binance 所有 BTC-USDT 数据
sub.setsockopt(zmq.SUBSCRIBE, b"binance.BTC-USDT")

while True:
    topic, payload = sub.recv_multipart()
    data = msgpack.unpackb(payload, raw=False)
    print(f"[{topic.decode()}] {data}")
```

### 查询数据

```python
import zmq
import msgpack
import uuid

ctx = zmq.Context()
dealer = ctx.socket(zmq.DEALER)
dealer.connect("tcp://localhost:5556")

# 发送查询请求
request_id = str(uuid.uuid4()).encode("utf-8")
payload = msgpack.packb({
    "action": "query",
    "exchange": "bitget",
    "symbol": "BTC-USDT",
    "data_type": "ticker",
})
dealer.send_multipart([b"", request_id, payload])

# 接收响应
_, resp_id, resp_payload = dealer.recv_multipart()
response = msgpack.unpackb(resp_payload, raw=False)
print(f"Response: {response}")
```
