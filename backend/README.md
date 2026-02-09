# Market Aggregator Backend

Phase 1 implementation for the Market Aggregator core skeleton.

## Binance 秒级历史查询（归档优先）

- `BinanceQueryChannel` 已支持 `trades + granularity=1s` 的归档优先查询。
- 默认策略是 `source=auto`：优先读取 `data.binance.vision` 归档，缺失近端区间再走 Binance API 兜底。
- 详细的请求参数模板与返回示例见：`backend/examples/binance_1s_archive_query.md`

## Polymarket 指定话题秒级历史查询（按日）

- 新增 `PolymarketQueryChannel`，当前支持 `data_type=trades`，并输出秒级聚合序列。
- 支持两类历史通道：
  - `source=clob`：从 CLOB `/trades` 倒序翻页回溯（适合近端数据，需 `token_id`；通常还需 `clob_api_key`）。
  - `source=graph`：GraphQL 按时间区间筛选（适合久远历史，需 `graph_url` + `condition_id`）。
  - `source=auto`：自动择优（优先 Graph 历史窗口，其次 CLOB，最后 Data API）。
- 推荐请求参数：
  - `date`（UTC，`YYYY-MM-DD`）或 `start_time/end_time`（Unix 时间戳，秒或毫秒均可）
  - `topic`（slug）/ `token_id` / `condition_id`
  - `outcome` 或 `outcome_index`（指定 YES/NO 等分支）
  - `granularity=1s`，`price_mode=last|vwap`

可参考：`backend/examples/fetch_polymarket_topic_1s_daily.py`
