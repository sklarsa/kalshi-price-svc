# Kalshi QuestDB Ingestor

Long-running service that ingests Kalshi market data into QuestDB.

It currently writes four append-only tables:

- `kalshi_markets`: market metadata and market-level pricing fields from the REST market catalog
- `kalshi_orderbooks`: one `orderbook_snapshot` row per subscribed market per websocket subscription session
- `kalshi_orderbook_deltas`: incremental orderbook updates from `orderbook_delta`
- `kalshi_trades`: public trade prints from the websocket `trade` channel

Each table uses `event_ts` as the designated QuestDB timestamp and stores a separate `ingest_ts` for when this service processed the row.

## Development

Install dependencies:

```bash
uv sync --dev
```

Lint and format:

```bash
uv run ruff check .
uv run ruff format .
```

Run locally:

```bash
KALSHI_API_KEY_ID_PATH="$HOME/.config/kalshi/api_key_id" \
KALSHI_PRIVATE_KEY_PATH="$HOME/.config/kalshi/private_key.pem" \
QDB_CLIENT_CONF="http::addr=127.0.0.1:9000;" \
uv run python main.py
```

## Configuration

Required:

- `KALSHI_API_KEY_ID` or `KALSHI_API_KEY_ID_PATH`: Kalshi API key ID or a file containing it
- `KALSHI_PRIVATE_KEY_PATH`: path to the Kalshi private key PEM

Common optional settings:

- `QDB_CLIENT_CONF`: QuestDB ILP client config string. Default: `http::addr=127.0.0.1:9000;`
- `QDB_HTTP_URL`: QuestDB HTTP endpoint used for schema management and validation. Default: derived from `QDB_CLIENT_CONF`
- `KALSHI_REST_URL`: REST API base URL. Default: `https://external-api.kalshi.com/trade-api/v2`
- `KALSHI_WS_URL`: websocket URL. Default: `wss://external-api-ws.kalshi.com/trade-api/ws/v2`
- `KALSHI_MARKET_STATUS`: market status filter for the REST catalog. Default: `open`
- `KALSHI_MARKET_PAGE_LIMIT`: REST page size. Default: `1000`
- `KALSHI_MAX_MARKETS`: optional cap used to limit subscriptions for testing or staged rollouts
- `KALSHI_ORDERBOOK_BATCH_SIZE`: number of market tickers per `orderbook_delta` subscribe command. Default: `100`
- `KALSHI_MARKET_REFRESH_INTERVAL_SECONDS`: refresh interval for discovering newly opened markets. Default: `300`
- `KALSHI_FLUSH_INTERVAL_SECONDS`: QuestDB flush interval. Default: `1`
- `KALSHI_RECONNECT_DELAY_SECONDS`: reconnect delay after an ingestion failure. Default: `5`
- `KALSHI_HTTP_TIMEOUT_SECONDS`: REST timeout in seconds. Default: `10`
- `KALSHI_HTTP_MAX_RETRIES`: retry count for retryable REST failures. Default: `5`
- `LOG_LEVEL`: Python log level. Default: `INFO`

## Docker

Build the image:

```bash
docker build -t kalshi-questdb:latest .
```

Build and push from GitHub Actions:

- Run the manual `docker-build` workflow from the Actions tab.
- It publishes `ghcr.io/<owner>/kalshi-price-svc:<short-sha>` to GitHub Container Registry.

Run it against QuestDB on the same Docker network:

```bash
docker run -d \
  --name kalshi-questdb \
  --restart unless-stopped \
  --network my-stack \
  -e QDB_CLIENT_CONF="http::addr=questdb:9000;" \
  -e KALSHI_API_KEY_ID_PATH=/run/secrets/kalshi_api_key_id \
  -e KALSHI_PRIVATE_KEY_PATH=/run/secrets/kalshi_private_key.pem \
  -v "$HOME/.config/kalshi/api_key_id:/run/secrets/kalshi_api_key_id:ro" \
  -v "$HOME/.config/kalshi/private_key.pem:/run/secrets/kalshi_private_key.pem:ro" \
  kalshi-questdb:latest
```

If QuestDB is running on the Docker host instead of the same network:

- macOS / Windows: use `QDB_CLIENT_CONF="http::addr=host.docker.internal:9000;"`
- Linux: add `--add-host=host.docker.internal:host-gateway` and use the same host name

## Deployment Notes

- Run a single active replica per ingestion target unless you intentionally want duplicate rows. This service is append-only and does not deduplicate writes across replicas.
- Mount Kalshi credentials as read-only files. Avoid baking secrets into images or passing the private key inline as an environment variable.
- Start with `KALSHI_MAX_MARKETS` in staging, confirm QuestDB write throughput, then remove the cap for full-market ingestion.
- `kalshi_orderbooks` stores full snapshots as `DOUBLE[][]` arrays of `[price, size]`. `kalshi_orderbook_deltas` stores individual level updates.
- Kalshi does not include a source timestamp on `orderbook_snapshot` messages, so `kalshi_orderbooks.event_ts` falls back to the service receive time for snapshots only.
- The service reconnects after websocket or network failures, but the surrounding platform should still use a restart policy such as `unless-stopped` or an orchestrator equivalent.
