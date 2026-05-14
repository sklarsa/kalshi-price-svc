import asyncio
import base64
import datetime as dt
import itertools
import json
import logging
import os
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import httpx
import numpy as np
import websockets
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa
from questdb.ingress import Sender

UTC = dt.UTC

KALSHI_WS_PATH = "/trade-api/ws/v2"
DEFAULT_KALSHI_WS_URL = "wss://external-api-ws.kalshi.com/trade-api/ws/v2"
DEFAULT_KALSHI_REST_URL = "https://external-api.kalshi.com/trade-api/v2"
DEFAULT_QDB_CLIENT_CONF = "http::addr=127.0.0.1:9000;"
DEFAULT_QDB_HTTP_URL = "http://127.0.0.1:9000"

MARKETS_TABLE = "kalshi_markets"
ORDERBOOK_TABLE = "kalshi_orderbooks"
ORDERBOOK_DELTAS_TABLE = "kalshi_orderbook_deltas"
TRADES_TABLE = "kalshi_trades"

logger = logging.getLogger("kalshi_ingestor")


@dataclass(slots=True)
class KalshiConfig:
    api_key_id: str
    private_key_path: Path
    rest_url: str = DEFAULT_KALSHI_REST_URL
    ws_url: str = DEFAULT_KALSHI_WS_URL


@dataclass(slots=True)
class IngestionConfig:
    qdb_client_conf: str = DEFAULT_QDB_CLIENT_CONF
    qdb_http_url: str = DEFAULT_QDB_HTTP_URL
    market_status: str = "open"
    market_page_limit: int = 1000
    max_markets: int | None = None
    market_refresh_interval_seconds: float = 300.0
    flush_interval_seconds: float = 1.0
    reconnect_delay_seconds: float = 5.0
    orderbook_batch_size: int = 100
    http_timeout_seconds: float = 10.0
    http_max_retries: int = 5


def read_text_secret(secret_path: str) -> str:
    return Path(secret_path).expanduser().read_text(encoding="utf-8").strip()


def read_env_int(env_name: str, default: int) -> int:
    value = os.environ.get(env_name)
    return int(value) if value else default


def read_env_float(env_name: str, default: float) -> float:
    value = os.environ.get(env_name)
    return float(value) if value else default


def read_env_optional_int(env_name: str) -> int | None:
    value = os.environ.get(env_name)
    return int(value) if value else None


def derive_qdb_http_url(client_conf: str) -> str:
    scheme = "http"
    address = "127.0.0.1:9000"

    for part in client_conf.split(";"):
        if not part:
            continue
        if "::" in part:
            maybe_scheme, remainder = part.split("::", 1)
            if maybe_scheme in {"http", "https"}:
                scheme = maybe_scheme
            part = remainder
        if part.startswith("addr="):
            address = part.removeprefix("addr=")

    return f"{scheme}://{address}"


def load_api_key_id_from_env() -> str | None:
    api_key_id = os.environ.get("KALSHI_API_KEY_ID")
    if api_key_id:
        return api_key_id

    api_key_id_path = os.environ.get("KALSHI_API_KEY_ID_PATH")
    if api_key_id_path:
        return read_text_secret(api_key_id_path)

    return None


def load_kalshi_config_from_env() -> KalshiConfig:
    api_key_id = load_api_key_id_from_env()
    private_key_path = os.environ.get("KALSHI_PRIVATE_KEY_PATH")
    rest_url = os.environ.get("KALSHI_REST_URL", DEFAULT_KALSHI_REST_URL)
    ws_url = os.environ.get("KALSHI_WS_URL", DEFAULT_KALSHI_WS_URL)

    missing = [
        env_name
        for env_name, value in (
            ("KALSHI_API_KEY_ID or KALSHI_API_KEY_ID_PATH", api_key_id),
            ("KALSHI_PRIVATE_KEY_PATH", private_key_path),
        )
        if not value
    ]
    if missing:
        missing_env_vars = ", ".join(missing)
        raise ValueError(f"Missing required environment variables: {missing_env_vars}")

    return KalshiConfig(
        api_key_id=api_key_id,
        private_key_path=Path(private_key_path).expanduser(),
        rest_url=rest_url,
        ws_url=ws_url,
    )


def load_ingestion_config_from_env() -> IngestionConfig:
    qdb_client_conf = os.environ.get(
        "QDB_CLIENT_CONF",
        os.environ.get("QUESTDB_CLIENT_CONF", DEFAULT_QDB_CLIENT_CONF),
    )
    return IngestionConfig(
        qdb_client_conf=qdb_client_conf,
        qdb_http_url=os.environ.get(
            "QDB_HTTP_URL",
            derive_qdb_http_url(qdb_client_conf),
        ),
        market_status=os.environ.get("KALSHI_MARKET_STATUS", "open"),
        market_page_limit=max(1, read_env_int("KALSHI_MARKET_PAGE_LIMIT", 1000)),
        max_markets=read_env_optional_int("KALSHI_MAX_MARKETS"),
        market_refresh_interval_seconds=read_env_float(
            "KALSHI_MARKET_REFRESH_INTERVAL_SECONDS",
            300.0,
        ),
        flush_interval_seconds=max(
            0.1,
            read_env_float("KALSHI_FLUSH_INTERVAL_SECONDS", 1.0),
        ),
        reconnect_delay_seconds=max(
            1.0,
            read_env_float("KALSHI_RECONNECT_DELAY_SECONDS", 5.0),
        ),
        orderbook_batch_size=max(1, read_env_int("KALSHI_ORDERBOOK_BATCH_SIZE", 100)),
        http_timeout_seconds=read_env_float("KALSHI_HTTP_TIMEOUT_SECONDS", 10.0),
        http_max_retries=max(1, read_env_int("KALSHI_HTTP_MAX_RETRIES", 5)),
    )


def load_private_key(private_key_path: Path) -> rsa.RSAPrivateKey:
    return serialization.load_pem_private_key(
        private_key_path.read_bytes(),
        password=None,
    )


def sign_pss_text(private_key: rsa.RSAPrivateKey, text: str) -> str:
    signature = private_key.sign(
        text.encode("utf-8"),
        padding.PSS(
            mgf=padding.MGF1(hashes.SHA256()),
            salt_length=padding.PSS.DIGEST_LENGTH,
        ),
        hashes.SHA256(),
    )
    return base64.b64encode(signature).decode("utf-8")


def build_signed_headers(
    api_key_id: str,
    private_key: rsa.RSAPrivateKey,
    *,
    method: str,
    path: str,
) -> dict[str, str]:
    timestamp_ms = str(time.time_ns() // 1_000_000)
    path_without_query = path.split("?", 1)[0]
    message_to_sign = f"{timestamp_ms}{method.upper()}{path_without_query}"
    signature = sign_pss_text(private_key, message_to_sign)
    return {
        "KALSHI-ACCESS-KEY": api_key_id,
        "KALSHI-ACCESS-SIGNATURE": signature,
        "KALSHI-ACCESS-TIMESTAMP": timestamp_ms,
    }


@asynccontextmanager
async def open_kalshi_websocket(
    config: KalshiConfig,
) -> AsyncIterator[websockets.ClientConnection]:
    private_key = load_private_key(config.private_key_path)
    ws_path = urlsplit(config.ws_url).path or KALSHI_WS_PATH
    headers = build_signed_headers(
        config.api_key_id,
        private_key,
        method="GET",
        path=ws_path,
    )

    async with websockets.connect(
        config.ws_url,
        additional_headers=headers,
        ping_interval=20,
        ping_timeout=20,
        open_timeout=10,
        close_timeout=10,
        max_queue=4096,
    ) as websocket:
        yield websocket


class KalshiHttpClient:
    def __init__(
        self,
        config: KalshiConfig,
        ingestion: IngestionConfig,
        private_key: rsa.RSAPrivateKey,
    ) -> None:
        self.config = config
        self.ingestion = ingestion
        self.private_key = private_key
        self.client = httpx.AsyncClient(
            base_url=config.rest_url,
            timeout=ingestion.http_timeout_seconds,
        )

    async def close(self) -> None:
        await self.client.aclose()

    def _path_for(self, path: str) -> str:
        joined_url = str(self.client.base_url.join(path))
        return urlsplit(joined_url).path

    async def get_json(
        self,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        authenticated: bool = False,
    ) -> dict[str, Any]:
        signed_path = self._path_for(path)

        for attempt in range(1, self.ingestion.http_max_retries + 1):
            headers: dict[str, str] = {}
            if authenticated:
                headers = build_signed_headers(
                    self.config.api_key_id,
                    self.private_key,
                    method="GET",
                    path=signed_path,
                )

            response = await self.client.get(path, params=params, headers=headers)

            if response.status_code in (429, 500, 502, 503, 504):
                if attempt == self.ingestion.http_max_retries:
                    response.raise_for_status()
                await asyncio.sleep(min(2 ** (attempt - 1), 30))
                continue

            response.raise_for_status()
            return response.json()

        raise RuntimeError(f"Failed to fetch {path}")

    async def fetch_markets(self, *, status: str) -> list[dict[str, Any]]:
        markets: list[dict[str, Any]] = []
        cursor: str | None = None

        while True:
            params: dict[str, Any] = {"limit": self.ingestion.market_page_limit}
            if status:
                params["status"] = status
            if cursor:
                params["cursor"] = cursor

            payload = await self.get_json("/markets", params=params, authenticated=False)
            markets.extend(payload.get("markets", []))

            if self.ingestion.max_markets is not None:
                markets = markets[: self.ingestion.max_markets]
                if len(markets) >= self.ingestion.max_markets:
                    return markets

            cursor = payload.get("cursor")
            if not cursor:
                return markets


class QuestDBWriter:
    def __init__(self, client_conf: str) -> None:
        self.client_conf = client_conf
        self._sender_context = None
        self.sender = None

    def __enter__(self) -> QuestDBWriter:
        self._sender_context = Sender.from_conf(self.client_conf)
        self.sender = self._sender_context.__enter__()
        return self

    def __exit__(self, exc_type, exc, exc_tb) -> None:
        if self.sender is not None:
            self.sender.flush()
        if self._sender_context is not None:
            self._sender_context.__exit__(exc_type, exc, exc_tb)

    def flush(self) -> None:
        if self.sender is not None:
            self.sender.flush()

    def write_market(self, market: dict[str, Any]) -> None:
        ingest_ts = utc_now()
        event_ts = parse_iso_datetime(market.get("updated_time")) or ingest_ts
        self.sender.row(
            MARKETS_TABLE,
            symbols=symbols_dict(
                market_ticker=market.get("ticker"),
                event_ticker=market.get("event_ticker"),
                status=market.get("status"),
                market_type=market.get("market_type"),
                strike_type=market.get("strike_type"),
                response_price_units=market.get("response_price_units"),
            ),
            columns=columns_dict(
                ingest_ts=ingest_ts,
                title=market.get("title"),
                subtitle=market.get("subtitle"),
                yes_sub_title=market.get("yes_sub_title"),
                no_sub_title=market.get("no_sub_title"),
                can_close_early=market.get("can_close_early"),
                fractional_trading_enabled=market.get("fractional_trading_enabled"),
                last_price_dollars=to_float(market.get("last_price_dollars")),
                yes_bid_dollars=to_float(market.get("yes_bid_dollars")),
                yes_ask_dollars=to_float(market.get("yes_ask_dollars")),
                no_bid_dollars=to_float(market.get("no_bid_dollars")),
                no_ask_dollars=to_float(market.get("no_ask_dollars")),
                volume_fp=to_float(market.get("volume_fp")),
                volume_24h_fp=to_float(market.get("volume_24h_fp")),
                open_interest_fp=to_float(market.get("open_interest_fp")),
                liquidity_dollars=to_float(market.get("liquidity_dollars")),
                notional_value_dollars=to_float(market.get("notional_value_dollars")),
                floor_strike=to_float(market.get("floor_strike")),
                cap_strike=to_float(market.get("cap_strike")),
                settlement_timer_seconds=to_int(market.get("settlement_timer_seconds")),
                result=market.get("result"),
                rules_primary=market.get("rules_primary"),
                rules_secondary=market.get("rules_secondary"),
                created_time=parse_iso_datetime(market.get("created_time")),
                open_time=parse_iso_datetime(market.get("open_time")),
                close_time=parse_iso_datetime(market.get("close_time")),
                expiration_time=parse_iso_datetime(market.get("expiration_time")),
                latest_expiration_time=parse_iso_datetime(market.get("latest_expiration_time")),
                expected_expiration_time=parse_iso_datetime(market.get("expected_expiration_time")),
                custom_strike_json=to_json_text(market.get("custom_strike")),
                price_ranges_json=to_json_text(market.get("price_ranges")),
            ),
            at=event_ts,
        )

    def write_orderbook_snapshot(
        self,
        *,
        sid: int | None,
        seq: int | None,
        message: dict[str, Any],
        event_ts: dt.datetime,
        ingest_ts: dt.datetime,
    ) -> None:
        self.sender.row(
            ORDERBOOK_TABLE,
            symbols=symbols_dict(
                market_ticker=message.get("market_ticker"),
                market_id=message.get("market_id"),
            ),
            columns=columns_dict(
                ingest_ts=ingest_ts,
                yes_bids=levels_to_array(message.get("yes_dollars_fp")),
                no_bids=levels_to_array(message.get("no_dollars_fp")),
                sid=sid,
                seq=seq,
            ),
            at=event_ts,
        )

    def write_orderbook_delta(
        self,
        *,
        sid: int | None,
        seq: int | None,
        message: dict[str, Any],
        ingest_ts: dt.datetime,
    ) -> None:
        event_ts = datetime_from_millis(message.get("ts_ms")) or ingest_ts
        self.sender.row(
            ORDERBOOK_DELTAS_TABLE,
            symbols=symbols_dict(
                market_ticker=message.get("market_ticker"),
                market_id=message.get("market_id"),
                side=message.get("side"),
            ),
            columns=columns_dict(
                ingest_ts=ingest_ts,
                price_dollars=to_float(message.get("price_dollars")),
                delta_fp=to_float(message.get("delta_fp")),
                sid=sid,
                seq=seq,
            ),
            at=event_ts,
        )

    def write_trade(
        self,
        *,
        sid: int | None,
        message: dict[str, Any],
        ingest_ts: dt.datetime,
    ) -> None:
        event_ts = datetime_from_millis(message.get("ts_ms")) or ingest_ts
        self.sender.row(
            TRADES_TABLE,
            symbols=symbols_dict(
                market_ticker=message.get("market_ticker"),
                taker_side=message.get("taker_side"),
            ),
            columns=columns_dict(
                ingest_ts=ingest_ts,
                trade_id=message.get("trade_id"),
                yes_price_dollars=to_float(message.get("yes_price_dollars")),
                no_price_dollars=to_float(message.get("no_price_dollars")),
                count_fp=to_float(message.get("count_fp")),
                sid=sid,
            ),
            at=event_ts,
        )


SCHEMA_STATEMENTS = (
    f"""
    CREATE TABLE IF NOT EXISTS {MARKETS_TABLE} (
        event_ts TIMESTAMP,
        ingest_ts TIMESTAMP,
        market_ticker SYMBOL,
        event_ticker SYMBOL,
        status SYMBOL,
        market_type SYMBOL,
        strike_type SYMBOL,
        response_price_units SYMBOL,
        title VARCHAR,
        subtitle VARCHAR,
        yes_sub_title VARCHAR,
        no_sub_title VARCHAR,
        can_close_early BOOLEAN,
        fractional_trading_enabled BOOLEAN,
        last_price_dollars DOUBLE,
        yes_bid_dollars DOUBLE,
        yes_ask_dollars DOUBLE,
        no_bid_dollars DOUBLE,
        no_ask_dollars DOUBLE,
        volume_fp DOUBLE,
        volume_24h_fp DOUBLE,
        open_interest_fp DOUBLE,
        liquidity_dollars DOUBLE,
        notional_value_dollars DOUBLE,
        floor_strike DOUBLE,
        cap_strike DOUBLE,
        settlement_timer_seconds LONG,
        result VARCHAR,
        rules_primary VARCHAR,
        rules_secondary VARCHAR,
        created_time TIMESTAMP,
        open_time TIMESTAMP,
        close_time TIMESTAMP,
        expiration_time TIMESTAMP,
        latest_expiration_time TIMESTAMP,
        expected_expiration_time TIMESTAMP,
        custom_strike_json VARCHAR,
        price_ranges_json VARCHAR
    ) TIMESTAMP(event_ts) PARTITION BY DAY WAL
    """,
    f"""
    CREATE TABLE IF NOT EXISTS {ORDERBOOK_TABLE} (
        event_ts TIMESTAMP,
        ingest_ts TIMESTAMP,
        market_ticker SYMBOL,
        market_id SYMBOL,
        yes_bids DOUBLE[][],
        no_bids DOUBLE[][],
        sid LONG,
        seq LONG
    ) TIMESTAMP(event_ts) PARTITION BY DAY WAL
    """,
    f"""
    CREATE TABLE IF NOT EXISTS {ORDERBOOK_DELTAS_TABLE} (
        event_ts TIMESTAMP,
        ingest_ts TIMESTAMP,
        market_ticker SYMBOL,
        market_id SYMBOL,
        side SYMBOL,
        price_dollars DOUBLE,
        delta_fp DOUBLE,
        sid LONG,
        seq LONG
    ) TIMESTAMP(event_ts) PARTITION BY DAY WAL
    """,
    f"""
    CREATE TABLE IF NOT EXISTS {TRADES_TABLE} (
        event_ts TIMESTAMP,
        ingest_ts TIMESTAMP,
        market_ticker SYMBOL,
        taker_side SYMBOL,
        trade_id VARCHAR,
        yes_price_dollars DOUBLE,
        no_price_dollars DOUBLE,
        count_fp DOUBLE,
        sid LONG
    ) TIMESTAMP(event_ts) PARTITION BY DAY WAL
    """,
)


async def questdb_exec(
    client: httpx.AsyncClient,
    *,
    query: str,
) -> dict[str, Any]:
    response = await client.get("/exec", params={"query": query})
    response.raise_for_status()
    payload = response.json()
    if "error" in payload:
        raise RuntimeError(f"QuestDB query failed: {payload['error']}")
    return payload


async def ensure_questdb_schema(ingestion: IngestionConfig) -> None:
    async with httpx.AsyncClient(
        base_url=ingestion.qdb_http_url,
        timeout=ingestion.http_timeout_seconds,
    ) as client:
        for statement in SCHEMA_STATEMENTS:
            await questdb_exec(client, query=" ".join(statement.split()))

        for table_name in (
            MARKETS_TABLE,
            ORDERBOOK_TABLE,
            ORDERBOOK_DELTAS_TABLE,
            TRADES_TABLE,
        ):
            payload = await questdb_exec(
                client,
                query=(
                    f"select \"column\" from table_columns('{table_name}') where designated = true"
                ),
            )
            dataset = payload.get("dataset", [])
            designated_column = dataset[0][0] if dataset else None
            if designated_column != "event_ts":
                raise RuntimeError(
                    f"QuestDB table {table_name} must use event_ts as the designated "
                    f"timestamp, found {designated_column!r}"
                )


def utc_now() -> dt.datetime:
    return dt.datetime.now(tz=UTC)


def parse_iso_datetime(value: Any) -> dt.datetime | None:
    if not value or not isinstance(value, str):
        return None
    return dt.datetime.fromisoformat(value.replace("Z", "+00:00"))


def datetime_from_millis(value: Any) -> dt.datetime | None:
    if value is None:
        return None
    return dt.datetime.fromtimestamp(int(value) / 1000, tz=UTC)


def to_float(value: Any) -> float | None:
    if value in (None, ""):
        return None
    return float(value)


def to_int(value: Any) -> int | None:
    if value in (None, ""):
        return None
    return int(value)


def to_json_text(value: Any) -> str | None:
    if value in (None, "", [], {}):
        return None
    return json.dumps(value, separators=(",", ":"), sort_keys=True)


def symbols_dict(**values: Any) -> dict[str, str]:
    return {key: str(value) for key, value in values.items() if value not in (None, "")}


def columns_dict(**values: Any) -> dict[str, Any]:
    filtered: dict[str, Any] = {}
    for key, value in values.items():
        if value is None:
            continue
        if isinstance(value, str) and value == "":
            continue
        filtered[key] = value
    return filtered


def levels_to_array(levels: Any) -> np.ndarray:
    rows: list[tuple[float, float]] = []
    for level in levels or []:
        if not isinstance(level, (list, tuple)) or len(level) < 2:
            continue
        price = to_float(level[0])
        quantity = to_float(level[1])
        if price is None or quantity is None:
            continue
        rows.append((price, quantity))

    if not rows:
        return np.empty((0, 2), dtype=np.float64)
    return np.array(rows, dtype=np.float64)


def chunked(values: list[str], size: int) -> list[list[str]]:
    return [values[index : index + size] for index in range(0, len(values), size)]


async def send_command(
    websocket: websockets.ClientConnection,
    payload: dict[str, Any],
    *,
    send_lock: asyncio.Lock,
) -> None:
    async with send_lock:
        await websocket.send(json.dumps(payload))


async def subscribe(
    websocket: websockets.ClientConnection,
    *,
    channels: list[str],
    send_lock: asyncio.Lock,
    message_id: int,
    market_tickers: list[str] | None = None,
) -> None:
    params: dict[str, Any] = {"channels": channels}
    if market_tickers:
        params["market_tickers"] = market_tickers

    await send_command(
        websocket,
        {
            "id": message_id,
            "cmd": "subscribe",
            "params": params,
        },
        send_lock=send_lock,
    )


async def subscribe_orderbooks(
    websocket: websockets.ClientConnection,
    *,
    tickers: list[str],
    batch_size: int,
    send_lock: asyncio.Lock,
    message_ids: itertools.count,
) -> None:
    for batch in chunked(tickers, batch_size):
        await subscribe(
            websocket,
            channels=["orderbook_delta"],
            market_tickers=batch,
            send_lock=send_lock,
            message_id=next(message_ids),
        )


def write_market_updates(
    writer: QuestDBWriter,
    markets: list[dict[str, Any]],
    known_versions: dict[str, str | None],
) -> list[str]:
    new_market_tickers: list[str] = []

    for market in markets:
        market_ticker = market.get("ticker")
        if not market_ticker:
            continue

        is_new_market = market_ticker not in known_versions
        updated_time = market.get("updated_time")
        previous_updated_time = known_versions.get(market_ticker)

        if is_new_market:
            new_market_tickers.append(market_ticker)

        if previous_updated_time == updated_time:
            continue

        writer.write_market(market)
        known_versions[market_ticker] = updated_time

    return new_market_tickers


async def refresh_markets_loop(
    websocket: websockets.ClientConnection,
    *,
    http_client: KalshiHttpClient,
    writer: QuestDBWriter,
    ingestion: IngestionConfig,
    known_versions: dict[str, str | None],
    subscribed_tickers: set[str],
    send_lock: asyncio.Lock,
    message_ids: itertools.count,
) -> None:
    while True:
        await asyncio.sleep(ingestion.market_refresh_interval_seconds)
        markets = await http_client.fetch_markets(status=ingestion.market_status)
        new_market_tickers = write_market_updates(writer, markets, known_versions)
        unsubscribed_tickers = [
            ticker for ticker in new_market_tickers if ticker not in subscribed_tickers
        ]
        if not unsubscribed_tickers:
            continue

        await subscribe_orderbooks(
            websocket,
            tickers=unsubscribed_tickers,
            batch_size=ingestion.orderbook_batch_size,
            send_lock=send_lock,
            message_ids=message_ids,
        )
        subscribed_tickers.update(unsubscribed_tickers)
        logger.info(
            "Subscribed orderbooks for %s new markets",
            len(unsubscribed_tickers),
        )


async def flush_loop(
    writer: QuestDBWriter,
    *,
    flush_interval_seconds: float,
) -> None:
    while True:
        await asyncio.sleep(flush_interval_seconds)
        writer.flush()


async def handle_websocket_messages(
    websocket: websockets.ClientConnection,
    *,
    writer: QuestDBWriter,
) -> None:
    async for raw_message in websocket:
        ingest_ts = utc_now()
        message = json.loads(raw_message)
        message_type = message.get("type")

        if message_type == "subscribed":
            channel = message.get("msg", {}).get("channel")
            sid = message.get("msg", {}).get("sid")
            logger.info("Subscribed to %s sid=%s", channel, sid)
            continue

        if message_type == "ok":
            continue

        if message_type == "error":
            raise RuntimeError(f"Kalshi websocket error: {raw_message}")

        payload = message.get("msg", {})
        sid = message.get("sid")
        seq = message.get("seq")

        if message_type == "trade":
            writer.write_trade(
                sid=sid,
                message=payload,
                ingest_ts=ingest_ts,
            )
        elif message_type == "orderbook_snapshot":
            writer.write_orderbook_snapshot(
                sid=sid,
                seq=seq,
                message=payload,
                event_ts=ingest_ts,
                ingest_ts=ingest_ts,
            )
        elif message_type == "orderbook_delta":
            writer.write_orderbook_delta(
                sid=sid,
                seq=seq,
                message=payload,
                ingest_ts=ingest_ts,
            )


async def run_ingestor_once(
    kalshi_config: KalshiConfig,
    ingestion: IngestionConfig,
) -> None:
    await ensure_questdb_schema(ingestion)
    private_key = load_private_key(kalshi_config.private_key_path)
    http_client = KalshiHttpClient(kalshi_config, ingestion, private_key)

    try:
        with QuestDBWriter(ingestion.qdb_client_conf) as writer:
            initial_markets = await http_client.fetch_markets(status=ingestion.market_status)
            known_market_versions: dict[str, str | None] = {}
            initial_market_tickers = write_market_updates(
                writer,
                initial_markets,
                known_market_versions,
            )
            subscribed_tickers = set(initial_market_tickers)
            writer.flush()

            logger.info(
                "Loaded %s %s markets",
                len(initial_market_tickers),
                ingestion.market_status or "all",
            )

            async with open_kalshi_websocket(kalshi_config) as websocket:
                send_lock = asyncio.Lock()
                message_ids = itertools.count(1)

                await subscribe(
                    websocket,
                    channels=["trade"],
                    send_lock=send_lock,
                    message_id=next(message_ids),
                )
                await subscribe_orderbooks(
                    websocket,
                    tickers=initial_market_tickers,
                    batch_size=ingestion.orderbook_batch_size,
                    send_lock=send_lock,
                    message_ids=message_ids,
                )

                logger.info(
                    "Connected to %s with %s market orderbook subscriptions",
                    kalshi_config.ws_url,
                    len(initial_market_tickers),
                )

                async with asyncio.TaskGroup() as task_group:
                    task_group.create_task(
                        refresh_markets_loop(
                            websocket,
                            http_client=http_client,
                            writer=writer,
                            ingestion=ingestion,
                            known_versions=known_market_versions,
                            subscribed_tickers=subscribed_tickers,
                            send_lock=send_lock,
                            message_ids=message_ids,
                        )
                    )
                    task_group.create_task(
                        flush_loop(
                            writer,
                            flush_interval_seconds=ingestion.flush_interval_seconds,
                        )
                    )
                    task_group.create_task(
                        handle_websocket_messages(
                            websocket,
                            writer=writer,
                        )
                    )
    finally:
        await http_client.close()


async def run_ingestor() -> None:
    kalshi_config = load_kalshi_config_from_env()
    ingestion = load_ingestion_config_from_env()

    while True:
        try:
            await run_ingestor_once(kalshi_config, ingestion)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception(
                "Ingestion loop failed; reconnecting in %.1f seconds",
                ingestion.reconnect_delay_seconds,
            )
            await asyncio.sleep(ingestion.reconnect_delay_seconds)
        else:
            logger.warning(
                "Ingestion loop exited unexpectedly; reconnecting in %.1f seconds",
                ingestion.reconnect_delay_seconds,
            )
            await asyncio.sleep(ingestion.reconnect_delay_seconds)


def main() -> None:
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    asyncio.run(run_ingestor())


if __name__ == "__main__":
    main()
