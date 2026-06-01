#!/usr/bin/env python3
"""
Kurulum:
pip install fastapi uvicorn websockets aiohttp python-dotenv pydantic

Çalıştırma:
python live_binance_dashboard_bot.py

Dashboard:
http://127.0.0.1:8000

Canlı emir açması için .env.live içinde:
LIVE_TRADING=true
I_UNDERSTAND_THIS_USES_REAL_MONEY=true

Bu bot stop loss kullanmaz.
Zarar olursa manuel close butonuyla kullanıcı kapatır.
Pozisyon açılınca Binance tarafına %3.5 TP emri girer.
"""

import asyncio
import json
import logging
import sqlite3
import time
import uuid
import os
from pathlib import Path
from datetime import datetime, timedelta, timezone
from dataclasses import dataclass, field, asdict
from typing import Dict, List, Optional, Tuple, Any
from enum import Enum
from collections import defaultdict
import hashlib
import hmac
from urllib.parse import urlencode
import traceback

import aiohttp
import websockets
from fastapi import FastAPI, WebSocket, HTTPException
from fastapi.responses import HTMLResponse
from pydantic import BaseModel
import uvicorn
from dotenv import load_dotenv

# ============================================================================
# CONFIG
# ============================================================================

class TradeSide(Enum):
    LONG = "BUY"
    SHORT = "SELL"

class OrderStatus(Enum):
    NEW = "NEW"
    PARTIALLY_FILLED = "PARTIALLY_FILLED"
    FILLED = "FILLED"
    CANCELED = "CANCELED"
    REJECTED = "REJECTED"
    EXPIRED = "EXPIRED"

class BotStatus(Enum):
    IDLE = "IDLE"
    SCANNING = "SCANNING"
    POSITION_OPENING = "POSITION_OPENING"
    POSITION_OPEN = "POSITION_OPEN"
    WAITING_REENTER = "WAITING_REENTER"
    PAUSED = "PAUSED"
    KILL_SWITCH_ACTIVE = "KILL_SWITCH_ACTIVE"
    HALTED_CONFIRMATION_REQUIRED = "HALTED_CONFIRMATION_REQUIRED"
    ERROR = "ERROR"
    BINANCE_CONNECTION_ERROR = "BINANCE_CONNECTION_ERROR"
    DNS_ERROR = "DNS_ERROR"
    CONNECTING = "CONNECTING"

@dataclass
class Config:
    BINANCE_API_KEY: str
    BINANCE_API_SECRET: str
    LIVE_TRADING: bool
    I_UNDERSTAND_THIS_USES_REAL_MONEY: bool
    HOST: str
    PORT: int
    MARGIN_TYPE: str
    POSITION_MODE: str
    LEVERAGE: int
    MAX_LEVERAGE_ALLOWED: int
    MARGIN_BALANCE_PCT: float
    MAX_OPEN_POSITIONS: int
    TAKE_PROFIT_PCT: float
    TP_ORDER_TYPE: str
    TP_WORKING_TYPE: str
    INTERVAL: str
    KLINE_LIMIT: int
    TOP_VOLUME_SYMBOLS: int
    SHOW_TOP_N: int
    MIN_SCORE_TO_TRADE: float
    MAX_SPREAD_PCT: float
    MAX_FUNDING_RATE_PCT: float
    MIN_ATR_PCT: float
    MAX_ATR_PCT: float
    SWEET_ATR_MIN_PCT: float
    SWEET_ATR_MAX_PCT: float
    MIN_VOLUME_RATIO: float
    BTC_BIAS_SYMBOL: str
    USE_BTC_BIAS_SCORE: bool
    MAX_ENTRY_DRIFT_PCT: float
    REENTER_DELAY_SECONDS: int
    SCAN_SECONDS: int
    REQUEST_TIMEOUT: int
    SCAN_WORKERS: int
    ENABLE_KILL_SWITCH: bool
    KILL_SWITCH_FILE: str
    EXCLUDED_BASES: List[str]
    EXCLUDED_SYMBOLS: List[str]

def load_config() -> Config:
    """Load or create .env.live configuration."""
    env_file = Path(".env.live")
    
    if not env_file.exists():
        default_env = """BINANCE_API_KEY=
BINANCE_API_SECRET=

LIVE_TRADING=false
I_UNDERSTAND_THIS_USES_REAL_MONEY=false

HOST=127.0.0.1
PORT=8000

MARGIN_TYPE=ISOLATED
POSITION_MODE=ONE_WAY

LEVERAGE=10
MAX_LEVERAGE_ALLOWED=20
MARGIN_BALANCE_PCT=70
MAX_OPEN_POSITIONS=1

TAKE_PROFIT_PCT=3.5
TP_ORDER_TYPE=TAKE_PROFIT_MARKET
TP_WORKING_TYPE=MARK_PRICE

INTERVAL=15m
KLINE_LIMIT=220
TOP_VOLUME_SYMBOLS=80
SHOW_TOP_N=10
MIN_SCORE_TO_TRADE=84

MAX_SPREAD_PCT=0.08
MAX_FUNDING_RATE_PCT=0.08
MIN_ATR_PCT=0.12
MAX_ATR_PCT=2.80
SWEET_ATR_MIN_PCT=0.30
SWEET_ATR_MAX_PCT=1.25
MIN_VOLUME_RATIO=0.70

BTC_BIAS_SYMBOL=BTCUSDT
USE_BTC_BIAS_SCORE=true

MAX_ENTRY_DRIFT_PCT=0.20

REENTER_DELAY_SECONDS=3
SCAN_SECONDS=5
REQUEST_TIMEOUT=12
SCAN_WORKERS=12

ENABLE_KILL_SWITCH=true
KILL_SWITCH_FILE=KILL_SWITCH_ON.txt

EXCLUDED_BASES=USDC,FDUSD,TUSD,USDP,DAI,EUR,TRY,BRL,UP,DOWN,BULL,BEAR,1000SATS
EXCLUDED_SYMBOLS=
"""
        env_file.write_text(default_env)
        print(f"Created {env_file} - Please configure API keys and restart")
    
    load_dotenv(env_file)
    
    excluded_bases = os.getenv("EXCLUDED_BASES", "").split(",")
    excluded_symbols = os.getenv("EXCLUDED_SYMBOLS", "").split(",")
    
    return Config(
        BINANCE_API_KEY=os.getenv("BINANCE_API_KEY", ""),
        BINANCE_API_SECRET=os.getenv("BINANCE_API_SECRET", ""),
        LIVE_TRADING=os.getenv("LIVE_TRADING", "false").lower() == "true",
        I_UNDERSTAND_THIS_USES_REAL_MONEY=os.getenv("I_UNDERSTAND_THIS_USES_REAL_MONEY", "false").lower() == "true",
        HOST=os.getenv("HOST", "127.0.0.1"),
        PORT=int(os.getenv("PORT", "8000")),
        MARGIN_TYPE=os.getenv("MARGIN_TYPE", "ISOLATED"),
        POSITION_MODE=os.getenv("POSITION_MODE", "ONE_WAY"),
        LEVERAGE=int(os.getenv("LEVERAGE", "10")),
        MAX_LEVERAGE_ALLOWED=int(os.getenv("MAX_LEVERAGE_ALLOWED", "20")),
        MARGIN_BALANCE_PCT=float(os.getenv("MARGIN_BALANCE_PCT", "70")) / 100,
        MAX_OPEN_POSITIONS=int(os.getenv("MAX_OPEN_POSITIONS", "1")),
        TAKE_PROFIT_PCT=float(os.getenv("TAKE_PROFIT_PCT", "3.5")),
        TP_ORDER_TYPE=os.getenv("TP_ORDER_TYPE", "TAKE_PROFIT_MARKET"),
        TP_WORKING_TYPE=os.getenv("TP_WORKING_TYPE", "MARK_PRICE"),
        INTERVAL=os.getenv("INTERVAL", "15m"),
        KLINE_LIMIT=int(os.getenv("KLINE_LIMIT", "220")),
        TOP_VOLUME_SYMBOLS=int(os.getenv("TOP_VOLUME_SYMBOLS", "80")),
        SHOW_TOP_N=int(os.getenv("SHOW_TOP_N", "10")),
        MIN_SCORE_TO_TRADE=float(os.getenv("MIN_SCORE_TO_TRADE", "84")),
        MAX_SPREAD_PCT=float(os.getenv("MAX_SPREAD_PCT", "0.08")) / 100,
        MAX_FUNDING_RATE_PCT=float(os.getenv("MAX_FUNDING_RATE_PCT", "0.08")) / 100,
        MIN_ATR_PCT=float(os.getenv("MIN_ATR_PCT", "0.12")) / 100,
        MAX_ATR_PCT=float(os.getenv("MAX_ATR_PCT", "2.80")) / 100,
        SWEET_ATR_MIN_PCT=float(os.getenv("SWEET_ATR_MIN_PCT", "0.30")) / 100,
        SWEET_ATR_MAX_PCT=float(os.getenv("SWEET_ATR_MAX_PCT", "1.25")) / 100,
        MIN_VOLUME_RATIO=float(os.getenv("MIN_VOLUME_RATIO", "0.70")),
        BTC_BIAS_SYMBOL=os.getenv("BTC_BIAS_SYMBOL", "BTCUSDT"),
        USE_BTC_BIAS_SCORE=os.getenv("USE_BTC_BIAS_SCORE", "true").lower() == "true",
        MAX_ENTRY_DRIFT_PCT=float(os.getenv("MAX_ENTRY_DRIFT_PCT", "0.20")) / 100,
        REENTER_DELAY_SECONDS=int(os.getenv("REENTER_DELAY_SECONDS", "3")),
        SCAN_SECONDS=int(os.getenv("SCAN_SECONDS", "5")),
        REQUEST_TIMEOUT=int(os.getenv("REQUEST_TIMEOUT", "12")),
        SCAN_WORKERS=int(os.getenv("SCAN_WORKERS", "12")),
        ENABLE_KILL_SWITCH=os.getenv("ENABLE_KILL_SWITCH", "true").lower() == "true",
        KILL_SWITCH_FILE=os.getenv("KILL_SWITCH_FILE", "KILL_SWITCH_ON.txt"),
        EXCLUDED_BASES=[b.strip() for b in excluded_bases if b.strip()],
        EXCLUDED_SYMBOLS=[s.strip() for s in excluded_symbols if s.strip()],
    )

# ============================================================================
# LOGGING
# ============================================================================

def setup_logging():
    """Setup logging to files and console."""
    log_format = "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
    
    main_logger = logging.getLogger("bot")
    main_logger.setLevel(logging.DEBUG)
    
    fh_main = logging.FileHandler("live_bot.log")
    fh_main.setLevel(logging.DEBUG)
    fh_main.setFormatter(logging.Formatter(log_format))
    main_logger.addHandler(fh_main)
    
    fh_errors = logging.FileHandler("live_bot_errors.log")
    fh_errors.setLevel(logging.ERROR)
    fh_errors.setFormatter(logging.Formatter(log_format))
    main_logger.addHandler(fh_errors)
    
    fh_orders = logging.FileHandler("live_bot_orders.log")
    fh_orders.setLevel(logging.INFO)
    fh_orders.setFormatter(logging.Formatter(log_format))
    main_logger.addHandler(fh_orders)
    
    fh_trades = logging.FileHandler("live_bot_trades.log")
    fh_trades.setLevel(logging.INFO)
    fh_trades.setFormatter(logging.Formatter(log_format))
    main_logger.addHandler(fh_trades)
    
    ch = logging.StreamHandler()
    ch.setLevel(logging.INFO)
    ch.setFormatter(logging.Formatter(log_format))
    main_logger.addHandler(ch)
    
    return main_logger

logger = setup_logging()

# ============================================================================
# DATABASE
# ============================================================================

class Database:
    def __init__(self, db_file: str = "live_bot_state.db"):
        self.db_file = db_file
        self.init_db()
    
    def init_db(self):
        """Initialize database tables."""
        conn = sqlite3.connect(self.db_file)
        c = conn.cursor()
        
        c.execute("""CREATE TABLE IF NOT EXISTS trades (
            id TEXT PRIMARY KEY,
            opened_at TEXT,
            closed_at TEXT,
            symbol TEXT,
            side TEXT,
            entry_price REAL,
            exit_price REAL,
            qty REAL,
            margin REAL,
            notional REAL,
            leverage INTEGER,
            realized_pnl REAL,
            pnl_pct REAL,
            reason TEXT
        )""")
        
        c.execute("""CREATE TABLE IF NOT EXISTS orders (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            time TEXT,
            symbol TEXT,
            side TEXT,
            order_type TEXT,
            reduce_only INTEGER,
            client_order_id TEXT UNIQUE,
            binance_order_id TEXT,
            status TEXT,
            requested_qty REAL,
            filled_qty REAL,
            avg_price REAL,
            stop_price REAL,
            raw_json TEXT
        )""")
        
        c.execute("""CREATE TABLE IF NOT EXISTS positions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            symbol TEXT UNIQUE,
            entry_price REAL,
            qty REAL,
            entry_time TEXT,
            side TEXT
        )""")
        
        c.execute("""CREATE TABLE IF NOT EXISTS tp_orders (
            symbol TEXT PRIMARY KEY,
            position_side TEXT,
            entry_price REAL,
            tp_price REAL,
            tp_pct REAL,
            order_id TEXT,
            client_order_id TEXT,
            status TEXT,
            created_at TEXT,
            updated_at TEXT
        )""")
        
        c.execute("""CREATE TABLE IF NOT EXISTS bot_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp TEXT,
            event_type TEXT,
            symbol TEXT,
            details TEXT
        )""")
        
        c.execute("""CREATE TABLE IF NOT EXISTS errors (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp TEXT,
            error_type TEXT,
            message TEXT,
            traceback TEXT
        )""")
        
        c.execute("""CREATE TABLE IF NOT EXISTS config_snapshots (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp TEXT,
            config_json TEXT
        )""")
        
        conn.commit()
        conn.close()
    
    def execute(self, query: str, params: tuple = (), fetch: bool = False):
        """Execute database query."""
        conn = sqlite3.connect(self.db_file)
        c = conn.cursor()
        c.execute(query, params)
        if fetch:
            result = c.fetchall()
        else:
            result = None
        conn.commit()
        conn.close()
        return result
    
    def insert_trade(self, trade_id: str, symbol: str, side: str, entry_price: float,
                    qty: float, margin: float, notional: float, leverage: int,
                    exit_price: Optional[float] = None, realized_pnl: Optional[float] = None,
                    pnl_pct: Optional[float] = None, reason: str = ""):
        """Insert trade record."""
        now = datetime.now(timezone.utc).isoformat()
        self.execute("""INSERT OR REPLACE INTO trades
            (id, opened_at, closed_at, symbol, side, entry_price, exit_price, qty, margin, notional, leverage, realized_pnl, pnl_pct, reason)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (trade_id, now, None, symbol, side, entry_price, None, qty, margin, notional, leverage, None, None, reason))
    
    def close_trade(self, trade_id: str, exit_price: float, realized_pnl: float, pnl_pct: float, reason: str = ""):
        """Close trade record."""
        now = datetime.now(timezone.utc).isoformat()
        self.execute("""UPDATE trades SET closed_at=?, exit_price=?, realized_pnl=?, pnl_pct=?, reason=?
            WHERE id=?""",
            (now, exit_price, realized_pnl, pnl_pct, reason, trade_id))
    
    def insert_order(self, symbol: str, side: str, order_type: str, reduce_only: bool,
                    client_order_id: str, binance_order_id: Optional[str] = None,
                    status: str = "NEW", requested_qty: float = 0, filled_qty: float = 0,
                    avg_price: float = 0, stop_price: float = 0, raw_json: str = ""):
        """Insert order record."""
        now = datetime.now(timezone.utc).isoformat()
        self.execute("""INSERT INTO orders
            (time, symbol, side, order_type, reduce_only, client_order_id, binance_order_id, status, requested_qty, filled_qty, avg_price, stop_price, raw_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (now, symbol, side, order_type, 1 if reduce_only else 0, client_order_id, binance_order_id, status, requested_qty, filled_qty, avg_price, stop_price, raw_json))
    
    def get_trades(self, limit: int = 100) -> List[Dict]:
        """Get recent trades."""
        result = self.execute("SELECT * FROM trades ORDER BY opened_at DESC LIMIT ?", (limit,), fetch=True)
        if not result:
            return []
        return [dict(zip([col[0] for col in result], row)) for row in result]

db = Database()

# ============================================================================
# DATA MODELS
# ============================================================================

@dataclass
class Candle:
    open_time: int
    open: float
    high: float
    low: float
    close: float
    volume: float
    close_time: int
    quote_asset_volume: float
    number_of_trades: int
    taker_buy_base_volume: float
    taker_buy_quote_volume: float

@dataclass
class SignalCandidate:
    symbol: str
    side: TradeSide
    final_score: float
    rsi: float
    atr_pct: float
    spread_pct: float
    funding_rate_pct: float
    volume_ratio: float
    trend_reason: str
    signal_reason: str
    entry_price: float = 0.0

@dataclass
class Position:
    symbol: str
    side: TradeSide
    entry_price: float
    mark_price: float
    last_price: float
    quantity: float
    margin: float
    notional: float
    leverage: int
    liquidation_price: float
    unrealized_pnl: float
    unrealized_pnl_pct: float
    entry_time: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

@dataclass
class TPOrder:
    symbol: str
    position_side: TradeSide
    entry_price: float
    tp_price: float
    tp_pct: float
    order_id: str
    client_order_id: str
    status: str
    expected_profit_pct: float

@dataclass
class BotState:
    status: BotStatus = BotStatus.CONNECTING
    last_scan_time: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    open_position: Optional[Position] = None
    open_tp_order: Optional[TPOrder] = None
    last_entry_time: Optional[datetime] = None
    wallet_balance: float = 0.0
    available_balance: float = 0.0
    used_margin: float = 0.0
    unrealized_pnl: float = 0.0
    realized_pnl: float = 0.0
    total_pnl: float = 0.0
    rest_latency_ms: float = 0.0
    ws_latency_ms: float = 0.0
    market_ws_connected: bool = False
    user_stream_connected: bool = False
    is_paused: bool = False
    confirmation_required: bool = False
    error_message: str = ""
    last_update: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    binance_connected: bool = False

# ============================================================================
# BINANCE REST CLIENT
# ============================================================================

class BinanceRestClient:
    BASE_URL = "https://fapi.binance.com"
    
    def __init__(self, api_key: str, api_secret: str, timeout: int = 12):
        self.api_key = api_key
        self.api_secret = api_secret
        self.timeout = timeout
        self.server_time_offset = 0
        self._session: Optional[aiohttp.ClientSession] = None
    
    async def get_session(self) -> aiohttp.ClientSession:
        """Get or create aiohttp session."""
        if self._session is None:
            self._session = aiohttp.ClientSession()
        return self._session
    
    async def close_session(self):
        """Close aiohttp session."""
        if self._session:
            await self._session.close()
    
    def _mask_secret(self, secret: str) -> str:
        """Mask API secret for logging."""
        if len(secret) <= 8:
            return "*" * len(secret)
        return secret[:4] + "*" * (len(secret) - 8) + secret[-4:]
    
    async def _request(self, method: str, endpoint: str, signed: bool = False, params: Dict = None) -> Tuple[Dict, float]:
        """Make HTTP request to Binance."""
        if params is None:
            params = {}
        
        url = f"{self.BASE_URL}{endpoint}"
        headers = {"X-MBX-APIKEY": self.api_key}
        
        try:
            start = time.time()
            
            if signed:
                params["timestamp"] = int((time.time() + self.server_time_offset) * 1000)
                params["recvWindow"] = 5000
                
                query_string = urlencode(params)
                signature = hmac.new(
                    self.api_secret.encode(),
                    query_string.encode(),
                    hashlib.sha256
                ).hexdigest()
                params["signature"] = signature
            
            session = await self.get_session()
            
            async with session.request(method, url, params=params, headers=headers, timeout=self.timeout) as resp:
                elapsed = (time.time() - start) * 1000
                data = await resp.json()
                
                if resp.status != 200:
                    logger.error(f"Binance API error: {resp.status} {data}")
                    raise Exception(f"Binance API error {resp.status}: {data}")
                
                return data, elapsed
        
        except asyncio.TimeoutError:
            logger.error(f"Request timeout: {endpoint}")
            raise Exception(f"Request timeout: {endpoint}")
        except aiohttp.ClientConnectorError as e:
            if "Cannot resolve host name" in str(e) or "Cannot contact DNS" in str(e):
                logger.error(f"DNS resolution error: {e}")
                raise Exception(f"DNS_ERROR: {e}")
            else:
                logger.error(f"Connection error: {e}")
                raise Exception(f"CONNECTION_ERROR: {e}")
        except Exception as e:
            logger.error(f"Request error: {e}")
            raise
    
    async def get_server_time(self) -> int:
        """Get Binance server time."""
        data, _ = await self._request("GET", "/fapi/v1/time")
        server_time = data["serverTime"]
        self.server_time_offset = (server_time / 1000) - time.time()
        return server_time
    
    async def get_exchange_info(self) -> Dict:
        """Get exchange info."""
        data, _ = await self._request("GET", "/fapi/v1/exchangeInfo")
        return data
    
    async def get_account(self) -> Tuple[Dict, float]:
        """Get account info."""
        data, latency = await self._request("GET", "/fapi/v2/account", signed=True)
        return data, latency
    
    async def get_position_risk(self) -> List[Dict]:
        """Get position risk."""
        data, _ = await self._request("GET", "/fapi/v2/positionRisk", signed=True)
        return data
    
    async def get_open_orders(self, symbol: Optional[str] = None) -> List[Dict]:
        """Get open orders."""
        params = {}
        if symbol:
            params["symbol"] = symbol
        data, _ = await self._request("GET", "/fapi/v1/openOrders", signed=True, params=params)
        return data
    
    async def set_leverage(self, symbol: str, leverage: int) -> Dict:
        """Set leverage."""
        params = {"symbol": symbol, "leverage": leverage}
        data, _ = await self._request("POST", "/fapi/v1/leverage", signed=True, params=params)
        return data
    
    async def set_margin_type(self, symbol: str, margin_type: str) -> Dict:
        """Set margin type."""
        params = {"symbol": symbol, "marginType": margin_type}
        data, _ = await self._request("POST", "/fapi/v1/marginType", signed=True, params=params)
        return data
    
    async def place_order(self, symbol: str, side: str, order_type: str, quantity: float,
                         price: Optional[float] = None, stop_price: Optional[float] = None,
                         reduce_only: bool = False, client_order_id: Optional[str] = None) -> Dict:
        """Place order."""
        params = {
            "symbol": symbol,
            "side": side,
            "type": order_type,
            "quantity": quantity,
        }
        
        if price:
            params["price"] = price
        if stop_price:
            params["stopPrice"] = stop_price
        if reduce_only:
            params["reduceOnly"] = True
        if client_order_id:
            params["newClientOrderId"] = client_order_id
        
        if order_type in ["TAKE_PROFIT_MARKET", "STOP_MARKET"]:
            params["workingType"] = "MARK_PRICE"
        
        data, _ = await self._request("POST", "/fapi/v1/order", signed=True, params=params)
        return data
    
    async def get_order(self, symbol: str, order_id: Optional[str] = None,
                       client_order_id: Optional[str] = None) -> Optional[Dict]:
        """Get order status."""
        params = {"symbol": symbol}
        if order_id:
            params["orderId"] = order_id
        if client_order_id:
            params["origClientOrderId"] = client_order_id
        
        data, _ = await self._request("GET", "/fapi/v1/orders", signed=True, params=params)
        return data[0] if data else None
    
    async def cancel_order(self, symbol: str, order_id: Optional[str] = None,
                          client_order_id: Optional[str] = None) -> Dict:
        """Cancel order."""
        params = {"symbol": symbol}
        if order_id:
            params["orderId"] = order_id
        if client_order_id:
            params["origClientOrderId"] = client_order_id
        
        data, _ = await self._request("DELETE", "/fapi/v1/order", signed=True, params=params)
        return data
    
    async def get_klines(self, symbol: str, interval: str, limit: int = 100) -> List[Candle]:
        """Get klines."""
        params = {"symbol": symbol, "interval": interval, "limit": limit}
        data, _ = await self._request("GET", "/fapi/v1/klines", params=params)
        
        candles = []
        for k in data:
            candles.append(Candle(
                open_time=int(k[0]),
                open=float(k[1]),
                high=float(k[2]),
                low=float(k[3]),
                close=float(k[4]),
                volume=float(k[7]),
                close_time=int(k[6]),
                quote_asset_volume=float(k[7]),
                number_of_trades=int(k[8]),
                taker_buy_base_volume=float(k[9]),
                taker_buy_quote_volume=float(k[10]),
            ))
        return candles
    
    async def get_funding_rate(self, symbol: str) -> float:
        """Get current funding rate."""
        params = {"symbol": symbol, "limit": 1}
        data, _ = await self._request("GET", "/fapi/v1/fundingRate", params=params)
        return float(data[0]["fundingRate"]) if data else 0.0
    
    async def start_user_stream(self) -> str:
        """Start user data stream."""
        data, _ = await self._request("POST", "/fapi/v1/listenKey")
        return data["listenKey"]
    
    async def renew_user_stream(self, listen_key: str) -> bool:
        """Renew user data stream."""
        params = {"listenKey": listen_key}
        await self._request("PUT", "/fapi/v1/listenKey", params=params)
        return True
    
    async def close_user_stream(self, listen_key: str) -> bool:
        """Close user data stream."""
        params = {"listenKey": listen_key}
        await self._request("DELETE", "/fapi/v1/listenKey", params=params)
        return True

# ============================================================================
# INDICATORS
# ============================================================================

class Indicators:
    @staticmethod
    def sma(data: List[float], period: int) -> List[float]:
        """Simple Moving Average."""
        result = []
        for i in range(len(data)):
            if i < period - 1:
                result.append(0.0)
            else:
                result.append(sum(data[i - period + 1:i + 1]) / period)
        return result
    
    @staticmethod
    def ema(data: List[float], period: int) -> List[float]:
        """Exponential Moving Average."""
        result = [0.0] * len(data)
        multiplier = 2.0 / (period + 1)
        
        sma_start = sum(data[:period]) / period
        result[period - 1] = sma_start
        
        for i in range(period, len(data)):
            result[i] = data[i] * multiplier + result[i - 1] * (1 - multiplier)
        
        return result
    
    @staticmethod
    def rsi(data: List[float], period: int = 14) -> List[float]:
        """Relative Strength Index."""
        result = [0.0] * len(data)
        
        deltas = [data[i] - data[i - 1] for i in range(1, len(data))]
        seed = deltas[:period]
        
        avg_gain = sum([d for d in seed if d > 0]) / period
        avg_loss = -sum([d for d in seed if d < 0]) / period
        
        for i in range(period, len(deltas) + 1):
            if avg_loss == 0:
                rs = 100 if deltas[i - 1] > 0 else 0
            else:
                rs = avg_gain / avg_loss
            result[i - 1] = 100 - (100 / (1 + rs))
            
            if i < len(deltas):
                delta = deltas[i]
                if delta > 0:
                    avg_gain = (avg_gain * (period - 1) + delta) / period
                    avg_loss = (avg_loss * (period - 1)) / period
                else:
                    avg_gain = (avg_gain * (period - 1)) / period
                    avg_loss = (avg_loss * (period - 1) - delta) / period
        
        return result
    
    @staticmethod
    def atr(high: List[float], low: List[float], close: List[float], period: int = 14) -> List[float]:
        """Average True Range."""
        tr = []
        for i in range(len(close)):
            if i == 0:
                tr.append(high[i] - low[i])
            else:
                tr.append(max(
                    high[i] - low[i],
                    abs(high[i] - close[i - 1]),
                    abs(low[i] - close[i - 1])
                ))
        
        atr_values = [0.0] * len(tr)
        atr_values[period - 1] = sum(tr[:period]) / period
        
        for i in range(period, len(tr)):
            atr_values[i] = (atr_values[i - 1] * (period - 1) + tr[i]) / period
        
        return atr_values

# ============================================================================
# SIGNAL ENGINE
# ============================================================================

class SignalEngine:
    def __init__(self, config: Config, binance_client: BinanceRestClient):
        self.config = config
        self.binance = binance_client
        self.symbol_cache: Dict[str, List[Candle]] = {}
        self.exchange_info = {}
    
    async def init(self):
        """Initialize signal engine."""
        info = await self.binance.get_exchange_info()
        self.exchange_info = {s["symbol"]: s for s in info["symbols"]}
    
    async def get_top_volume_symbols(self) -> List[str]:
        """Get top volume symbols."""
        symbols = []
        volume_data = []
        
        for symbol in list(self.exchange_info.keys())[:self.config.TOP_VOLUME_SYMBOLS]:
            if not symbol.endswith("USDT"):
                continue
            
            base = symbol.replace("USDT", "")
            
            if base in self.config.EXCLUDED_BASES:
                continue
            if symbol in self.config.EXCLUDED_SYMBOLS:
                continue
            
            volume_data.append(symbol)
        
        return volume_data[:self.config.TOP_VOLUME_SYMBOLS]
    
    async def get_candles(self, symbol: str, interval: str = "15m", limit: int = 220) -> Optional[List[Candle]]:
        """Get candles with caching."""
        try:
            candles = await self.binance.get_klines(symbol, interval, limit)
            self.symbol_cache[symbol] = candles
            return candles
        except Exception as e:
            logger.error(f"Error getting candles for {symbol}: {e}")
            return None
    
    def calculate_signal(self, symbol: str, candles: List[Candle]) -> Optional[SignalCandidate]:
        """Calculate trading signal."""
        if len(candles) < 200:
            return None
        
        close_prices = [c.close for c in candles]
        high_prices = [c.high for c in candles]
        low_prices = [c.low for c in candles]
        volumes = [c.volume for c in candles]
        
        ema21 = Indicators.ema(close_prices, 21)
        ema55 = Indicators.ema(close_prices, 55)
        ema200 = Indicators.ema(close_prices, 200)
        rsi = Indicators.rsi(close_prices, 14)
        atr = Indicators.atr(high_prices, low_prices, close_prices, 14)
        
        current_price = close_prices[-1]
        current_ema21 = ema21[-1]
        current_ema55 = ema55[-1]
        current_ema200 = ema200[-1]
        current_rsi = rsi[-1]
        current_atr = atr[-1]
        atr_pct = current_atr / current_price
        
        if atr_pct < self.config.MIN_ATR_PCT or atr_pct > self.config.MAX_ATR_PCT:
            return None
        
        volume_ratio = sum(volumes[-5:]) / sum(volumes[-20:-5]) if sum(volumes[-20:-5]) > 0 else 0
        
        if volume_ratio < self.config.MIN_VOLUME_RATIO:
            return None
        
        spread_pct = 0.0
        funding_rate_pct = 0.0
        
        side = None
        trend_reason = ""
        signal_reason = ""
        
        if current_ema21 > current_ema55 > current_ema200:
            trend_reason = "EMA21>EMA55>EMA200 (Uptrend)"
            
            if current_rsi < 70 and current_price > current_ema21:
                side = TradeSide.LONG
                signal_reason = "Price>EMA21, RSI<70"
            elif current_rsi < 50:
                side = TradeSide.LONG
                signal_reason = "RSI pullback"
        
        elif current_ema21 < current_ema55 < current_ema200:
            trend_reason = "EMA21<EMA55<EMA200 (Downtrend)"
            
            if current_rsi > 30 and current_price < current_ema21:
                side = TradeSide.SHORT
                signal_reason = "Price<EMA21, RSI>30"
            elif current_rsi > 50:
                side = TradeSide.SHORT
                signal_reason = "RSI rebound"
        
        if side is None:
            return None
        
        sweet_atr = self.config.SWEET_ATR_MIN_PCT <= atr_pct <= self.config.SWEET_ATR_MAX_PCT
        good_volume = volume_ratio >= 1.0
        
        score = 0.0
        
        if trend_reason:
            score += 40
        if signal_reason:
            score += 30
        if sweet_atr:
            score += 20
        if good_volume:
            score += 10
        
        if score < self.config.MIN_SCORE_TO_TRADE:
            return None
        
        return SignalCandidate(
            symbol=symbol,
            side=side,
            final_score=score,
            rsi=current_rsi,
            atr_pct=atr_pct,
            spread_pct=spread_pct,
            funding_rate_pct=funding_rate_pct,
            volume_ratio=volume_ratio,
            trend_reason=trend_reason,
            signal_reason=signal_reason,
            entry_price=current_price
        )

# ============================================================================
# ORDER MANAGER
# ============================================================================

class OrderManager:
    def __init__(self, binance_client: BinanceRestClient, config: Config):
        self.binance = binance_client
        self.config = config
        self.pending_orders: Dict[str, Dict] = {}
    
    async def place_entry_order(self, symbol: str, side: str, quantity: float,
                               leverage: int = 10) -> Optional[Dict]:
        """Place entry market order."""
        if not self.config.LIVE_TRADING or not self.config.I_UNDERSTAND_THIS_USES_REAL_MONEY:
            logger.warning(f"LIVE_TRADING disabled - not placing order for {symbol}")
            return None
        
        try:
            client_order_id = f"LIVE_ENTRY_{symbol}_{int(time.time() * 1000)}"
            
            order = await self.binance.place_order(
                symbol=symbol,
                side=side,
                order_type="MARKET",
                quantity=quantity,
                client_order_id=client_order_id
            )
            
            logger.info(f"Entry order placed: {symbol} {side} {quantity} @ market")
            db.insert_order(
                symbol=symbol,
                side=side,
                order_type="MARKET",
                reduce_only=False,
                client_order_id=client_order_id,
                binance_order_id=str(order.get("orderId")),
                status=order.get("status"),
                requested_qty=quantity,
                filled_qty=float(order.get("executedQty", 0)),
                avg_price=float(order.get("avgPrice", 0)),
                raw_json=json.dumps(order)
            )
            
            self.pending_orders[client_order_id] = order
            return order
        
        except Exception as e:
            logger.error(f"Error placing entry order: {e}")
            return None
    
    async def place_tp_order(self, symbol: str, side: str, quantity: float,
                            entry_price: float, tp_pct: float) -> Optional[Dict]:
        """Place take profit order."""
        if not self.config.LIVE_TRADING or not self.config.I_UNDERSTAND_THIS_USES_REAL_MONEY:
            logger.warning(f"LIVE_TRADING disabled - not placing TP order for {symbol}")
            return None
        
        try:
            if side == "BUY":
                tp_price = entry_price * (1 + tp_pct / 100)
                tp_side = "SELL"
            else:
                tp_price = entry_price * (1 - tp_pct / 100)
                tp_side = "BUY"
            
            client_order_id = f"LIVE_TP_{symbol}_{int(time.time() * 1000)}"
            
            order = await self.binance.place_order(
                symbol=symbol,
                side=tp_side,
                order_type="TAKE_PROFIT_MARKET",
                quantity=quantity,
                stop_price=tp_price,
                reduce_only=True,
                client_order_id=client_order_id
            )
            
            logger.info(f"TP order placed: {symbol} {tp_side} {quantity} @ {tp_price}")
            db.insert_order(
                symbol=symbol,
                side=tp_side,
                order_type="TAKE_PROFIT_MARKET",
                reduce_only=True,
                client_order_id=client_order_id,
                binance_order_id=str(order.get("orderId")),
                status=order.get("status"),
                requested_qty=quantity,
                stop_price=tp_price,
                raw_json=json.dumps(order)
            )
            
            return order
        
        except Exception as e:
            logger.error(f"Error placing TP order: {e}")
            return None
    
    async def close_position(self, symbol: str, position: Position) -> Optional[Dict]:
        """Close position with market order."""
        if not self.config.LIVE_TRADING or not self.config.I_UNDERSTAND_THIS_USES_REAL_MONEY:
            logger.warning(f"LIVE_TRADING disabled - not closing position for {symbol}")
            return None
        
        try:
            close_side = "SELL" if position.side == TradeSide.LONG else "BUY"
            client_order_id = f"LIVE_CLOSE_{symbol}_{int(time.time() * 1000)}"
            
            order = await self.binance.place_order(
                symbol=symbol,
                side=close_side,
                order_type="MARKET",
                quantity=position.quantity,
                reduce_only=True,
                client_order_id=client_order_id
            )
            
            logger.info(f"Position closed: {symbol} {close_side} {position.quantity}")
            db.insert_order(
                symbol=symbol,
                side=close_side,
                order_type="MARKET",
                reduce_only=True,
                client_order_id=client_order_id,
                binance_order_id=str(order.get("orderId")),
                status=order.get("status"),
                requested_qty=position.quantity,
                filled_qty=float(order.get("executedQty", 0)),
                avg_price=float(order.get("avgPrice", 0)),
                raw_json=json.dumps(order)
            )
            
            return order
        
        except Exception as e:
            logger.error(f"Error closing position: {e}")
            return None

# ============================================================================
# TP MANAGER
# ============================================================================

class TPManager:
    def __init__(self, binance_client: BinanceRestClient, config: Config):
        self.binance = binance_client
        self.config = config
    
    async def create_tp_order(self, symbol: str, entry_price: float,
                             quantity: float, position_side: TradeSide) -> Optional[Dict]:
        """Create take profit order."""
        try:
            side = "BUY" if position_side == TradeSide.SHORT else "SELL"
            tp_price = self._calculate_tp_price(entry_price, position_side)
            
            order = await self.binance.place_order(
                symbol=symbol,
                side=side,
                order_type="TAKE_PROFIT_MARKET",
                quantity=quantity,
                stop_price=tp_price,
                reduce_only=True,
                client_order_id=f"LIVE_TP_{symbol}_{int(time.time() * 1000)}"
            )
            
            return order
        except Exception as e:
            logger.error(f"Error creating TP order: {e}")
            return None
    
    def _calculate_tp_price(self, entry_price: float, position_side: TradeSide) -> float:
        """Calculate TP price based on position side."""
        if position_side == TradeSide.LONG:
            return entry_price * (1 + self.config.TAKE_PROFIT_PCT / 100)
        else:
            return entry_price * (1 - self.config.TAKE_PROFIT_PCT / 100)

# ============================================================================
# POSITION MANAGER
# ============================================================================

class PositionManager:
    def __init__(self, binance_client: BinanceRestClient, config: Config):
        self.binance = binance_client
        self.config = config
    
    async def get_positions(self) -> List[Position]:
        """Get all open positions."""
        try:
            position_risks = await self.binance.get_position_risk()
            positions = []
            
            for pos in position_risks:
                if float(pos["positionAmt"]) == 0:
                    continue
                
                symbol = pos["symbol"]
                position_amt = float(pos["positionAmt"])
                entry_price = float(pos["entryPrice"])
                mark_price = float(pos["markPrice"])
                liquidation_price = float(pos["liquidationPrice"])
                notional_value = float(pos["notional"])
                margin_used = notional_value / float(pos.get("leverage", 1))
                unrealized_pnl = float(pos["unRealizedProfit"])
                
                side = TradeSide.LONG if position_amt > 0 else TradeSide.SHORT
                quantity = abs(position_amt)
                
                leverage = int(pos.get("leverage", 1))
                
                last_price = float(pos.get("markPrice", mark_price))
                unrealized_pnl_pct = (unrealized_pnl / margin_used * 100) if margin_used > 0 else 0
                
                positions.append(Position(
                    symbol=symbol,
                    side=side,
                    entry_price=entry_price,
                    mark_price=mark_price,
                    last_price=last_price,
                    quantity=quantity,
                    margin=margin_used,
                    notional=notional_value,
                    leverage=leverage,
                    liquidation_price=liquidation_price,
                    unrealized_pnl=unrealized_pnl,
                    unrealized_pnl_pct=unrealized_pnl_pct
                ))
            
            return positions
        except Exception as e:
            logger.error(f"Error getting positions: {e}")
            return []

# ============================================================================
# RISK CHECKS
# ============================================================================

class RiskManager:
    def __init__(self, config: Config):
        self.config = config
    
    def can_trade(self, bot_state: BotState) -> Tuple[bool, str]:
        """Check if bot can trade."""
        if not self.config.LIVE_TRADING:
            return False, "LIVE_TRADING is disabled"
        
        if not self.config.I_UNDERSTAND_THIS_USES_REAL_MONEY:
            return False, "I_UNDERSTAND_THIS_USES_REAL_MONEY not acknowledged"
        
        if not bot_state.binance_connected:
            return False, "Binance not connected"
        
        if bot_state.is_paused:
            return False, "Bot is paused"
        
        if bot_state.open_position:
            return False, "Position already open"
        
        if bot_state.confirmation_required:
            return False, "Confirmation required"
        
        return True, "OK"

# ============================================================================
# BOT STATE MANAGER
# ============================================================================

class BotStateManager:
    def __init__(self):
        self.state = BotState()
        self.signal_candidates: List[SignalCandidate] = []
        self.recent_trades: List[Dict] = []
        self.pending_orders: List[Dict] = []
    
    async def update_from_account(self, account_data: Dict):
        """Update state from account data."""
        try:
            total_wallet_balance = float(account_data.get("totalWalletBalance", 0))
            total_unrealized_profit = float(account_data.get("totalUnrealizedProfit", 0))
            total_margin_balance = float(account_data.get("totalMarginBalance", 0))
            
            self.state.wallet_balance = total_wallet_balance
            self.state.available_balance = total_wallet_balance - total_margin_balance
            self.state.used_margin = total_margin_balance
            self.state.unrealized_pnl = total_unrealized_profit
            self.state.total_pnl = self.state.realized_pnl + total_unrealized_profit
            
        except Exception as e:
            logger.error(f"Error updating account state: {e}")

# ============================================================================
# MAIN BOT
# ============================================================================

class LiveTradingBot:
    def __init__(self, config: Config):
        self.config = config
        self.binance = BinanceRestClient(config.BINANCE_API_KEY, config.BINANCE_API_SECRET)
        self.signal_engine = SignalEngine(config, self.binance)
        self.order_manager = OrderManager(self.binance, config)
        self.tp_manager = TPManager(self.binance, config)
        self.position_manager = PositionManager(self.binance, config)
        self.risk_manager = RiskManager(config)
        self.state_manager = BotStateManager()
        self.is_running = False
    
    async def initialize_binance(self):
        """Initialize Binance connection with retries."""
        retry_count = 0
        max_retries = 999999
        retry_delay = 10
        
        while retry_count < max_retries:
            try:
                logger.info(f"Initializing Binance connection (attempt {retry_count + 1})...")
                
                await self.binance.get_server_time()
                await self.signal_engine.init()
                
                if self.config.BINANCE_API_KEY and self.config.BINANCE_API_SECRET:
                    account_data, latency = await self.binance.get_account()
                    self.state_manager.state.rest_latency_ms = latency
                    await self.state_manager.update_from_account(account_data)
                
                self.state_manager.state.binance_connected = True
                self.state_manager.state.status = BotStatus.IDLE
                self.state_manager.state.error_message = ""
                logger.info("✅ Binance connection successful!")
                return True
            
            except Exception as e:
                error_str = str(e)
                retry_count += 1
                
                if "DNS_ERROR" in error_str or "Cannot resolve host" in error_str or "Cannot contact DNS" in error_str:
                    self.state_manager.state.status = BotStatus.DNS_ERROR
                    self.state_manager.state.error_message = f"DNS Error: Cannot reach Binance API. Retrying in {retry_delay}s..."
                    logger.error(f"❌ DNS Error: {e}. Retrying in {retry_delay}s...")
                else:
                    self.state_manager.state.status = BotStatus.BINANCE_CONNECTION_ERROR
                    self.state_manager.state.error_message = f"Connection Error: {error_str[:50]}. Retrying in {retry_delay}s..."
                    logger.error(f"❌ Binance connection error: {e}. Retrying in {retry_delay}s...")
                
                await asyncio.sleep(retry_delay)
        
        return False
    
    async def run_forever(self):
        """Main bot loop - runs forever with error handling."""
        self.is_running = True
        
        try:
            while self.is_running:
                if not self.state_manager.state.binance_connected:
                    logger.info("Waiting for Binance connection...")
                    await self.initialize_binance()
                    if not self.state_manager.state.binance_connected:
                        await asyncio.sleep(10)
                        continue
                
                tasks = [
                    asyncio.create_task(self._scan_loop()),
                    asyncio.create_task(self._update_loop()),
                    asyncio.create_task(self._heartbeat_loop()),
                ]
                
                await asyncio.gather(*tasks)
        
        except asyncio.CancelledError:
            logger.info("Bot task cancelled")
            self.is_running = False
        except Exception as e:
            logger.error(f"Bot error: {e}\n{traceback.format_exc()}")
            self.state_manager.state.status = BotStatus.ERROR
            self.state_manager.state.error_message = str(e)
            await asyncio.sleep(10)
    
    async def _scan_loop(self):
        """Scan for trading signals."""
        while self.is_running and self.state_manager.state.binance_connected:
            try:
                if self.state_manager.state.is_paused or not self.config.LIVE_TRADING:
                    await asyncio.sleep(self.config.SCAN_SECONDS)
                    continue
                
                self.state_manager.state.status = BotStatus.SCANNING
                self.state_manager.state.last_scan_time = datetime.now(timezone.utc)
                
                symbols = await self.signal_engine.get_top_volume_symbols()
                candidates = []
                
                for symbol in symbols:
                    try:
                        candles = await self.signal_engine.get_candles(symbol, self.config.INTERVAL)
                        if not candles:
                            continue
                        
                        signal = self.signal_engine.calculate_signal(symbol, candles)
                        if signal:
                            candidates.append(signal)
                    except Exception as e:
                        logger.debug(f"Error processing {symbol}: {e}")
                        continue
                
                self.state_manager.signal_candidates = sorted(
                    candidates, key=lambda x: x.final_score, reverse=True
                )[:self.config.SHOW_TOP_N]
                
                if candidates and not self.state_manager.state.open_position:
                    best_signal = candidates[0]
                    can_trade, reason = self.risk_manager.can_trade(self.state_manager.state)
                    
                    if can_trade:
                        await self._execute_trade(best_signal)
                
                await asyncio.sleep(self.config.SCAN_SECONDS)
            
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Scan loop error: {e}")
                await asyncio.sleep(self.config.SCAN_SECONDS)
    
    async def _execute_trade(self, signal: SignalCandidate):
        """Execute trade from signal."""
        try:
            symbol = signal.symbol
            side = signal.side.value
            
            account_data, _ = await self.binance.get_account()
            total_balance = float(account_data["totalWalletBalance"])
            
            margin_amount = total_balance * self.config.MARGIN_BALANCE_PCT
            quantity = (margin_amount * self.config.LEVERAGE) / signal.entry_price
            
            symbol_info = self.signal_engine.exchange_info.get(symbol, {})
            qty_precision = symbol_info.get("quantityPrecision", 8)
            quantity = round(quantity, qty_precision)
            
            order = await self.order_manager.place_entry_order(symbol, side, quantity)
            
            if order:
                self.state_manager.state.status = BotStatus.POSITION_OPEN
                self.state_manager.state.last_entry_time = datetime.now(timezone.utc)
                
                avg_price = float(order.get("avgPrice", signal.entry_price))
                
                await asyncio.sleep(0.5)
                await self.tp_manager.create_tp_order(
                    symbol, avg_price, quantity, signal.side
                )
        
        except Exception as e:
            logger.error(f"Error executing trade: {e}")
    
    async def _update_loop(self):
        """Update bot state."""
        while self.is_running and self.state_manager.state.binance_connected:
            try:
                account_data, latency = await self.binance.get_account()
                self.state_manager.state.rest_latency_ms = latency
                await self.state_manager.update_from_account(account_data)
                
                positions = await self.position_manager.get_positions()
                if positions:
                    self.state_manager.state.open_position = positions[0]
                    self.state_manager.state.status = BotStatus.POSITION_OPEN
                else:
                    self.state_manager.state.open_position = None
                    if self.state_manager.state.status == BotStatus.POSITION_OPEN:
                        self.state_manager.state.status = BotStatus.IDLE
                
                self.state_manager.state.last_update = datetime.now(timezone.utc)
                
                await asyncio.sleep(5)
            
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Update loop error: {e}")
                await asyncio.sleep(5)
    
    async def _heartbeat_loop(self):
        """Heartbeat loop."""
        while self.is_running:
            try:
                await asyncio.sleep(30)
                logger.debug(f"Bot status: {self.state_manager.state.status.value}")
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Heartbeat error: {e}")
    
    async def pause(self):
        """Pause bot."""
        self.state_manager.state.is_paused = True
        logger.info("Bot paused")
    
    async def resume(self):
        """Resume bot."""
        self.state_manager.state.is_paused = False
        logger.info("Bot resumed")
    
    async def close_position(self):
        """Close open position."""
        if self.state_manager.state.open_position:
            await self.order_manager.close_position(
                self.state_manager.state.open_position.symbol,
                self.state_manager.state.open_position
            )
    
    async def kill_switch(self):
        """Activate kill switch."""
        self.state_manager.state.status = BotStatus.KILL_SWITCH_ACTIVE
        if self.state_manager.state.open_position:
            await self.close_position()
        self.is_running = False
        logger.warning("Kill switch activated")

# ============================================================================
# FASTAPI DASHBOARD
# ============================================================================

app = FastAPI()
config: Optional[Config] = None
bot: Optional[LiveTradingBot] = None
bot_task: Optional[asyncio.Task] = None

class StatusResponse(BaseModel):
    status: str
    armed: bool
    binance_connected: bool
    latency_ms: float
    last_update: str
    error_message: str

class PositionResponse(BaseModel):
    symbol: Optional[str] = None
    side: Optional[str] = None
    entry_price: Optional[float] = None
    mark_price: Optional[float] = None
    quantity: Optional[float] = None
    unrealized_pnl: Optional[float] = None
    unrealized_pnl_pct: Optional[float] = None

class WalletResponse(BaseModel):
    balance: float
    available: float
    used_margin: float
    unrealized_pnl: float
    realized_pnl: float
    total_pnl: float

@app.on_event("startup")
async def startup_event():
    """Start bot task on FastAPI startup."""
    global bot_task
    if bot and bot_task is None:
        bot_task = asyncio.create_task(bot.run_forever())
        logger.info("Bot task started")

@app.on_event("shutdown")
async def shutdown_event():
    """Cancel bot task on FastAPI shutdown."""
    global bot_task
    if bot_task:
        bot_task.cancel()
        try:
            await bot_task
        except asyncio.CancelledError:
            pass
        logger.info("Bot task cancelled")
    
    if bot:
        await bot.binance.close_session()

@app.get("/")
async def dashboard_page():
    """Serve dashboard HTML."""
    html = DASHBOARD_HTML
    return HTMLResponse(content=html)

@app.get("/api/status", response_model=StatusResponse)
async def get_status():
    """Get bot status."""
    return StatusResponse(
        status=bot.state_manager.state.status.value,
        armed=config.LIVE_TRADING and config.I_UNDERSTAND_THIS_USES_REAL_MONEY,
        binance_connected=bot.state_manager.state.binance_connected,
        latency_ms=bot.state_manager.state.rest_latency_ms,
        last_update=bot.state_manager.state.last_update.isoformat(),
        error_message=bot.state_manager.state.error_message
    )

@app.get("/api/position", response_model=PositionResponse)
async def get_position():
    """Get open position."""
    if bot.state_manager.state.open_position:
        pos = bot.state_manager.state.open_position
        return PositionResponse(
            symbol=pos.symbol,
            side=pos.side.value,
            entry_price=pos.entry_price,
            mark_price=pos.mark_price,
            quantity=pos.quantity,
            unrealized_pnl=pos.unrealized_pnl,
            unrealized_pnl_pct=pos.unrealized_pnl_pct
        )
    return PositionResponse()

@app.get("/api/wallet", response_model=WalletResponse)
async def get_wallet():
    """Get wallet info."""
    return WalletResponse(
        balance=bot.state_manager.state.wallet_balance,
        available=bot.state_manager.state.available_balance,
        used_margin=bot.state_manager.state.used_margin,
        unrealized_pnl=bot.state_manager.state.unrealized_pnl,
        realized_pnl=bot.state_manager.state.realized_pnl,
        total_pnl=bot.state_manager.state.total_pnl
    )

@app.post("/api/pause")
async def pause_bot():
    """Pause bot."""
    await bot.pause()
    return {"status": "paused"}

@app.post("/api/resume")
async def resume_bot():
    """Resume bot."""
    await bot.resume()
    return {"status": "resumed"}

@app.post("/api/close-position")
async def close_position():
    """Close open position."""
    await bot.close_position()
    return {"status": "closing"}

@app.post("/api/kill-switch")
async def kill_switch():
    """Activate kill switch."""
    await bot.kill_switch()
    return {"status": "kill_switch_activated"}

@app.post("/api/recreate-tp")
async def recreate_tp():
    """Recreate TP order."""
    if bot.state_manager.state.open_position:
        pos = bot.state_manager.state.open_position
        await bot.tp_manager.create_tp_order(
            pos.symbol,
            pos.entry_price,
            pos.quantity,
            pos.side
        )
        return {"status": "tp_recreated"}
    return {"status": "no_position"}

@app.websocket("/ws/dashboard")
async def websocket_dashboard(websocket: WebSocket):
    """WebSocket for dashboard updates."""
    await websocket.accept()
    try:
        while True:
            data = {
                "status": bot.state_manager.state.status.value,
                "armed": config.LIVE_TRADING and config.I_UNDERSTAND_THIS_USES_REAL_MONEY,
                "binance_connected": bot.state_manager.state.binance_connected,
                "error_message": bot.state_manager.state.error_message,
                "position": None,
                "wallet": {
                    "balance": bot.state_manager.state.wallet_balance,
                    "available": bot.state_manager.state.available_balance,
                    "used_margin": bot.state_manager.state.used_margin,
                    "unrealized_pnl": bot.state_manager.state.unrealized_pnl,
                    "total_pnl": bot.state_manager.state.total_pnl,
                },
                "candidates": [asdict(c) for c in bot.state_manager.signal_candidates[:5]],
                "last_update": datetime.now(timezone.utc).isoformat()
            }
            
            if bot.state_manager.state.open_position:
                pos = bot.state_manager.state.open_position
                data["position"] = {
                    "symbol": pos.symbol,
                    "side": pos.side.value,
                    "entry_price": pos.entry_price,
                    "mark_price": pos.mark_price,
                    "quantity": pos.quantity,
                    "unrealized_pnl": pos.unrealized_pnl,
                    "unrealized_pnl_pct": pos.unrealized_pnl_pct,
                }
            
            await websocket.send_json(data)
            await asyncio.sleep(1)
    except Exception as e:
        logger.error(f"WebSocket error: {e}")

DASHBOARD_HTML = """
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Live Binance Trading Bot</title>
    <style>
        * {
            margin: 0;
            padding: 0;
            box-sizing: border-box;
        }
        
        body {
            font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif;
            background: linear-gradient(135deg, #1a1a2e 0%, #16213e 100%);
            color: #e0e0e0;
            min-height: 100vh;
            padding: 20px;
        }
        
        .container {
            max-width: 1400px;
            margin: 0 auto;
        }
        
        header {
            display: flex;
            justify-content: space-between;
            align-items: center;
            margin-bottom: 30px;
            background: rgba(0,0,0,0.3);
            padding: 20px;
            border-radius: 10px;
            border-left: 4px solid #00d4ff;
        }
        
        h1 {
            font-size: 28px;
            font-weight: 600;
            color: #00d4ff;
        }
        
        .status-bar {
            display: flex;
            gap: 20px;
            font-size: 14px;
            flex-wrap: wrap;
        }
        
        .status-item {
            display: flex;
            align-items: center;
            gap: 8px;
        }
        
        .status-indicator {
            width: 12px;
            height: 12px;
            border-radius: 50%;
            background: #ff4444;
            animation: pulse 2s infinite;
        }
        
        .status-indicator.active {
            background: #00ff00;
            animation: none;
        }
        
        @keyframes pulse {
            0%, 100% { opacity: 0.5; }
            50% { opacity: 1; }
        }
        
        .grid {
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(300px, 1fr));
            gap: 20px;
            margin-bottom: 30px;
        }
        
        .card {
            background: rgba(0,0,0,0.4);
            border: 1px solid rgba(0,212,255,0.3);
            border-radius: 10px;
            padding: 20px;
            backdrop-filter: blur(10px);
        }
        
        .card h2 {
            font-size: 16px;
            color: #00d4ff;
            margin-bottom: 15px;
            text-transform: uppercase;
            letter-spacing: 1px;
        }
        
        .metric {
            display: flex;
            justify-content: space-between;
            margin-bottom: 10px;
            font-size: 14px;
        }
        
        .metric-label {
            color: #888;
        }
        
        .metric-value {
            color: #00ff00;
            font-weight: 600;
        }
        
        .metric-value.negative {
            color: #ff4444;
        }
        
        .error-box {
            background: rgba(255, 68, 68, 0.2);
            border: 1px solid #ff4444;
            border-radius: 5px;
            padding: 10px;
            margin-bottom: 10px;
            color: #ff8888;
            font-size: 12px;
        }
        
        .button-group {
            display: flex;
            gap: 10px;
            margin-top: 15px;
            flex-wrap: wrap;
        }
        
        button {
            flex: 1;
            min-width: 100px;
            padding: 10px 15px;
            border: none;
            border-radius: 5px;
            background: #00d4ff;
            color: #000;
            font-weight: 600;
            cursor: pointer;
            transition: all 0.3s ease;
            font-size: 12px;
            text-transform: uppercase;
        }
        
        button:hover {
            background: #00ff88;
            transform: translateY(-2px);
            box-shadow: 0 5px 15px rgba(0,255,136,0.3);
        }
        
        button:disabled {
            background: #666;
            cursor: not-allowed;
            opacity: 0.5;
        }
        
        button.danger {
            background: #ff4444;
            color: #fff;
        }
        
        button.danger:hover {
            background: #ff0000;
            box-shadow: 0 5px 15px rgba(255,0,0,0.3);
        }
        
        .candidates-table {
            width: 100%;
            border-collapse: collapse;
            font-size: 12px;
        }
        
        .candidates-table th,
        .candidates-table td {
            padding: 10px;
            text-align: right;
            border-bottom: 1px solid rgba(0,212,255,0.1);
        }
        
        .candidates-table th {
            background: rgba(0,212,255,0.1);
            color: #00d4ff;
            font-weight: 600;
            text-transform: uppercase;
        }
        
        .candidates-table td:first-child,
        .candidates-table th:first-child {
            text-align: left;
        }
        
        .symbol {
            color: #00d4ff;
            font-weight: 600;
        }
        
        .side.long {
            color: #00ff00;
        }
        
        .side.short {
            color: #ff4444;
        }
        
        .logs {
            background: rgba(0,0,0,0.6);
            border: 1px solid rgba(0,212,255,0.2);
            border-radius: 5px;
            padding: 15px;
            height: 200px;
            overflow-y: auto;
            font-family: 'Courier New', monospace;
            font-size: 11px;
            color: #00ff00;
        }
        
        .log-entry {
            margin-bottom: 5px;
            color: #00ff00;
        }
        
        .log-entry.error {
            color: #ff4444;
        }
        
        .armed {
            color: #00ff00;
            font-weight: 700;
        }
        
        .not-armed {
            color: #ffaa00;
            font-weight: 700;
        }
    </style>
</head>
<body>
    <div class="container">
        <header>
            <h1>⚡ LIVE BINANCE FUTURES BOT</h1>
            <div class="status-bar">
                <div class="status-item">
                    <div class="status-indicator" id="status-indicator"></div>
                    <span id="status-text">CONNECTING...</span>
                </div>
                <div class="status-item" id="armed-status">
                    <span class="not-armed">🔒 NOT ARMED</span>
                </div>
                <div class="status-item" id="binance-status">
                    <span class="not-armed">📡 CONNECTING...</span>
                </div>
            </div>
        </header>
        
        <div id="error-box" style="display:none;"></div>
        
        <div class="grid">
            <div class="card">
                <h2>💰 Wallet</h2>
                <div class="metric">
                    <span class="metric-label">Balance:</span>
                    <span class="metric-value" id="balance">0.00 USDT</span>
                </div>
                <div class="metric">
                    <span class="metric-label">Available:</span>
                    <span class="metric-value" id="available">0.00 USDT</span>
                </div>
                <div class="metric">
                    <span class="metric-label">Used Margin:</span>
                    <span class="metric-value" id="used-margin">0.00 USDT</span>
                </div>
                <div class="metric">
                    <span class="metric-label">Unrealized PnL:</span>
                    <span class="metric-value" id="unrealized-pnl">0.00 USDT</span>
                </div>
                <div class="metric">
                    <span class="metric-label">Total PnL:</span>
                    <span class="metric-value" id="total-pnl">0.00 USDT</span>
                </div>
            </div>
            
            <div class="card">
                <h2>📊 Position</h2>
                <div id="position-info">
                    <div class="metric">
                        <span class="metric-label">No Position</span>
                    </div>
                </div>
                <div class="button-group">
                    <button onclick="closePosition()">Close Position</button>
                    <button onclick="recreateTP()">Recreate TP</button>
                </div>
            </div>
            
            <div class="card">
                <h2>🎮 Controls</h2>
                <div class="button-group" style="flex-direction: column;">
                    <button onclick="pauseBot()">⏸ Pause</button>
                    <button onclick="resumeBot()">▶ Resume</button>
                    <button class="danger" onclick="killSwitch()">⛔ Kill Switch</button>
                </div>
            </div>
        </div>
        
        <div class="card">
            <h2>🎯 Signal Candidates</h2>
            <table class="candidates-table">
                <thead>
                    <tr>
                        <th>Symbol</th>
                        <th>Side</th>
                        <th>Score</th>
                        <th>RSI</th>
                        <th>ATR %</th>
                        <th>Vol Ratio</th>
                    </tr>
                </thead>
                <tbody id="candidates-tbody">
                    <tr><td colspan="6" style="text-align: center;">Loading...</td></tr>
                </tbody>
            </table>
        </div>
        
        <div class="card" style="margin-top: 20px;">
            <h2>📝 Logs</h2>
            <div class="logs" id="logs">
                <div class="log-entry">Bot initialized...</div>
            </div>
        </div>
    </div>
    
    <script>
        const ws = new WebSocket(`ws://${window.location.host}/ws/dashboard`);
        
        ws.onmessage = function(event) {
            const data = JSON.parse(event.data);
            updateDashboard(data);
        };
        
        function updateDashboard(data) {
            // Status
            document.getElementById('status-text').textContent = data.status || 'UNKNOWN';
            const indicator = document.getElementById('status-indicator');
            if (data.armed) {
                indicator.classList.add('active');
                document.getElementById('armed-status').innerHTML = '<span class="armed">🔓 LIVE ARMED</span>';
            } else {
                indicator.classList.remove('active');
                document.getElementById('armed-status').innerHTML = '<span class="not-armed">🔒 NOT ARMED</span>';
            }
            
            // Binance connection
            if (data.binance_connected) {
                document.getElementById('binance-status').innerHTML = '<span class="armed">📡 BINANCE OK</span>';
            } else {
                document.getElementById('binance-status').innerHTML = '<span class="not-armed">📡 BINANCE ERROR</span>';
            }
            
            // Error message
            if (data.error_message) {
                const errorBox = document.getElementById('error-box');
                errorBox.innerHTML = '<div class="error-box">⚠️ ' + data.error_message + '</div>';
                errorBox.style.display = 'block';
            } else {
                document.getElementById('error-box').style.display = 'none';
            }
            
            // Wallet
            document.getElementById('balance').textContent = (data.wallet?.balance || 0).toFixed(2) + ' USDT';
            document.getElementById('available').textContent = (data.wallet?.available || 0).toFixed(2) + ' USDT';
            document.getElementById('used-margin').textContent = (data.wallet?.used_margin || 0).toFixed(2) + ' USDT';
            const unrealizedPnL = data.wallet?.unrealized_pnl || 0;
            document.getElementById('unrealized-pnl').textContent = unrealizedPnL.toFixed(2) + ' USDT';
            document.getElementById('unrealized-pnl').className = 'metric-value' + (unrealizedPnL < 0 ? ' negative' : '');
            const totalPnL = data.wallet?.total_pnl || 0;
            document.getElementById('total-pnl').textContent = totalPnL.toFixed(2) + ' USDT';
            document.getElementById('total-pnl').className = 'metric-value' + (totalPnL < 0 ? ' negative' : '');
            
            // Position
            if (data.position) {
                const pos = data.position;
                document.getElementById('position-info').innerHTML = `
                    <div class="metric">
                        <span class="metric-label">Symbol:</span>
                        <span class="metric-value">${pos.symbol}</span>
                    </div>
                    <div class="metric">
                        <span class="metric-label">Side:</span>
                        <span class="metric-value side ${pos.side.toLowerCase()}">${pos.side}</span>
                    </div>
                    <div class="metric">
                        <span class="metric-label">Entry:</span>
                        <span class="metric-value">${pos.entry_price.toFixed(2)}</span>
                    </div>
                    <div class="metric">
                        <span class="metric-label">Mark:</span>
                        <span class="metric-value">${pos.mark_price.toFixed(2)}</span>
                    </div>
                    <div class="metric">
                        <span class="metric-label">Qty:</span>
                        <span class="metric-value">${pos.quantity.toFixed(4)}</span>
                    </div>
                    <div class="metric">
                        <span class="metric-label">PnL:</span>
                        <span class="metric-value ${pos.unrealized_pnl < 0 ? 'negative' : ''}">${pos.unrealized_pnl.toFixed(2)} USDT (${pos.unrealized_pnl_pct.toFixed(2)}%)</span>
                    </div>
                `;
            } else {
                document.getElementById('position-info').innerHTML = '<div class="metric"><span class="metric-label">No Position Open</span></div>';
            }
            
            // Candidates
            const tbody = document.getElementById('candidates-tbody');
            if (data.candidates && data.candidates.length > 0) {
                tbody.innerHTML = data.candidates.map(c => `
                    <tr>
                        <td><span class="symbol">${c.symbol}</span></td>
                        <td><span class="side ${c.side === 'BUY' ? 'long' : 'short'}">${c.side}</span></td>
                        <td>${c.final_score.toFixed(1)}</td>
                        <td>${c.rsi.toFixed(1)}</td>
                        <td>${(c.atr_pct * 100).toFixed(2)}%</td>
                        <td>${c.volume_ratio.toFixed(2)}</td>
                    </tr>
                `).join('');
            } else {
                tbody.innerHTML = '<tr><td colspan="6" style="text-align: center;">No candidates</td></tr>';
            }
        }
        
        async function pauseBot() {
            await fetch('/api/pause', { method: 'POST' });
        }
        
        async function resumeBot() {
            await fetch('/api/resume', { method: 'POST' });
        }
        
        async function closePosition() {
            if (confirm('Close open position?')) {
                await fetch('/api/close-position', { method: 'POST' });
            }
        }
        
        async function recreateTP() {
            await fetch('/api/recreate-tp', { method: 'POST' });
        }
        
        async function killSwitch() {
            if (confirm('Activate kill switch? This will close all positions and stop the bot.')) {
                await fetch('/api/kill-switch', { method: 'POST' });
                alert('Kill switch activated');
            }
        }
    </script>
</body>
</html>
"""

# ============================================================================
# MAIN
# ============================================================================

def main():
    """Main entry point - sync function."""
    global config, bot
    
    config = load_config()
    
    if not config.BINANCE_API_KEY or not config.BINANCE_API_SECRET:
        logger.warning("⚠️  No API credentials configured - Dashboard will run without trading")
    
    bot = LiveTradingBot(config)
    
    logger.info(f"Starting FastAPI server on {config.HOST}:{config.PORT}")
    logger.info(f"Dashboard: http://{config.HOST}:{config.PORT}")
    
    uvicorn.run(
        app,
        host=config.HOST,
        port=config.PORT,
        log_level="info"
    )

if __name__ == "__main__":
    main()
