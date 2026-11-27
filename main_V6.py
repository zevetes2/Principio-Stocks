################################-----------------------PORTAFOLIO E.T.H-----------------------##########################################
# VERSIÓN PROFESIONAL 6: Ultra-optimizada - cache único, APIs muertas skip instantáneo,
# sanitización NaN, scoring robusto, 8 workers, timeouts agresivos, sesión HTTP persistente.
# Fuentes: yfinance → Alpha Vantage → FMP → finnhub
# Instalar: pip install yfinance gspread google-auth requests pandas numpy finnhub-python

import gspread
from google.oauth2.service_account import Credentials
from gspread import worksheet
import yfinance as yf
import pandas as pd
import datetime
import numpy as np
import requests
import time
import os
import logging
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed, TimeoutError as FuturesTimeoutError
from dotenv import load_dotenv
from collections import deque, defaultdict
from typing import Optional, Dict, Any, List, Tuple

# ==============================================================
# 📋 CONFIGURACIÓN DE LOGGING
# ==============================================================
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)-8s | %(message)s',
    datefmt='%H:%M:%S'
)
logger = logging.getLogger("PortafolioETH")

# ==============================================================
# ⚙️  CONFIGURACIÓN DE APIs Y ENTORNO
# ==============================================================
load_dotenv()
# Detectar si estamos en GitHub Actions
IS_GITHUB_ACTIONS = os.getenv('GITHUB_ACTIONS') == 'true'
JSON_KEY_FILE = "principios.json"
SERVICE_ACCOUNT_PATH = "firebase-service-key.json"  # Creado por el workflow


def _require_env(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise EnvironmentError(f"Variable de entorno '{name}' no encontrada.")
    return value

ALPHA_VANTAGE_KEY = _require_env("ALPHA_VANTAGE_KEY")
FMP_KEY           = _require_env("FMP_KEY")
FINNHUB_KEY       = _require_env("FINNHUB_KEY")

# Google Sheets
SPREADSHEET_NAME = "Portafolio Financiero"
WORKSHEET_NAME   = "8 PRINCIPIOS"
SCORESHEET_NAME  = "SCORES"
START_ROW = 7
END_ROW   = 190

# ==============================================================
# 🔑 AUTENTICACIÓN GOOGLE
# ==============================================================
try:
    scopes = ['https://www.googleapis.com/auth/spreadsheets', 'https://www.googleapis.com/auth/drive']
    creds  = Credentials.from_service_account_file(JSON_KEY_FILE, scopes=scopes)
    gc     = gspread.authorize(creds)
    logger.info("✅ Autenticación con Google exitosa.")
except Exception as e:
    logger.error(f"❌ Error de autenticación Google: {e}")
    raise

# ==============================================================
# 🔄 CIRCUIT BREAKER + RATE LIMITER
# ==============================================================
class CircuitBreaker:
    def __init__(self, max_failures: int = 3, name: str = "API"):
        self.max_failures = max_failures
        self.name = name
        self.failures = 0
        self._open = False
        self._permanent = False
        self._lock = threading.Lock()

    def record_success(self):
        with self._lock:
            self.failures = 0

    def record_failure(self, status_code: int = 0):
        with self._lock:
            if status_code == 403:
                self._permanent = True
                self._open = True
                logger.error(f"🔴 {self.name}: 403 Forbidden - API key inválida o expirada. Desactivada permanentemente.")
                return
            if status_code == 429:
                logger.warning(f"⏱️  {self.name}: 429 Rate Limit - esperando...")
                return
            self.failures += 1
            if self.failures >= self.max_failures:
                self._open = True
                logger.warning(f"🔴 CIRCUIT BREAKER ABIERTO para {self.name} ({self.failures} fallos)")

    def is_open(self) -> bool:
        with self._lock:
            return self._open or self._permanent

    def is_permanent(self) -> bool:
        with self._lock:
            return self._permanent

class RateLimiter:
    def __init__(self, max_calls: int, period: int, name: str = "API"):
        self.max_calls = max_calls
        self.period = period
        self.name = name
        self.calls = deque()
        self._lock = threading.Lock()

    def wait_if_needed(self):
        with self._lock:
            now = time.time()
            while self.calls and now - self.calls[0] > self.period:
                self.calls.popleft()
            if len(self.calls) >= self.max_calls:
                sleep_time = self.period - (now - self.calls[0]) + 1
                if sleep_time > 0:
                    logger.info(f"⏱️  {self.name} rate limit: durmiendo {sleep_time:.1f}s")
                    time.sleep(sleep_time)
            self.calls.append(time.time())

av_limiter   = RateLimiter(max_calls=5,  period=60, name="AlphaVantage")
fmp_limiter  = RateLimiter(max_calls=300, period=60, name="FMP")
finn_limiter = RateLimiter(max_calls=60,  period=60, name="Finnhub")

# ==============================================================
# ⚡ CACHE DE ALPHAVANTAGE POR TICKER
# Evita llamadas duplicadas: INCOME_STATEMENT y BALANCE_SHEET
# se llaman 2 veces cada uno por ticker cuando yfinance falla.
# Con cache, cada endpoint se descarga UNA sola vez por ticker.
# ==============================================================
_av_cache: Dict[str, Any] = {}
_av_cache_lock = threading.Lock()


# ==============================================================
# ⚡ CACHE DE FMP POR ENDPOINT+TICKER
# Evita llamadas duplicadas: income-statement se llama 3x por ticker.
# Con cache, cada endpoint se descarga UNA sola vez por ticker por ejecución.
# ==============================================================
_fmp_cache: Dict[str, Any] = {}
_fmp_cache_lock = threading.Lock()

def fmp_get_cached(endpoint: str, version: str = "v3", params: dict = None):
    """Wrapper cacheado de fmp_get. Misma llamada = respuesta instantánea."""
    # La key del cache incluye endpoint + params serializados (excepto apikey)
    params_key = ""
    if params:
        params_key = "|".join(f"{k}={v}" for k, v in sorted(params.items()))
    key = f"{version}:{endpoint}:{params_key}"
    with _fmp_cache_lock:
        if key in _fmp_cache:
            return _fmp_cache[key]
    result = fmp_get(endpoint, version, params)
    with _fmp_cache_lock:
        _fmp_cache[key] = result
    return result

def av_get_cached(function: str, symbol: str, extra_params=None):
    """Wrapper cacheado de av_get. Misma llamada = respuesta instantánea."""
    key = f"{function}:{symbol}"
    with _av_cache_lock:
        if key in _av_cache:
            return _av_cache[key]
    result = av_get(function, symbol, extra_params)
    with _av_cache_lock:
        _av_cache[key] = result
    return result

av_cb   = CircuitBreaker(max_failures=2, name="AlphaVantage")
fmp_cb  = CircuitBreaker(max_failures=5, name="FMP")
finn_cb = CircuitBreaker(max_failures=2, name="Finnhub")

# ==============================================================
# 🌐 CLIENTE HTTP PERSISTENTE (Keep-Alive)
# ==============================================================
_session = requests.Session()
_session.headers.update({
    "User-Agent": "PortafolioETH/6.0 (Python; contact: user@example.com)",
    "Accept": "application/json",
    "Connection": "keep-alive",
})

AV_BASE         = "https://www.alphavantage.co/query"
FMP_STABLE_BASE = "https://financialmodelingprep.com/stable"
FMP_LEGACY_BASE = "https://financialmodelingprep.com/api"
FINN_BASE       = "https://finnhub.io/api/v1"

USE_FMP = os.getenv("USE_FMP", "true").lower() in ("true", "1", "yes")
if not USE_FMP:
    logger.warning("⚠️ FMP desactivado manualmente via USE_FMP=false")
    fmp_cb._permanent = True

def _safe_request(url: str, params: dict, timeout: int = 8, cb: CircuitBreaker = None,
                  limiter: RateLimiter = None, headers: dict = None) -> Optional[dict]:
    """
    Cliente HTTP con circuit breaker inteligente.

    Reglas de fallo:
      - 401/403 → key inválida → CB permanente
      - 429     → rate limit → NO cuenta como fallo (el RateLimiter ya espera)
      - 400/404/422 → error del cliente (endpoint mal formado) → NO cuenta
      - 5xx     → error del servidor → SÍ cuenta
      - Timeout → SÍ cuenta
    """
    if cb and cb.is_open():
        return None
    if limiter:
        limiter.wait_if_needed()

    try:
        r = _session.get(url, params=params, timeout=timeout)
        status = r.status_code

        # ── 401/403: key inválida → CB permanente ──
        if status in (401, 403):
            if cb:
                cb.record_failure(403)  # tratamos ambos como permanente
            logger.error(f"🔴 {cb.name if cb else 'API'} {status}")
            return None

        # ── 429: rate limit → no cuenta como fallo ──
        if status == 429:
            if cb:
                cb.record_failure(429)
            return None

        # ── 4xx (400, 404, 422...): error del cliente → NO cuenta ──
        # El CB mide salud del servidor, no errores de request.
        if 400 <= status < 500:
            logger.debug(f"⚠️  {cb.name if cb else 'API'} {status} (client error, ignorado): {url}")
            return None

        # ── 5xx: error del servidor → SÍ cuenta ──
        if status >= 500:
            if cb:
                cb.record_failure(status)
            logger.warning(f"⚠️  {cb.name if cb else 'API'} {status} (server error)")
            return None

        # ── 2xx: éxito ──
        data = r.json()
        if cb:
            cb.record_success()
        return data

    except requests.exceptions.Timeout:
        if cb:
            cb.record_failure(0)
        logger.debug(f"⏱️  Timeout: {url}")
        return None

    except requests.exceptions.HTTPError as e:
        status = e.response.status_code if e.response else 0
        # Solo contamos 5xx y 401/403
        if cb and (status >= 500 or status in (401, 403)):
            cb.record_failure(status)
        return None

    except Exception as e:
        if cb:
            cb.record_failure(0)
        return None

def av_get(function, symbol, extra_params=None):
    if av_cb.is_open():
        return None
    params = {"function": function, "symbol": symbol, "apikey": ALPHA_VANTAGE_KEY}
    if extra_params:
        params.update(extra_params)
    data = _safe_request(AV_BASE, params, cb=av_cb, limiter=av_limiter)
    if data and ("Note" in data or "Information" in data):
        av_cb.record_failure()
        return None
    return data

# Mapeo legacy → stable. Nombres de endpoint que existen en /stable.
_FMP_STABLE_MAP = {
    "company/profile":         "profile",
    "profile":                 "profile",
    "price-target-consensus":  "price-target-consensus",
    "price-target":            "price-target",
    "income-statement":        "income-statement",
    "balance-sheet-statement": "balance-sheet-statement",
    "cash-flow-statement":     "cash-flow-statement",
    "ratios":                  "ratios",
    "ratios-ttm":              "ratios-ttm",
    "key-metrics":             "key-metrics",
    "analyst-estimates":       "analyst-estimates",
}

def fmp_get(endpoint: str, version: str = "v3", params: dict = None):
    """
    Wrapper unificado FMP con auto-migración a la API stable.

    Acepta los formatos legacy usados en todo el código:
      fmp_get("/income-statement/AAPL", params={"limit": 2})
      fmp_get("/company/profile/AAPL")
      fmp_get("/price-target-consensus/AAPL")

    Los traduce automáticamente a:
      https://financialmodelingprep.com/stable/income-statement?symbol=AAPL&limit=2

    Si el endpoint no está mapeado a stable, cae al legacy /api/v3|v4.
    """
    if fmp_cb.is_permanent() or fmp_cb.is_open():
        return None

    p = dict(params or {})
    p["apikey"] = FMP_KEY

    path = endpoint.lstrip("/").rstrip("/")
    parts = path.split("/")

    # Probar match de 2 segmentos (company/profile) y luego 1 (income-statement)
    for split_at in (2, 1):
        if split_at >= len(parts):
            continue
        candidate = "/".join(parts[:split_at])
        symbol    = "/".join(parts[split_at:])
        if not symbol:
            continue
        if candidate in _FMP_STABLE_MAP:
            stable_endpoint = _FMP_STABLE_MAP[candidate]
            url = f"{FMP_STABLE_BASE}/{stable_endpoint}"
            p["symbol"] = symbol
            return _safe_request(url, p, cb=fmp_cb, limiter=fmp_limiter)

    # Fallback: legacy
    url = f"{FMP_LEGACY_BASE}/{version}/{path}"
    return _safe_request(url, p, cb=fmp_cb, limiter=fmp_limiter)


def finn_get(endpoint, params=None):
    if finn_cb.is_open():
        return None
    p = params or {}
    p["token"] = FINNHUB_KEY
    return _safe_request(f"{FINN_BASE}{endpoint}", p, cb=finn_cb, limiter=finn_limiter)

# ==============================================================
# 📦 CACHE DE SESIÓN
# ==============================================================
_fmp_profile_cache: Dict[str, Optional[dict]] = {}
_fmp_profile_lock  = threading.Lock()
_fmp_profile_locks: Dict[str, threading.Lock] = {}
_fmp_profile_locks_guard = threading.Lock()

_ticker_data_cache: Dict[str, Tuple] = {}
_ticker_data_lock  = threading.Lock()
_ticker_data_locks: Dict[str, threading.Lock] = {}
_ticker_locks_guard = threading.Lock()


def _get_per_symbol_lock(registry: dict, guard: threading.Lock, key: str) -> threading.Lock:
    """Obtiene (o crea) un lock por símbolo, evitando doble descarga bajo concurrencia."""
    with guard:
        if key not in registry:
            registry[key] = threading.Lock()
        return registry[key]

def fmp_profile(symbol: str) -> Optional[dict]:
    # Fast path sin lock
    with _fmp_profile_lock:
        if symbol in _fmp_profile_cache:
            return _fmp_profile_cache[symbol]

    sym_lock = _get_per_symbol_lock(_fmp_profile_locks, _fmp_profile_locks_guard, symbol)
    with sym_lock:
        # Double-check
        with _fmp_profile_lock:
            if symbol in _fmp_profile_cache:
                return _fmp_profile_cache[symbol]

        if fmp_cb.is_permanent():
            return None
        data = fmp_get(f"/company/profile/{symbol}")
        if data is None:
            data = fmp_get(f"/profile/{symbol}")
        result = data[0] if data and isinstance(data, list) and data else None

        with _fmp_profile_lock:
            _fmp_profile_cache[symbol] = result
        return result



# ==============================================================
# 🔧 NORMALIZACIÓN DE TICKERS
# ==============================================================
TICKER_REPLACEMENTS = {
    "BRK.B": "BRK-B", "BRK.A": "BRK-A",
    "BF.B": "BF-B", "BF.A": "BF-A",
}

def normalize_ticker(symbol: str) -> str:
    s = symbol.strip().upper()
    for old, new in TICKER_REPLACEMENTS.items():
        if s == old:
            return new
    return s

def fmp_ticker(symbol: str) -> str:
    s = symbol.strip().upper()
    for old, new in TICKER_REPLACEMENTS.items():
        if s == old:
            return new
    return s.replace(".", "-")

# ==============================================================
# 🔄 HELPER DE FALLBACK GENÉRICO
# ==============================================================

def fetch_with_fallbacks(metric_name: str, primary_val: Any, *sources: Tuple[str, callable]) -> Any:
    if primary_val not in (None, 0, "", 0.0, "N/A", np.nan):
        return primary_val
    for src_name, fn in sources:
        try:
            result = fn()
            if result not in (None, 0, "", 0.0, "N/A", np.nan):
                logger.info(f"{metric_name}: fallback exitoso desde {src_name}")
                return result
        except Exception:
            pass
    logger.warning(f"{metric_name}: no disponible en ninguna fuente")
    return None

# ==============================================================
# 📊 FUNCIONES DE MÉTRICAS
# ==============================================================

def get_target_price(info, ticker_yf, symbol):
    val = info.get("targetMeanPrice")
    if val:
        return val
    try:
        data = fmp_get(f"/price-target-consensus/{fmp_ticker(symbol)}")
        if data and isinstance(data, list) and data:
            return data[0].get("targetConsensus")
    except Exception:
        pass
    try:
        data = finn_get("/stock/price-target", {"symbol": symbol})
        if data:
            return data.get("targetMean")
    except Exception:
        pass
    try:
        data = av_get("ANALYST_PRICE_TARGET", symbol)
        if data and "data" in data:
            targets = [float(d.get("price_target", 0)) for d in data["data"] if d.get("price_target")]
            if targets:
                return round(sum(targets)/len(targets), 2)
    except Exception:
        pass
    return None

def get_analyst_count(info, symbol):
    val = info.get("numberOfAnalystOpinions")
    if val is not None:
        return val
    try:
        data = finn_get("/stock/recommendation", {"symbol": symbol})
        if data and isinstance(data, list) and data:
            d = data[0]
            return (d.get("buy",0) + d.get("hold",0) + d.get("sell",0) +
                    d.get("strongBuy",0) + d.get("strongSell",0))
    except Exception:
        pass
    return 0

def get_rev_growth(info, symbol):
    val = info.get("revenueGrowth")
    if val:
        return val
    try:
        data = fmp_get_cached(f"/income-statement/{fmp_ticker(symbol)}", params={"limit": 2})
        if data and isinstance(data, list) and len(data) >= 2:
            r1, r2 = data[0].get("revenue",0), data[1].get("revenue",0)
            if r2 and r2 != 0:
                return (r1 - r2) / abs(r2)
    except Exception:
        pass
    return 0

def get_margins(info, symbol):
    gross = info.get("grossMargins")
    oper  = info.get("operatingMargins")
    if gross and oper:
        return gross, oper
    try:
        data = fmp_get_cached(f"/ratios/{fmp_ticker(symbol)}", params={"limit": 1})
        if data and isinstance(data, list) and data:
            gross = gross or data[0].get("grossProfitMargin")
            oper  = oper  or data[0].get("operatingProfitMargin")
    except Exception:
        pass
    try:
        data = av_get_cached("INCOME_STATEMENT", symbol)
        if data and "annualReports" in data and data["annualReports"]:
            r = data["annualReports"][0]
            rev = float(r.get("totalRevenue", 0) or 0)
            if rev > 0:
                gp = float(r.get("grossProfit", 0) or 0)
                oi = float(r.get("operatingIncome", 0) or 0)
                gross = gross or (gp / rev)
                oper  = oper  or (oi / rev)
    except Exception:
        pass
    return gross or 0, oper or 0

def get_forward_pe(info, symbol):
    def _fmp():
        data = fmp_get_cached(f"/ratios/{fmp_ticker(symbol)}", params={"limit": 1})
        if data and isinstance(data, list) and data:
            return data[0].get("priceEarningsRatio")
        return None
    def _finn():
        data = finn_get("/stock/metric", {"symbol": symbol, "metric": "all"})
        if data and "metric" in data:
            return data["metric"].get("peForward")
        return None
    return fetch_with_fallbacks("Forward PE", info.get("forwardPE"), ("FMP", _fmp), ("Finnhub", _finn))

def get_peg(info, symbol):
    peg = info.get("pegRatio") or info.get("trailingPegRatio")
    def _fmp():
        data = fmp_get_cached(f"/ratios/{fmp_ticker(symbol)}", params={"limit": 1})
        if data and isinstance(data, list) and data:
            return data[0].get("priceEarningsToGrowthRatio")
        return None
    def _finn():
        data = finn_get("/stock/metric", {"symbol": symbol, "metric": "all"})
        if data and "metric" in data:
            return data["metric"].get("pegRatio")
        return None
    return fetch_with_fallbacks("PEG", peg if peg and peg > 0 else None, ("FMP", _fmp), ("Finnhub", _finn))

def get_fcf(info, ticker_yf, symbol):
    fcf = info.get("freeCashflow")
    if fcf:
        return fcf
    try:
        cf = ticker_yf.cashflow
        if not cf.empty:
            if "Free Cash Flow" in cf.index:
                return cf.loc["Free Cash Flow"].iloc[0]
            elif "Operating Cash Flow" in cf.index:
                ocf = cf.loc["Operating Cash Flow"].iloc[0]
                capex = cf.loc["Capital Expenditure"].iloc[0] if "Capital Expenditure" in cf.index else 0
                return ocf - abs(capex)
    except Exception:
        pass
    try:
        data = fmp_get_cached(f"/cash-flow-statement/{fmp_ticker(symbol)}", params={"limit": 1})
        if data and isinstance(data, list) and data:
            return data[0].get("freeCashFlow")
    except Exception:
        pass
    try:
        data = av_get_cached("CASH_FLOW", symbol)
        if data and "annualReports" in data and data["annualReports"]:
            r = data["annualReports"][0]
            ocf = float(r.get("operatingCashflow", 0) or 0)
            capex = abs(float(r.get("capitalExpenditures", 0) or 0))
            return ocf - capex
    except Exception:
        pass
    return 0

def get_total_debt(info, symbol):
    def _fmp():
        data = fmp_get_cached(f"/balance-sheet-statement/{fmp_ticker(symbol)}", params={"limit": 1})
        if data and isinstance(data, list) and data:
            return data[0].get("totalDebt")
        return None
    def _av():
        data = av_get_cached("BALANCE_SHEET", symbol)
        if data and "annualReports" in data and data["annualReports"]:
            r = data["annualReports"][0]
            st = float(r.get("shortTermDebt", 0) or 0)
            lt = float(r.get("longTermDebt", 0) or 0)
            return st + lt
        return None
    return fetch_with_fallbacks("Total Debt", info.get("totalDebt"), ("FMP", _fmp), ("AlphaVantage", _av)) or 0

def get_ebitda(info, symbol):
    def _fmp():
        data = fmp_get_cached(f"/income-statement/{fmp_ticker(symbol)}", params={"limit": 1})
        if data and isinstance(data, list) and data:
            return data[0].get("ebitda")
        return None
    def _finn():
        data = finn_get("/stock/metric", {"symbol": symbol, "metric": "all"})
        if data and "metric" in data:
            return data["metric"].get("ebitdaPerShare")
        return None
    return fetch_with_fallbacks("EBITDA", info.get("ebitda"), ("FMP", _fmp), ("Finnhub", _finn)) or 0

def get_net_income(info, ticker_yf, symbol):
    val = info.get("netIncomeToCommon") or info.get("netIncome")
    if val:
        return val
    try:
        return ticker_yf.financials.loc['Net Income'].iloc[0]
    except Exception:
        pass
    try:
        data = fmp_get_cached(f"/income-statement/{fmp_ticker(symbol)}", params={"limit": 1})
        if data and isinstance(data, list) and data:
            return data[0].get("netIncome")
    except Exception:
        pass
    try:
        data = av_get_cached("INCOME_STATEMENT", symbol)
        if data and "annualReports" in data and data["annualReports"]:
            return float(data["annualReports"][0].get("netIncome", 0) or 0)
    except Exception:
        pass
    return 0

def get_profit_margin(info, symbol):
    def _fmp():
        data = fmp_get_cached(f"/ratios/{fmp_ticker(symbol)}", params={"limit": 1})
        if data and isinstance(data, list) and data:
            return data[0].get("netProfitMargin")
        return None
    def _finn():
        data = finn_get("/stock/metric", {"symbol": symbol, "metric": "all"})
        if data and "metric" in data:
            return data["metric"].get("netProfitMarginTTM")
        return None
    return fetch_with_fallbacks("Profit Margin", info.get("profitMargins"), ("FMP", _fmp), ("Finnhub", _finn)) or 0

def get_beta(info, symbol):
    def _fmp():
        prof = fmp_profile(fmp_ticker(symbol))
        return prof.get("beta") if prof else None
    def _finn():
        data = finn_get("/stock/metric", {"symbol": symbol, "metric": "all"})
        if data and "metric" in data:
            return data["metric"].get("beta")
        return None
    return fetch_with_fallbacks("Beta", info.get("beta"), ("FMP", _fmp), ("Finnhub", _finn))

def get_sector(info, symbol):
    def _fmp():
        prof = fmp_profile(fmp_ticker(symbol))
        return prof.get("sector") if prof else None
    def _finn():
        data = finn_get("/stock/profile2", {"symbol": symbol})
        if data:
            return data.get("finnhubIndustry")
        return None
    return fetch_with_fallbacks("Sector", info.get("sector"), ("FMP", _fmp), ("Finnhub", _finn)) or "N/A"

def get_piotroski_f_score(info: dict, ticker_yf, symbol: str) -> Optional[int]:
    """
    Piotroski F-Score (0-9). 9 criterios contables:
      1. ROA > 0
      2. CFO > 0
      3. ΔROA > 0 (ROA_t > ROA_{t-1})
      4. CFO > Net Income (accruals)
      5. ΔLeverage < 0 (LTD/Assets bajó)
      6. ΔCurrent Ratio > 0
      7. No emitió acciones
      8. ΔGross Margin > 0
      9. ΔAsset Turnover > 0

    Fuente 1: FMP /financial-scores (endpoint dedicado)
    Fuente 2: cálculo manual con yfinance (fallback)
    """
    # ── Intento 1: FMP ──
    if not fmp_cb.is_permanent():
        try:
            data = fmp_get_cached(f"/financial-scores/{fmp_ticker(symbol)}")
            if isinstance(data, list) and data:
                score = data[0].get("piotroskiScore")
                if score is not None:
                    return int(score)
            elif isinstance(data, dict):
                score = data.get("piotroskiScore")
                if score is not None:
                    return int(score)
        except Exception:
            pass

    # ── Intento 2: manual ──
    if ticker_yf is None:
        return None

    try:
        inc = ticker_yf.financials           # anual, 4 columnas (t, t-1, t-2, t-3)
        bs  = ticker_yf.balance_sheet
        cf  = ticker_yf.cashflow
        if inc is None or bs is None or cf is None:
            return None
        if inc.shape[1] < 2 or bs.shape[1] < 2 or cf.shape[1] < 2:
            return None

        def _row(df, *labels):
            for lab in labels:
                if lab in df.index:
                    s = df.loc[lab]
                    if len(s) >= 2:
                        return s.iloc[0], s.iloc[1]
            return None, None

        # ── Datos ──
        ni_t, ni_p         = _row(inc, 'Net Income', 'Net Income Common Stockholders')
        rev_t, rev_p       = _row(inc, 'Total Revenue')
        gp_t, gp_p         = _row(inc, 'Gross Profit')
        ebit_t, _          = _row(inc, 'EBIT', 'Operating Income')
        ta_t, ta_p         = _row(bs, 'Total Assets')
        ltd_t, ltd_p       = _row(bs, 'Long Term Debt', 'Long Term Debt And Capital Lease Obligation')
        ca_t, ca_p         = _row(bs, 'Current Assets', 'Total Current Assets')
        cl_t, cl_p         = _row(bs, 'Current Liabilities', 'Total Current Liabilities')
        sh_t, sh_p         = _row(bs, 'Ordinary Shares Number', 'Share Issued')
        cfo_t, _           = _row(cf, 'Operating Cash Flow', 'Total Cash From Operating Activities')

        score = 0

        # 1. ROA > 0
        if ta_t and ta_t > 0 and ni_t is not None:
            if ni_t / ta_t > 0:
                score += 1

        # 2. CFO > 0
        if cfo_t is not None and cfo_t > 0:
            score += 1

        # 3. ΔROA > 0
        if ta_t and ta_p and ta_t > 0 and ta_p > 0 and ni_t is not None and ni_p is not None:
            if (ni_t / ta_t) > (ni_p / ta_p):
                score += 1

        # 4. CFO > Net Income
        if cfo_t is not None and ni_t is not None and cfo_t > ni_t:
            score += 1

        # 5. ΔLeverage < 0 (LTD / Total Assets bajó)
        if all(v is not None and v != 0 for v in (ltd_t, ltd_p, ta_t, ta_p)):
            if (ltd_t / ta_t) < (ltd_p / ta_p):
                score += 1

        # 6. ΔCurrent Ratio > 0
        if all(v is not None and v != 0 for v in (ca_t, cl_t, ca_p, cl_p)):
            cr_t = ca_t / cl_t
            cr_p = ca_p / cl_p
            if cr_t > cr_p:
                score += 1

        # 7. No emitió acciones
        if sh_t is not None and sh_p is not None and sh_t <= sh_p:
            score += 1

        # 8. ΔGross Margin > 0
        if all(v is not None and v != 0 for v in (gp_t, rev_t, gp_p, rev_p)):
            if (gp_t / rev_t) > (gp_p / rev_p):
                score += 1

        # 9. ΔAsset Turnover > 0
        if all(v is not None and v != 0 for v in (rev_t, ta_t, rev_p, ta_p)):
            if (rev_t / ta_t) > (rev_p / ta_p):
                score += 1

        return score

    except Exception as e:
        logger.debug(f"{symbol}: Piotroski manual falló: {e}")
        return None


def get_altman_z_score(info: dict, ticker_yf, symbol: str,
                       market_cap: Optional[float] = None,
                       sector: str = "") -> Tuple[Optional[float], str]:
    """
    Altman Z-Score. Detecta riesgo de bancarrota a 2 años.

    Modelo original (manufactura):
      Z = 1.2*X1 + 1.4*X2 + 3.3*X3 + 0.6*X4 + 1.0*X5

    Modelo Z'' (servicios/tech/no-manufactura):
      Z'' = 6.56*X1 + 3.26*X2 + 6.72*X3 + 1.05*X4

    Donde:
      X1 = Working Capital / Total Assets
      X2 = Retained Earnings / Total Assets
      X3 = EBIT / Total Assets
      X4 = Market Cap / Total Liabilities
      X5 = Revenue / Total Assets

    Zonas (modelo original):
      Z > 2.99 → SAFE
      1.81 ≤ Z ≤ 2.99 → GREY
      Z < 1.81 → DISTRESS

    Zonas (Z''):
      Z > 2.6 → SAFE
      1.1 ≤ Z ≤ 2.6 → GREY
      Z < 1.1 → DISTRESS

    Retorna: (z_score, zone)
    """
    # Sectores que usan Z'' (no-manufactura)
    z_double_prime_sectors = {
        "Technology", "Communication Services", "Healthcare",
        "Financial Services", "Real Estate", "Utilities",
    }
    use_zpp = any(s.lower() in sector.lower() for s in z_double_prime_sectors)

    try:
        # ── Intento 1: FMP (ya lo calcula) ──
        if not fmp_cb.is_permanent():
            try:
                data = fmp_get_cached(f"/financial-scores/{fmp_ticker(symbol)}")
                if isinstance(data, list) and data:
                    z = data[0].get("altmanZScore")
                    if z is not None:
                        zone = _classify_altman(float(z), use_zpp)
                        return float(z), zone
            except Exception:
                pass

        # ── Intento 2: manual ──
        if ticker_yf is None:
            return None, "N/A"

        bs = ticker_yf.balance_sheet
        inc = ticker_yf.financials
        if bs is None or inc is None or bs.shape[1] < 1 or inc.shape[1] < 1:
            return None, "N/A"

        def _get(df, *labels):
            for lab in labels:
                if lab in df.index:
                    v = df.loc[lab].iloc[0]
                    if v is not None and not pd.isna(v):
                        return float(v)
            return None

        ta = _get(bs, 'Total Assets')
        if not ta or ta <= 0:
            return None, "N/A"

        ca  = _get(bs, 'Current Assets', 'Total Current Assets') or 0
        cl  = _get(bs, 'Current Liabilities', 'Total Current Liabilities') or 0
        re  = _get(bs, 'Retained Earnings') or 0
        tl  = _get(bs, 'Total Liabilities Net Minority Interest', 'Total Liabilities') or 0
        ebit = _get(inc, 'EBIT', 'Operating Income') or 0
        rev  = _get(inc, 'Total Revenue') or 0

        if not market_cap:
            market_cap = info.get("marketCap", 0) or 0

        X1 = (ca - cl) / ta
        X2 = re / ta
        X3 = ebit / ta
        X4 = market_cap / tl if tl > 0 else 0
        X5 = rev / ta

        if use_zpp:
            z = 6.56 * X1 + 3.26 * X2 + 6.72 * X3 + 1.05 * X4
        else:
            z = 1.2 * X1 + 1.4 * X2 + 3.3 * X3 + 0.6 * X4 + 1.0 * X5

        return round(z, 2), _classify_altman(z, use_zpp)

    except Exception as e:
        logger.debug(f"{symbol}: Altman falló: {e}")
        return None, "N/A"


def _classify_altman(z: float, use_zpp: bool) -> str:
    if use_zpp:
        if z > 2.6:   return "SAFE"
        if z >= 1.1:  return "GREY"
        return "DISTRESS"
    else:
        if z > 2.99:  return "SAFE"
        if z >= 1.81: return "GREY"
        return "DISTRESS"


def get_website(info, symbol):
    def _fmp():
        prof = fmp_profile(fmp_ticker(symbol))
        return prof.get("website") if prof else None
    def _finn():
        data = finn_get("/stock/profile2", {"symbol": symbol})
        if data:
            return data.get("weburl")
        return None
    return fetch_with_fallbacks("Website", info.get("website"), ("FMP", _fmp), ("Finnhub", _finn)) or "N/A"

def get_earnings_history(ticker_yf, symbol):
    try:
        eh = ticker_yf.earnings_history
        if eh is not None and not eh.empty and "surprisePercent" in eh.columns:
            clean = eh.head(12)["surprisePercent"].dropna().tolist()
            if clean:
                return clean
    except Exception:
        pass
    try:
        data = finn_get("/stock/earnings", {"symbol": symbol, "limit": 12})
        if data and isinstance(data, list):
            surprises = []
            for d in data:
                actual = d.get("actual")
                est    = d.get("estimate")
                if actual is not None and est and est != 0:
                    surprises.append((actual - est) / abs(est))
            if surprises:
                return surprises
    except Exception:
        pass
    try:
        data = fmp_get(f"/earnings-surprises/{fmp_ticker(symbol)}")
        if data and isinstance(data, list):
            surprises = []
            for d in data[:12]:
                actual = d.get("actualEarningResult")
                est    = d.get("estimatedEarning")
                if actual is not None and est and est != 0:
                    surprises.append((actual - est) / abs(est))
            if surprises:
                return surprises
    except Exception:
        pass
    return None

def get_revenue_estimate(ticker_yf, symbol):
    try:
        df = ticker_yf.revenue_estimate
        if not df.empty and df.shape[0] > 3:
            return df.iloc[3, 0]
    except Exception:
        pass
    try:
        data = finn_get("/stock/revenue-estimate", {"symbol": symbol, "freq": "annual"})
        if data and "revenueEstimate" in data:
            ests = data["revenueEstimate"]
            if len(ests) > 1:
                return ests[1].get("revenueAvg")
    except Exception:
        pass
    try:
        data = fmp_get(f"/analyst-estimates/{fmp_ticker(symbol)}", params={"limit": 2, "period": "annual"})
        if data and isinstance(data, list) and len(data) >= 2:
            return data[1].get("estimatedRevenueAvg")
    except Exception:
        pass
    return None

def get_eps_estimate(ticker_yf, symbol):
    try:
        df = ticker_yf.earnings_estimate
        if not df.empty and df.shape[0] > 3:
            return df.iloc[3, 0]
    except Exception:
        pass
    try:
        data = finn_get("/stock/eps-estimate", {"symbol": symbol, "freq": "annual"})
        if data and "epsEstimate" in data:
            ests = data["epsEstimate"]
            if len(ests) > 1:
                return ests[1].get("epsAvg")
    except Exception:
        pass
    try:
        data = fmp_get(f"/analyst-estimates/{fmp_ticker(symbol)}", params={"limit": 2})
        if data and isinstance(data, list) and len(data) >= 2:
            return data[1].get("estimatedEpsAvg")
    except Exception:
        pass
    return None

def get_total_cash(info, symbol):
    def _fmp():
        data = fmp_get_cached(f"/balance-sheet-statement/{fmp_ticker(symbol)}", params={"limit": 1})
        if data and isinstance(data, list) and data:
            return data[0].get("cashAndCashEquivalents")
        return None
    def _av():
        data = av_get_cached("BALANCE_SHEET", symbol)
        if data and "annualReports" in data and data["annualReports"]:
            return float(data["annualReports"][0].get("cashAndCashEquivalentsAtCarryingValue", 0) or 0)
        return None
    return fetch_with_fallbacks("Total Cash", info.get("totalCash"), ("FMP", _fmp), ("AlphaVantage", _av)) or 0

def get_earning_estimate_avg(ticker_yf, symbol):
    try:
        df = ticker_yf.earnings_estimate
        if not df.empty:
            return df.iloc[0, 0]
    except Exception:
        pass
    try:
        data = finn_get("/stock/eps-estimate", {"symbol": symbol, "freq": "annual"})
        if data and "epsEstimate" in data and data["epsEstimate"]:
            return data["epsEstimate"][0].get("epsAvg")
    except Exception:
        pass
    return None

# ==============================================================
# 🎯 WINSORIZACIÓN DE OUTLIERS
# ==============================================================

def winsorize(values: List[float], lower_pct: float = 0.05, upper_pct: float = 0.95) -> List[float]:
    if not values or len(values) < 3:
        return values
    arr = np.array(values, dtype=float)
    lower = np.percentile(arr, lower_pct * 100)
    upper = np.percentile(arr, upper_pct * 100)
    return np.clip(arr, lower, upper).tolist()

# ==============================================================
# ⚙️ CONFIGURACIÓN POR SECTOR
# ==============================================================

SECTOR_CONFIG = {
    "Technology": {
        "weights": {"precio_objetivo": 0.12, "crecimiento": 0.28, "tendencia": 0.08, "consistencia": 0.15, "valoracion": 0.18, "soportes": 0.05, "williams": 0.04, "volumen": 0.10},
        "thresholds": {"fcf_yield_min": 0.025, "debt_ebitda_max": 2.0, "peg_target": 1.5, "forward_pe_max": 30},
    },
    "Financial Services": {
        "ignore_ebitda": True, "use_roe": True,
        "weights": {"precio_objetivo": 0.18, "crecimiento": 0.12, "tendencia": 0.10, "consistencia": 0.18, "valoracion": 0.22, "soportes": 0.08, "williams": 0.04, "volumen": 0.08},
        "thresholds": {"fcf_yield_min": 0.04, "debt_ebitda_max": 999, "roe_min": 0.10, "pb_max": 2.0},
    },
    "Healthcare": {
        "weights": {"precio_objetivo": 0.15, "crecimiento": 0.15, "tendencia": 0.08, "consistencia": 0.20, "valoracion": 0.18, "soportes": 0.08, "williams": 0.06, "volumen": 0.10},
        "thresholds": {"fcf_yield_min": 0.035, "debt_ebitda_max": 3.0, "pe_max": 25},
    },
    "Energy": {
        "weights": {"precio_objetivo": 0.10, "crecimiento": 0.10, "tendencia": 0.15, "consistencia": 0.10, "valoracion": 0.25, "soportes": 0.12, "williams": 0.08, "volumen": 0.10},
        "thresholds": {"fcf_yield_min": 0.08, "debt_ebitda_max": 2.5, "ev_ebitda_max": 8.0},
    },
    "Real Estate": {
        "use_ffo": True, "ignore_ebitda": True,
        "weights": {"precio_objetivo": 0.12, "crecimiento": 0.10, "tendencia": 0.12, "consistencia": 0.15, "valoracion": 0.25, "soportes": 0.10, "williams": 0.06, "volumen": 0.10},
        "thresholds": {"fcf_yield_min": 0.04, "debt_ebitda_max": 6.0, "p_ffo_max": 20, "dividend_yield_min": 0.03},
    },
    "Utilities": {
        "weights": {"precio_objetivo": 0.10, "crecimiento": 0.08, "tendencia": 0.12, "consistencia": 0.20, "valoracion": 0.22, "soportes": 0.10, "williams": 0.08, "volumen": 0.10},
        "thresholds": {"fcf_yield_min": 0.04, "debt_ebitda_max": 5.0, "dividend_yield_min": 0.03, "pe_max": 20},
    },
    "Consumer Cyclical": {
        "weights": {"precio_objetivo": 0.15, "crecimiento": 0.18, "tendencia": 0.12, "consistencia": 0.12, "valoracion": 0.18, "soportes": 0.10, "williams": 0.07, "volumen": 0.08},
        "thresholds": {"fcf_yield_min": 0.035, "debt_ebitda_max": 3.0, "pe_max": 25},
    },
    "Consumer Defensive": {
        "weights": {"precio_objetivo": 0.12, "crecimiento": 0.10, "tendencia": 0.08, "consistencia": 0.22, "valoracion": 0.20, "soportes": 0.10, "williams": 0.08, "volumen": 0.10},
        "thresholds": {"fcf_yield_min": 0.035, "debt_ebitda_max": 3.0, "dividend_yield_min": 0.025, "pe_max": 22},
    },
    "Industrials": {
        "weights": {"precio_objetivo": 0.15, "crecimiento": 0.15, "tendencia": 0.12, "consistencia": 0.15, "valoracion": 0.18, "soportes": 0.10, "williams": 0.07, "volumen": 0.08},
        "thresholds": {"fcf_yield_min": 0.04, "debt_ebitda_max": 3.5, "pe_max": 22},
    },
    "Communication Services": {
        "weights": {"precio_objetivo": 0.12, "crecimiento": 0.18, "tendencia": 0.10, "consistencia": 0.15, "valoracion": 0.20, "soportes": 0.08, "williams": 0.07, "volumen": 0.10},
        "thresholds": {"fcf_yield_min": 0.03, "debt_ebitda_max": 3.5, "pe_max": 20},
    },
    "Basic Materials": {
        "weights": {"precio_objetivo": 0.10, "crecimiento": 0.10, "tendencia": 0.15, "consistencia": 0.10, "valoracion": 0.25, "soportes": 0.12, "williams": 0.08, "volumen": 0.10},
        "thresholds": {"fcf_yield_min": 0.06, "debt_ebitda_max": 2.5, "ev_ebitda_max": 10},
    },
    "default": {
        "weights": {"precio_objetivo": 0.15, "crecimiento": 0.15, "tendencia": 0.10, "consistencia": 0.15, "valoracion": 0.20, "soportes": 0.10, "williams": 0.05, "volumen": 0.10},
        "thresholds": {"fcf_yield_min": 0.04, "debt_ebitda_max": 3.0},
    }
}

def get_sector_config(sector: str) -> dict:
    sector = sector.lower().strip()
    aliases = {
        "reit": "Real Estate", "real estate": "Real Estate", "reits": "Real Estate",
        "financial": "Financial Services", "financials": "Financial Services", "bank": "Financial Services", "banks": "Financial Services",
        "tech": "Technology", "information technology": "Technology",
        "health": "Healthcare", "health care": "Healthcare", "pharma": "Healthcare", "biotech": "Healthcare",
        "energy": "Energy", "oil": "Energy", "gas": "Energy",
        "utilities": "Utilities", "utility": "Utilities",
        "consumer cyclical": "Consumer Cyclical", "consumer discretionary": "Consumer Cyclical",
        "consumer defensive": "Consumer Defensive", "consumer staples": "Consumer Defensive",
        "industrials": "Industrials", "industrial": "Industrials",
        "communication": "Communication Services", "communication services": "Communication Services", "telecom": "Communication Services", "telecommunications": "Communication Services",
        "materials": "Basic Materials", "basic materials": "Basic Materials",
    }
    if sector in aliases:
        return SECTOR_CONFIG[aliases[sector]]
    for key, config in SECTOR_CONFIG.items():
        if key.lower() in sector or sector in key.lower():
            return config
    return SECTOR_CONFIG["default"]

# ==============================================================
# 📊 SISTEMA DE SCORING (0-100 por principio, 0-100 final)
# ==============================================================

def safe_float(val, default=0.0):
    try:
        if isinstance(val, str):
            val = val.replace("$", "").replace(",", "").replace("%", "").strip()
        return float(val)
    except (TypeError, ValueError):
        return default

def score_precio_objetivo(current_price: float, target_price: float, analyst_count: int) -> float:
    if not target_price or not current_price or current_price <= 0:
        return 50.0
    upside = (target_price - current_price) / current_price
    confidence = min(analyst_count / 10, 1.0)
    raw_score = 50 + (upside * 200)
    return max(0, min(100, raw_score * confidence + 50 * (1 - confidence)))

def score_crecimiento(rev_growth: float, gross_margin: float, operating_margin: float, momentum: str) -> float:
    score = 50.0
    rev_growth = safe_float(rev_growth)
    gross_margin = safe_float(gross_margin)
    operating_margin = safe_float(operating_margin)
    if rev_growth > 0.20: score += 25
    elif rev_growth > 0.10: score += 15
    elif rev_growth > 0.05: score += 5
    elif rev_growth < 0: score -= 15
    if gross_margin > 0.50: score += 10
    elif gross_margin > 0.30: score += 5
    if operating_margin > 0.20: score += 10
    elif operating_margin > 0.10: score += 5
    if momentum == "ACELERANDO": score += 5
    elif momentum == "DESACELERANDO": score -= 5
    return max(0, min(100, score))

def score_tendencia(sma_trend: str, vol_atr: float) -> float:
    trend_scores = {"ALCISTA FUERTE": 95, "ALCISTA": 80, "LATERAL": 50, "BAJISTA": 30, "BAJISTA FUERTE": 15}
    base = trend_scores.get(sma_trend, 50)
    vol_atr = safe_float(vol_atr)
    if vol_atr and vol_atr > 0.05:
        base -= 5
    return max(0, min(100, base))

def score_consistencia(beat_rate: float, weighted_cons: float, surprise_trend: str, worst_miss: float) -> float:
    score = 50.0
    beat_rate = safe_float(beat_rate)
    weighted_cons = safe_float(weighted_cons)
    worst_miss = safe_float(worst_miss)
    if beat_rate > 0.85: score += 25
    elif beat_rate > 0.70: score += 15
    elif beat_rate > 0.50: score += 5
    else: score -= 10
    if weighted_cons > 1.0: score += 15
    elif weighted_cons > 0.5: score += 5
    elif weighted_cons < 0: score -= 10
    if "MEJORANDO" in str(surprise_trend): score += 5
    elif "DETERIORANDO" in str(surprise_trend): score -= 5
    if worst_miss and worst_miss < -0.20: score -= 10
    return max(0, min(100, score))

def score_valoracion(peg: float, forward_pe: float, fcf_yield: float, interest_coverage: float,
                     debt_ebitda: float, fcf_growth: float, sector_cfg: dict) -> float:
    score = 50.0
    peg = safe_float(peg)
    forward_pe = safe_float(forward_pe)
    fcf_yield = safe_float(fcf_yield)
    interest_coverage = safe_float(interest_coverage)
    debt_ebitda = safe_float(debt_ebitda, 999)
    fcf_growth = safe_float(fcf_growth)
    if peg and peg < 1.0: score += 15
    elif peg and peg < 1.5: score += 5
    elif peg and peg > 2.5: score -= 10
    if forward_pe and forward_pe < 15: score += 10
    elif forward_pe and forward_pe > 30: score -= 10
    min_fcf = sector_cfg["thresholds"]["fcf_yield_min"]
    if fcf_yield and fcf_yield > min_fcf + 0.02: score += 15
    elif fcf_yield and fcf_yield > min_fcf: score += 5
    elif fcf_yield and fcf_yield < 0.01: score -= 10
    if interest_coverage and interest_coverage > 5: score += 5
    elif interest_coverage and interest_coverage < 1: score -= 10
    max_debt = sector_cfg["thresholds"]["debt_ebitda_max"]
    if debt_ebitda < max_debt * 0.5: score += 10
    elif debt_ebitda > max_debt: score -= 15
    if fcf_growth and fcf_growth > 0.20: score += 10
    elif fcf_growth and fcf_growth < 0: score -= 5
    return max(0, min(100, score))

def score_soportes_pro(dist_support, dist_resistance, posicion_sr, 
                       fuerza_soporte=0, fuerza_resistencia=0, 
                       atr_threshold=0.02,
                       nearest_support=0,
                       nearest_resistance=0,
                       pivot_strength_support=0,
                       pivot_strength_resist=0,
                       volume_at_support=0,
                       volume_at_resist=0,
                       recency_support=999,
                       recency_resist=999,
                       num_touches_support=0,
                       num_touches_resist=0,
                       fib_proximity=1.0,
                       trend_alignment=0) -> float:
    """
    Scoring avanzado de Soportes/Resistencias que refleja:
    - Peso temporal (decaimiento exponencial en calc_levels_pro)
    - Volumen histórico en el nivel (más volumen = más testeado/fuerte)
    - Pivotes locales confirmados (find_peaks de scipy)
    - Recencia del último toque (más reciente = más relevante)
    - Número de toques históricos (más toques = nivel más respetado)
    - Proximidad a niveles Fibonacci clave
    - Alineación con tendencia de SMA 200
    - Fuerza de clustering ponderado (volumen + tiempo)
    """
    score = 50.0
    
    # Normalizar inputs
    dist_support = safe_float(dist_support, 1.0)
    dist_resistance = safe_float(dist_resistance, 1.0)
    fuerza_soporte = safe_float(fuerza_soporte, 0)
    fuerza_resistencia = safe_float(fuerza_resistencia, 0)
    atr_threshold = safe_float(atr_threshold, 0.02)
    nearest_support = safe_float(nearest_support, 0)
    nearest_resistance = safe_float(nearest_resistance, 0)
    pivot_strength_support = safe_float(pivot_strength_support, 0)
    pivot_strength_resist = safe_float(pivot_strength_resist, 0)
    volume_at_support = safe_float(volume_at_support, 0)
    volume_at_resist = safe_float(volume_at_resist, 0)
    recency_support = safe_float(recency_support, 999)
    recency_resist = safe_float(recency_resist, 999)
    num_touches_support = safe_float(num_touches_support, 0)
    num_touches_resist = safe_float(num_touches_resist, 0)
    fib_proximity = safe_float(fib_proximity, 1.0)
    trend_alignment = safe_float(trend_alignment, 0)
    
    # Zona de influencia: 2x ATR (donde el nivel es "relevante")
    influence_zone = atr_threshold * 2
    
    # ============================================================
    # 1. SOPORTE — Oportunidad de compra
    # ============================================================
    if dist_support < influence_zone and nearest_support > 0:
        # Base: cercanía × fuerza del clustering
        base_opportunity = (1 - dist_support / influence_zone) * (fuerza_soporte / 100)
        
        # Multiplicador de pivote: un mínimo local confirmado vale 1.5x
        pivot_multiplier = 1.0
        if pivot_strength_support > 80:
            pivot_multiplier = 2.0  # Pivote muy fuerte
        elif pivot_strength_support > 60:
            pivot_multiplier = 1.5  # Pivote fuerte
        elif pivot_strength_support > 30:
            pivot_multiplier = 1.2  # Pivote moderado
            
        # Multiplicador de volumen: mucho volumen en el nivel = más testeado
        volume_multiplier = 1.0
        if volume_at_support > 2.5:
            volume_multiplier = 1.4  # Volumen extremo
        elif volume_at_support > 1.5:
            volume_multiplier = 1.2  # Volumen alto
        elif volume_at_support > 0.8:
            volume_multiplier = 1.05  # Volumen normal+
            
        # Bonus por recencia (toque en últimos 30 días)
        recency_bonus = 0
        if recency_support < 5:
            recency_bonus = 5  # Toque hace muy poco = nivel "fresco"
        elif recency_support < 15:
            recency_bonus = 3
        elif recency_support < 30:
            recency_bonus = 1
            
        # Bonus por múltiples toques (nivel históricamente respetado)
        touches_bonus = 0
        if num_touches_support >= 5:
            touches_bonus = 5  # Nivel muy testeado
        elif num_touches_support >= 3:
            touches_bonus = 3
        elif num_touches_support >= 2:
            touches_bonus = 1
            
        # Calcular bonus total de soporte
        support_bonus = base_opportunity * 25 * pivot_multiplier * volume_multiplier
        support_bonus += recency_bonus + touches_bonus
        
        score += min(support_bonus, 35)  # Cap a +35 para evitar sobrepeso
        
    # ============================================================
    # 2. RESISTENCIA — Riesgo de venta
    # ============================================================
    if dist_resistance < influence_zone and nearest_resistance > 0:
        # Base: cercanía × fuerza del clustering
        base_risk = (1 - dist_resistance / influence_zone) * (fuerza_resistencia / 100)
        
        # Multiplicador de pivote
        pivot_multiplier = 1.0
        if pivot_strength_resist > 80:
            pivot_multiplier = 2.0
        elif pivot_strength_resist > 60:
            pivot_multiplier = 1.5
        elif pivot_strength_resist > 30:
            pivot_multiplier = 1.2
            
        # Multiplicador de volumen
        volume_multiplier = 1.0
        if volume_at_resist > 2.5:
            volume_multiplier = 1.4
        elif volume_at_resist > 1.5:
            volume_multiplier = 1.2
        elif volume_at_resist > 0.8:
            volume_multiplier = 1.05
            
        # Penalidad por recencia
        recency_penalty = 0
        if recency_resist < 5:
            recency_penalty = 4  # Rechazo reciente = riesgo inmediato
        elif recency_resist < 15:
            recency_penalty = 2
        elif recency_resist < 30:
            recency_penalty = 1
            
        # Penalidad por múltiples rechazos
        touches_penalty = 0
        if num_touches_resist >= 5:
            touches_penalty = 4  # Resistencia muy fuerte
        elif num_touches_resist >= 3:
            touches_penalty = 2
        elif num_touches_resist >= 2:
            touches_penalty = 1
            
        # Calcular penalidad total de resistencia
        resist_penalty = base_risk * 20 * pivot_multiplier * volume_multiplier
        resist_penalty += recency_penalty + touches_penalty
        
        score -= min(resist_penalty, 30)  # Cap a -30, resistencia pesa menos que soporte
        
    # ============================================================
    # 3. FIBONACCI — Niveles clave de confluencia
    # ============================================================
    if fib_proximity < 0.3:  # Muy cerca de un Fibonacci (0.236, 0.382, 0.5, 0.618, 0.786)
        fib_bonus = 0
        if fib_proximity < 0.05:   # Prácticamente en el nivel
            fib_bonus = 6
        elif fib_proximity < 0.15:  # Muy cerca
            fib_bonus = 4
        elif fib_proximity < 0.3:   # Cerca
            fib_bonus = 2
            
        # Bonus extra si coincide con soporte/resistencia
        if dist_support < influence_zone or dist_resistance < influence_zone:
            fib_bonus *= 1.5  # Confluencia S/R + Fibonacci = muy fuerte
            
        score += fib_bonus
        
    # ============================================================
    # 4. ALINEACIÓN CON TENDENCIA — Contexto de mercado
    # ============================================================
    # En tendencia alcista, soporte fuerte = doble confirmación alcista
    # En tendencia bajista, resistencia fuerte = confirmación bajista
    
    if trend_alignment > 0.3:  # Tendencia alcista
        if dist_support < atr_threshold and fuerza_soporte > 50:
            score += 5  # Comprar en soporte con tendencia alcista = alta probabilidad
        if dist_resistance < atr_threshold and "Rompimiento" in str(posicion_sr):
            score += 8  # Breakout de resistencia en tendencia alcista = muy bullish
            
    elif trend_alignment < -0.3:  # Tendencia bajista
        if dist_resistance < atr_threshold and fuerza_resistencia > 50:
            score -= 5  # Vender en resistencia con tendencia bajista = alta probabilidad
        if dist_support < atr_threshold and "Rompimiento" in str(posicion_sr):
            score -= 8  # Breakdown de soporte en tendencia bajista = muy bearish
            
    # ============================================================
    # 5. RANGO COMPRIMIDO — Volatilidad expansion incoming
    # ============================================================
    if "Rango comprimido" in str(posicion_sr):
        # No es ni bueno ni malo per se — es preparación para movimiento grande
        # Pero el lado correcto del rango importa
        if dist_support < dist_resistance:
            score += 3  # Más cerca de soporte = sesgo alcista en breakout
        else:
            score -= 3  # Más cerca de resistencia = sesgo bajista en breakdown
            
    # ============================================================
    # 6. ROMPIENTOS — Cambios de estructura
    # ============================================================
    if "Rompimiento al alza" in str(posicion_sr):
        # Breakout alcista: depende de volumen y tendencia
        breakout_bonus = 15
        if trend_alignment > 0:
            breakout_bonus += 8  # Breakout con tendencia = muy fuerte
        if volume_at_support > 1.5 or volume_at_resist > 1.5:
            breakout_bonus += 5  # Breakout con volumen = confirmado
        score += breakout_bonus
        
    elif "Rompimiento bajista" in str(posicion_sr):
        breakdown_penalty = 15
        if trend_alignment < 0:
            breakdown_penalty += 8
        if volume_at_support > 1.5 or volume_at_resist > 1.5:
            breakdown_penalty += 5
        score -= breakdown_penalty
        
    # ============================================================
    # 7. AJUSTE POR POSICIÓN RELATIVA EN EL RANGO
    # ============================================================
    # Si está en el 20% inferior del rango 200d = más cerca de soporte histórico
    # Si está en el 80% superior = más cerca de resistencia histórica
    if "Más cerca de soporte" in str(posicion_sr):
        score += 2
    elif "Más cerca de resistencia" in str(posicion_sr):
        score -= 2
        
    return max(0, min(100, score))


def score_williams_pro(wr_current, wr_daily, wr_1w, wr_2w,
                       signal_strength, divergence_signal, divergence_strength,
                       combined_signal, combined_strength,
                       volume_ratio, obv_trend, trend_alignment) -> float:
    """
    Score P7 mejorado que integra:
    - Williams %R adaptativo (no fijo 14 semanas)
    - Divergencias precio-Williams
    - Múltiples timeframes coordinados
    - Fuerza de señal con volumen
    - Contexto de tendencia y OBV
    """
    score = 50.0
    
    # 1. Base: posición del Williams %R current (0-30 puntos)
    wr_current = safe_float(wr_current)
    if wr_current < -90:      score += 15  # Sobreventa extrema
    elif wr_current < -80:    score += 12  # Sobreventa
    elif wr_current < -70:    score += 8   # Cerca sobreventa
    elif wr_current > -10:    score -= 15  # Sobrecompra extrema
    elif wr_current > -20:    score -= 12  # Sobrecompra
    elif wr_current > -30:    score -= 8   # Cerca sobrecompra
    
    # 2. Divergencias (0-25 puntos)
    if "ALCISTA" in str(divergence_signal):
        score += min(25, divergence_strength / 4)
    elif "BAJISTA" in str(divergence_signal):
        score -= min(25, divergence_strength / 4)
    
    # 3. Señal combinada multi-timeframe (0-20 puntos)
    if "ALCISTA FUERTE" in str(combined_signal):
        score += 20
    elif "ALCISTA" in str(combined_signal):
        score += 12
    elif "BAJISTA FUERTE" in str(combined_signal):
        score -= 20
    elif "BAJISTA" in str(combined_signal):
        score -= 12
    
    # 4. Fuerza de señal con volumen (0-15 puntos)
    signal_strength = safe_float(signal_strength, 0)
    if wr_current < -60:  # Solo en sobreventa
        score += min(15, signal_strength / 7)
    elif wr_current > -40:  # Solo en sobrecompra
        score -= min(15, signal_strength / 7)
    
    # 5. Confirmación con OBV (0-10 puntos)
    if obv_trend == "ACUMULACIÓN" and wr_current < -60:
        score += 10
    elif obv_trend == "DISTRIBUCIÓN" and wr_current > -40:
        score -= 10
    
    # 6. Contexto de tendencia (0-10 puntos)
    trend_alignment = safe_float(trend_alignment, 0)
    if trend_alignment > 0.3 and wr_current < -60:
        score += 10  # Pullback en tendencia alcista = oportunidad
    elif trend_alignment < -0.3 and wr_current > -40:
        score -= 10  # Rebote en tendencia bajista = trampa
    
    # 7. Momentum del Williams (cambio reciente)
    wr_1w = safe_float(wr_1w)
    wr_2w = safe_float(wr_2w)
    if wr_1w < -80 and wr_current > wr_1w + 5:
        score += 5  # Saliendo de sobreventa = momentum alcista
    elif wr_1w > -20 and wr_current < wr_1w - 5:
        score -= 5  # Saliendo de sobrecompra = momentum bajista
    
    return max(0, min(100, score))

def score_volumen(vol_ratio: float, obv_trend: str, price_vol_div: str, mfi_level: str) -> float:
    score = 50.0
    vol_ratio = safe_float(vol_ratio)
    if vol_ratio and vol_ratio > 2.0: score += 10
    elif vol_ratio and vol_ratio > 1.5: score += 5
    if str(obv_trend) == "ACUMULACIÓN": score += 10
    elif str(obv_trend) == "DISTRIBUCIÓN": score -= 10
    if "ALCISTA" in str(price_vol_div): score += 10
    elif "BAJISTA" in str(price_vol_div): score -= 10
    if str(mfi_level) == "SOBREVENDIDO": score += 5
    elif str(mfi_level) == "SOBRECOMPRADO": score -= 5
    return max(0, min(100, score))


# ══════════════════════════════════════════════════════════════
# 🔬 NORMALIZACIÓN POR SECTOR (Sprint 2)
# Un score de 70 en Tech ≠ 70 en Utilities. Convertimos a z-score
# intra-sector y luego a escala 0-100 comparable.
# ══════════════════════════════════════════════════════════════

_PRINCIPLE_SCORE_KEYS = [
    'Score_Precio', 'Score_Crecimiento', 'Score_Tendencia',
    'Score_Consistencia', 'Score_Valoracion', 'Score_Soportes',
    'Score_Williams', 'Score_Volumen',
]

# Mapping score_key → weight_key en sector_cfg['weights']
_SCORE_TO_WEIGHT_KEY = {
    'Score_Precio':       'precio_objetivo',
    'Score_Crecimiento':  'crecimiento',
    'Score_Tendencia':    'tendencia',
    'Score_Consistencia': 'consistencia',
    'Score_Valoracion':   'valoracion',
    'Score_Soportes':     'soportes',
    'Score_Williams':     'williams',
    'Score_Volumen':      'volumen',
}



def normalize_scores_by_sector(
    ticker_results: Dict[int, Tuple[str, dict, list]],
    min_peers: int = 3,              # ← CAMBIO: antes 5, ahora 3
    blend_weight: float = 0.5,       # ← NUEVO: peso del raw en el blend
) -> Dict[str, int]:
    """
    Normaliza los Score_* de cada ticker contra sus pares de sector.

    Para cada sector con >= min_peers tickers:
      - Calcula mean y std de cada Score_* intra-sector
      - Convierte a z-score: z = (x - mean) / std
      - Mapea a 0-100: norm_z = 50 + 20*z  (z=±2.5 → 0/100)
      - BLEND: final = blend_weight*raw + (1-blend_weight)*norm_z
      - Sobrescribe el Score_* en results

    El blend evita que la normalización sea demasiado agresiva cuando
    los tickers del sector están muy correlacionados (típico en Tech).

    Sectores con < min_peers tickers NO se normalizan (raw scores).

    Devuelve: dict[sector] = n_tickers_normalizados
    """
    sector_to_indices: Dict[str, List[int]] = defaultdict(list)
    for idx, (_, res, _) in ticker_results.items():
        sector = str(res.get('Sector', 'N/A')).strip() or 'N/A'
        sector_to_indices[sector].append(idx)

    stats: Dict[str, int] = {}

    for sector, indices in sector_to_indices.items():
        if len(indices) < min_peers:
            stats[sector] = 0
            continue

        for score_key in _PRINCIPLE_SCORE_KEYS:
            values = np.array([
                safe_float(ticker_results[i][1].get(score_key, 50))
                for i in indices
            ], dtype=float)

            mean = float(values.mean())
            std  = float(values.std())

            if std < 1e-6:
                # Sin varianza → todos iguales, no normalizamos
                continue

            # z-score intra-sector
            z = (values - mean) / std

            # Normalización pura (z → 0-100)
            normalized_raw = 50.0 + 20.0 * z

            # ── BLEND 50/50: mezcla raw + normalizado ──
            blended = blend_weight * values + (1.0 - blend_weight) * normalized_raw
            normalized = np.clip(blended, 0.0, 100.0)

            for k, idx in enumerate(indices):
                ticker_results[idx][1][score_key] = round(float(normalized[k]), 2)

        stats[sector] = len(indices)

    return stats



def compute_final_score(
    scores: Dict[str, float],
    weights: Dict[str, float],
    risk_cap: float = 100.0,
    dispersion_penalty_factor: float = 0.15,
    dispersion_penalty_max: float = 15.0,
) -> Tuple[float, str, float]:
    """
    Combina los 8 scores ponderados con:
      1. Media ponderada por sector
      2. Penalización por dispersión (consistencia)
      3. Cap por riesgo catastrófico

    Retorna: (final_score, grade, dispersion_penalty)
    """
    total_weight = sum(weights.values())
    if total_weight == 0:
        return 50.0, "C", 0.0

    weighted = sum(scores.get(k, 50) * weights.get(k, 0) for k in weights) / total_weight

    # ── Penalización por dispersión ──
    # Un ticker con scores [100, 0, 100, 0...] es MÁS INCIERTO que uno
    # con [50, 50, 50, 50...], aunque ambos tengan media 50.
    principle_values = [scores.get(k, 50) for k in weights]
    dispersion = float(np.std(principle_values)) if len(principle_values) > 1 else 0.0
    penalty = min(dispersion * dispersion_penalty_factor, dispersion_penalty_max)

    score_after_dispersion = weighted - penalty

    # ── Cap por riesgo catastrófico ──
    final_score = min(score_after_dispersion, risk_cap)
    final_score = max(0.0, final_score)

    # ── Grade ──
    if   final_score >= 90: grade = "A+"
    elif final_score >= 80: grade = "A"
    elif final_score >= 70: grade = "B+"
    elif final_score >= 60: grade = "B"
    elif final_score >= 50: grade = "C+"
    elif final_score >= 40: grade = "C"
    elif final_score >= 30: grade = "D"
    else:                   grade = "F"

    return round(final_score, 2), grade, round(penalty, 2)


# ══════════════════════════════════════════════════════════════
# 🚨 VETO POR RIESGO CATASTRÓFICO (Sprint 2)
# Ciertas combinaciones de métricas deben CAPEAR el score final,
# no solo restar puntos. Una empresa con Debt/EBITDA = 12 quiebra
# en recesión, sin importar lo bonito del chart.
# ══════════════════════════════════════════════════════════════

def apply_risk_caps(results: dict, sector_cfg: dict) -> Tuple[float, List[str]]:
    """
    Devuelve (cap, razones). El cap es el techo máximo del score final.
    Si no hay riesgo, cap = 100.

    Reglas (todas aditivas — se toma el cap MÁS restrictivo):
      - Debt/EBITDA > 8  → cap 35
      - Interest Coverage < 1.5 → cap 30
      - FCF Yield < -5% → cap 40
      - Altman Z < 1.81 (distress) → cap 40
      - Equity negativo → cap 30
      - Piotroski ≤ 2 → cap 45
    """
    cap = 100.0
    reasons: List[str] = []

    # ── 1. Debt/EBITDA ──
    de_str = results.get('Debt/EBITDA', 'N/A')
    de = safe_float(de_str, 999)
    if de != 999 and de > 8:
        cap = min(cap, 35.0)
        reasons.append(f"DEUDA_EXTREMA(DE={de:.1f})")

    # ── 2. Interest Coverage ──
    ic = safe_float(results.get('Interest Coverage', 999), 999)
    if ic != 999 and ic < 1.5:
        cap = min(cap, 30.0)
        reasons.append(f"COBERTURA_INSUFICIENTE(IC={ic:.2f})")

    # ── 3. FCF Yield ──
    fcf_y = safe_float(results.get('FCF Yield', 0), 0)
    if fcf_y < -0.05:
        cap = min(cap, 40.0)
        reasons.append(f"FCF_NEGATIVO({fcf_y:.2%})")

    # ── 4. Altman Z ──
    az = safe_float(results.get('Altman Z-Score', 999), 999)
    if az != 999 and az < 1.81:
        cap = min(cap, 40.0)
        reasons.append(f"DISTRESS_ALTMAN(Z={az:.2f})")

    # ── 5. Equity negativo ──
    eq = safe_float(results.get('_total_equity', 0), 0)
    if eq < 0:
        cap = min(cap, 30.0)
        reasons.append("EQUITY_NEGATIVO")

    # ── 6. Piotroski ──
    f_score = safe_float(results.get('Piotroski F-Score', -1), -1)
    if 0 <= f_score <= 2:
        cap = min(cap, 45.0)
        reasons.append(f"PIOTROSKI_BAJO(F={int(f_score)})")

    return cap, reasons


# ==============================================================
# 📊 RANGOS EN GOOGLE SHEETS
# ==============================================================
ticker_range = f'A{START_ROW}:A{END_ROW}'

ranges = {
    'Target Mean Price': f'B{START_ROW}:B{END_ROW}',
    'Price Actual': f'C{START_ROW}:C{END_ROW}',
    'Analyst Count': f'E{START_ROW}:E{END_ROW}',
    'Target Dispersion': f'F{START_ROW}:F{END_ROW}',
    'Earning Estimate AVG': f'G{START_ROW}:G{END_ROW}',
    'Rev_Growth_YoY': f'H{START_ROW}:H{END_ROW}',
    'Gross_Margin': f'I{START_ROW}:I{END_ROW}',
    'Operating_Margin': f'K{START_ROW}:K{END_ROW}',
    'Growth_Momentum': f'L{START_ROW}:L{END_ROW}',
    'SMA_200': f'M{START_ROW}:M{END_ROW}',
    'SMA_Trend': f'N{START_ROW}:N{END_ROW}',
    'Volatility_ATR': f'O{START_ROW}:O{END_ROW}',
    'Weighted Consistency': f'Q{START_ROW}:Q{END_ROW}',
    'Beat Rate': f'R{START_ROW}:R{END_ROW}',
    'Recent 4Q Avg': f'S{START_ROW}:S{END_ROW}',
    'Revenue Surprise 4Q': f'T{START_ROW}:T{END_ROW}',
    'Surprise Trend': f'U{START_ROW}:U{END_ROW}',
    'Earnings Window': f'V{START_ROW}:V{END_ROW}',
    'Worst Miss': f'W{START_ROW}:W{END_ROW}',
    'PEG': f'Y{START_ROW}:Y{END_ROW}',
    'Interest Coverage': f'Z{START_ROW}:Z{END_ROW}',
    'Forward PE': f'AA{START_ROW}:AA{END_ROW}',
    'FCF Yield': f'AC{START_ROW}:AC{END_ROW}',
    'FCF Growth YoY': f'AD{START_ROW}:AD{END_ROW}',
    'FCF/NI Ratio': f'AE{START_ROW}:AE{END_ROW}',
    'FCF Margin': f'AF{START_ROW}:AF{END_ROW}',
    'Total Cash': f'AI{START_ROW}:AI{END_ROW}',
    'Operating Expense TTM': f'AJ{START_ROW}:AJ{END_ROW}',
    'Total Debt (mrq)': f'AN{START_ROW}:AN{END_ROW}',
    'Interest Expense': f'AO{START_ROW}:AO{END_ROW}',
    'Debt/Equity': f'AQ{START_ROW}:AQ{END_ROW}',
    'Debt/EBITDA': f'AR{START_ROW}:AR{END_ROW}',
    'Years to Pay Debt': f'AS{START_ROW}:AS{END_ROW}',
    'Revenue Estimate AVG': f'AW{START_ROW}:AW{END_ROW}',
    'Profit Margin': f'AX{START_ROW}:AX{END_ROW}',
    'P/E Promedio 6 meses': f'AY{START_ROW}:AY{END_ROW}',
    'Future EPS': f'BF{START_ROW}:BF{END_ROW}',
    'Expected PE': f'BG{START_ROW}:BG{END_ROW}',
    'Expected Return (EPS)': f'BH{START_ROW}:BH{END_ROW}',
    'Expected Return (Rev)': f'BI{START_ROW}:BI{END_ROW}',
    'Expected Return (Analyst)': f'BJ{START_ROW}:BJ{END_ROW}',
    'Expected Return (Consensus)': f'BK{START_ROW}:BK{END_ROW}',
    'Min 200d': f'BL{START_ROW}:BL{END_ROW}',
    'Max 200d': f'BT{START_ROW}:BT{END_ROW}',
    'Soportes': f'BM{START_ROW}:BM{END_ROW}',
    'Resistencias': f'BN{START_ROW}:BN{END_ROW}',
    'Posición S/R': f'BU{START_ROW}:BU{END_ROW}',
    'Soporte Cercano': f'BQ{START_ROW}:BQ{END_ROW}',
    'Resistencia Cercana': f'BP{START_ROW}:BP{END_ROW}',
    'Dist a Soporte %': f'BS{START_ROW}:BS{END_ROW}',
    'Dist a Resistencia %': f'BR{START_ROW}:BR{END_ROW}',
    'Williams %R (Current)': f'BV{START_ROW}:BV{END_ROW}',
    'Williams %R (1w ago)': f'BW{START_ROW}:BW{END_ROW}',
    'Williams %R (2w ago)': f'BX{START_ROW}:BX{END_ROW}',
    'Williams %R (Daily)': f'BY{START_ROW}:BY{END_ROW}',
    'Volume Ratio': f'CB{START_ROW}:CB{END_ROW}',
    'Volume Level': f'CC{START_ROW}:CC{END_ROW}',
    'OBV Trend': f'CD{START_ROW}:CD{END_ROW}',
    'Price-Volume Div': f'CE{START_ROW}:CE{END_ROW}',
    'MFI': f'CF{START_ROW}:CF{END_ROW}',
    'MFI Level': f'CG{START_ROW}:CG{END_ROW}',
    'Sector': f'DA{START_ROW}:DA{END_ROW}',
    'Days Public': f'DC{START_ROW}:DC{END_ROW}',
    'Beta': f'DD{START_ROW}:DD{END_ROW}',
    'Official URL': f'DE{START_ROW}:DE{END_ROW}',
    'Score_Precio': f'DG{START_ROW}:DG{END_ROW}',
    'Score_Crecimiento': f'DH{START_ROW}:DH{END_ROW}',
    'Score_Tendencia': f'DI{START_ROW}:DI{END_ROW}',
    'Score_Consistencia': f'DJ{START_ROW}:DJ{END_ROW}',
    'Score_Valoracion': f'DK{START_ROW}:DK{END_ROW}',
    'Score_Soportes': f'DL{START_ROW}:DL{END_ROW}',
    'Score_Williams': f'DM{START_ROW}:DM{END_ROW}',
    'Score_Volumen': f'DN{START_ROW}:DN{END_ROW}',
    'Score_Final': f'DO{START_ROW}:DO{END_ROW}',
    'Grade': f'DP{START_ROW}:DP{END_ROW}',
    'Alertas': f'DQ{START_ROW}:DQ{END_ROW}',
    'Fibonacci Cerca': f'DS{START_ROW}:DS{END_ROW}',  
    'Fuerza Soporte': f'DT{START_ROW}:DT{END_ROW}',
    'Fuerza Resistencia': f'DU{START_ROW}:DU{END_ROW}',
    'ATR Threshold %': f'DV{START_ROW}:DV{END_ROW}',
    'Williams %R (Weekly)': f'DW{START_ROW}:DW{END_ROW}',        # ← NUEVO
    'Williams Lookback': f'DX{START_ROW}:DX{END_ROW}',           # ← NUEVO
    'Williams ATR%': f'DY{START_ROW}:DY{END_ROW}',               # ← NUEVO (reubica los que estaban)
    'Williams Divergence': f'DZ{START_ROW}:DZ{END_ROW}',         # ← NUEVO
    'Williams Div Strength': f'EA{START_ROW}:EA{END_ROW}',       # ← NUEVO
    'Williams Combined Signal': f'EB{START_ROW}:EB{END_ROW}',    # ← NUEVO
    'Williams Combined Strength': f'EC{START_ROW}:EC{END_ROW}',   # ← NUEVO
    'Williams Signal Strength': f'ED{START_ROW}:ED{END_ROW}',     # ← NUEVO
    'Williams Signal Quality': f'EE{START_ROW}:EE{END_ROW}',      # ← NUEVO
    'Williams State': f'EF{START_ROW}:EF{END_ROW}',
    'Cartera': f'CT{START_ROW}:CT{END_ROW}',  
    'Last Update': f'FU{START_ROW}:FU{END_ROW}',
    'Piotroski F-Score': f'FW{START_ROW}:FW{END_ROW}',
    'Altman Z-Score':    f'FX{START_ROW}:FX{END_ROW}',
    'Altman Zone':       f'FY{START_ROW}:FY{END_ROW}',
    'Sector Normalized': f'FZ{START_ROW}:FZ{END_ROW}',
    'Risk Cap':          f'GA{START_ROW}:GA{END_ROW}',
    'Cap Reasons':       f'GB{START_ROW}:GB{END_ROW}',
    'Score_Dispersion':  f'GC{START_ROW}:GC{END_ROW}',

}

defaults = {
    'Target Mean Price': "N/A",'Price Actual': 0,'Analyst Count': 0, 'Target Dispersion': "N/A",
    'Earning Estimate AVG': "N/A", 'Rev_Growth_YoY': 0, 'Gross_Margin': 0,'Cartera': 'No',
    'Operating_Margin': 0, 'Growth_Momentum': "N/A", 'SMA_200': "N/A",
    'SMA_Trend': "N/A", 'Volatility_ATR': 0, 'Weighted Consistency': "N/A",
    'Beat Rate': 0, 'Recent 4Q Avg': 0, 'Revenue Surprise 4Q': "N/A",
    'Surprise Trend': "N/A", 'Earnings Window': "N/A", 'Worst Miss': 0,
    'PEG': "N/A", 'Interest Coverage': 0, 'Forward PE': "N/A",
    'FCF Yield': 0, 'FCF Growth YoY': 0, 'FCF/NI Ratio': 0, 'FCF Margin': 0,
    'Total Cash': 0, 'Operating Expense TTM': 0, 'Total Debt (mrq)': "$0",
    'Interest Expense': "N/A", 'Debt/Equity': "N/A", 'Debt/EBITDA': "N/A",
    'Years to Pay Debt': "N/A", 'Revenue Estimate AVG': "N/A", 'Profit Margin': 0,
    'P/E Promedio 6 meses': "N/A", 'Future EPS': "N/A", 'Expected PE': "N/A",
    'Expected Return (EPS)': "N/A", 'Expected Return (Rev)': "N/A",
    'Expected Return (Analyst)': "N/A", 'Expected Return (Consensus)': "N/A",
    'Sector': "N/A", 'Days Public': "N/A", 'Beta': "N/A", 'Official URL': "N/A",
    'Min 200d': 0, 'Max 200d': 0, 'Soportes': "N/A", 'Resistencias': "N/A",
    'Posición S/R': "N/A", 'Soporte Cercano': 0, 'Resistencia Cercana': 0,
    'Fibonacci Cerca': "N/A", 'Fuerza Soporte': 0, 'Fuerza Resistencia': 0, 'ATR Threshold %': 0,
    'Dist a Soporte %': 0, 'Dist a Resistencia %': 0,
    'Williams %R (Current)': 0, 'Williams %R (1w ago)': 0, 'Williams %R (2w ago)': 0, 'Williams %R (Daily)': 0,
    'Williams %R (Weekly)': 0,
    'Williams Lookback': 14,
    'Williams ATR%': 0.02,
    'Williams Divergence': "NEUTRAL",
    'Williams Div Strength': 0,
    'Williams Combined Signal': "NEUTRAL",
    'Williams Combined Strength': 0,
    'Williams Signal Strength': 0,
    'Williams Signal Quality': "BAJA",
    'Williams State': "NEUTRAL",
    'Volume Ratio': 1, 'Volume Level': "N/A", 'OBV Trend': "N/A", 'Price-Volume Div': "N/A",
    'MFI': 50, 'MFI Level': "N/A",
    'Score_Precio': 50, 'Score_Crecimiento': 50, 'Score_Tendencia': 50,
    'Score_Consistencia': 50, 'Score_Valoracion': 50, 'Score_Soportes': 50,
    'Score_Williams': 50, 'Score_Volumen': 50, 'Score_Final': 50, 'Grade': "C", 'Alertas': "",'Last Update': "",
    'Piotroski F-Score': "N/A",
    'Altman Z-Score':    "N/A",
    'Altman Zone':       "N/A",
    'Sector Normalized': "No",
    'Risk Cap':          100,
    'Cap Reasons':       "",
    'Score_Dispersion':  0,
}

# ==============================================================
# 🛠️ UTILIDADES
# ==============================================================

def validate_ticker(symbol: str) -> bool:
    if not symbol or not isinstance(symbol, str):
        return False
    symbol = symbol.strip().upper()
    if not symbol.replace(".", "").replace("-", "").isalnum() or len(symbol) > 10:
        return False
    return True

def sanitize_for_sheets(value):
    """Convierte NaN/inf a None para evitar errores JSON en Google Sheets."""
    if value is None:
        return None
    if isinstance(value, float):
        if np.isnan(value) or np.isinf(value):
            return None
    if isinstance(value, (np.integer, np.floating)):
        if np.isnan(value) or np.isinf(value):
            return None
        return float(value)
    return value

def calc_levels_pro(prices, vols, dates, cluster_size, n=4, decay_days=180):
    """
    Versión mejorada con:
    - Peso temporal (más reciente = más importante)
    - Decaimiento exponencial
    - Clustering ponderado por volumen + tiempo
    """
    # Asegurar cluster_size válido
    if cluster_size <= 0:
        cluster_size = max(np.mean(prices) * 0.005, 0.01) if len(prices) > 0 else 1.0

    # Peso temporal: datos más recientes tienen más peso
    time_weights = [1.0] * len(prices)  # Default: igual peso
    if dates is not None and len(dates) == len(prices) and len(dates) > 0:
        try:
            # Convertir todo a datetime naive para evitar problemas de tz
            now = pd.Timestamp.now().tz_localize(None)
            days_ago = []
            for d in dates:
                d_ts = pd.Timestamp(d)
                if d_ts.tzinfo is not None:
                    d_ts = d_ts.tz_localize(None)
                days_ago.append((now - d_ts).days)
            # Decaimiento exponencial: peso = exp(-days/decay_days)
            time_weights = [np.exp(-d / decay_days) for d in days_ago]
        except Exception:
            time_weights = [1.0] * len(prices)

    # Clustering ponderado por volumen + tiempo
    rounded = np.round(prices / cluster_size) * cluster_size
    data_d = {}
    
    for price_r, vol, tw in zip(rounded, vols, time_weights):
        if price_r not in data_d:
            data_d[price_r] = {'count': 0, 'volume': 0, 'time_weight': 0}
        data_d[price_r]['count'] += 1
        data_d[price_r]['volume'] += vol * tw
        data_d[price_r]['time_weight'] += tw
    
    if not data_d:
        return []
    
    # Score combinado: volumen ponderado + temporalidad
    mx_v = max(d['volume'] for d in data_d.values())
    mx_tw = max(d['time_weight'] for d in data_d.values())
    
    scores = {
        p: (d['volume'] / mx_v * 0.6 + d['time_weight'] / mx_tw * 0.4)
        for p, d in data_d.items()
    }
    
    top_n = sorted(scores.items(), key=lambda x: x[1], reverse=True)[:n]
    return sorted([round(p, 2) for p, _ in top_n])

def find_pivot_levels(prices, vols, dates, window=5, n=4):
    """
    Encuentra pivotes locales (mínimos para soportes, máximos para resistencias)
    usando find_peaks de scipy si está disponible, o fallback manual.
    """
    try:
        from scipy.signal import find_peaks
        
        # Para soportes: invertimos precios para encontrar mínimos
        inverted = -prices
        peaks_min, _ = find_peaks(inverted, distance=window)
        # Para resistencias: precios normales
        peaks_max, _ = find_peaks(prices, distance=window)
        
        # Extraer niveles de pivote
        support_pivots = prices[peaks_min] if len(peaks_min) > 0 else []
        resistance_pivots = prices[peaks_max] if len(peaks_max) > 0 else []
        
        return support_pivots, resistance_pivots
    except ImportError:
        # Fallback manual sin scipy
        support_pivots = []
        resistance_pivots = []
        for i in range(window, len(prices) - window):
            # Mínimo local
            if all(prices[i] <= prices[i-j] for j in range(1, window+1)) and \
               all(prices[i] <= prices[i+j] for j in range(1, window+1)):
                support_pivots.append(prices[i])
            # Máximo local
            if all(prices[i] >= prices[i-j] for j in range(1, window+1)) and \
               all(prices[i] >= prices[i+j] for j in range(1, window+1)):
                resistance_pivots.append(prices[i])
        return np.array(support_pivots), np.array(resistance_pivots)
def calc_fibonacci_levels(min_price, max_price):
    """Calcula niveles de Fibonacci entre mínimo y máximo."""
    diff = max_price - min_price
    levels = {
        '0%': max_price,
        '23.6%': max_price - diff * 0.236,
        '38.2%': max_price - diff * 0.382,
        '50%': max_price - diff * 0.5,
        '61.8%': max_price - diff * 0.618,
        '78.6%': max_price - diff * 0.786,
        '100%': min_price
    }
    return levels

def calc_williams_r_adaptive(hist, base_lookback=14, volatility_adjust=True):
    """
    Williams %R con lookback adaptativo según volatilidad.
    Retorna: (wr_value, lookback_used, atr_pct)
    """
    if hist is None or hist.empty or len(hist) < base_lookback + 5:
        return None, base_lookback, 0.02
    
    cp = hist['Close'].iloc[-1]
    if cp <= 0:
        return None, base_lookback, 0.02
    
    # Calcular ATR% para ajustar lookback
    hist_copy = hist.copy()
    hist_copy['HL'] = hist_copy['High'] - hist_copy['Low']
    atr_14 = hist_copy['HL'].tail(14).mean()
    atr_pct = atr_14 / cp if cp > 0 else 0.02
    
    # Lookback adaptativo
    if volatility_adjust:
        if atr_pct > 0.03:      lookback = 10
        elif atr_pct > 0.02:    lookback = 12
        elif atr_pct > 0.015:   lookback = 14
        elif atr_pct > 0.01:    lookback = 18
        else:                   lookback = 21
    else:
        lookback = base_lookback
    
    # Asegurar que tenemos suficientes datos
    if len(hist) < lookback:
        lookback = min(lookback, len(hist) - 1)
    
    if lookback < 2:
        return None, lookback, atr_pct
    
    # Williams %R = (Highest High - Close) / (Highest High - Lowest Low) * -100
    window = hist.tail(lookback)
    hh = window['High'].max()
    ll = window['Low'].min()
    
    if hh == ll or pd.isna(hh) or pd.isna(ll):
        return -50, lookback, atr_pct  # Neutral si no hay rango
    
    wr = ((hh - cp) / (hh - ll)) * -100
    
    # Asegurar que está en rango [-100, 0]
    wr = max(-100, min(0, wr))
    
    return wr, lookback, atr_pct

def find_williams_divergences(hist, lookback=20):
    """
    Detecta divergencias alcistas y bajistas entre Williams %R y precio.
    Versión simplificada y robusta.
    """
    if hist is None or len(hist) < lookback + 10:
        return "NEUTRAL", 0, []
    
    try:
        # Calcular Williams %R para la ventana
        wr_values = []
        for i in range(lookback, len(hist)):
            window = hist.iloc[i-lookback:i]
            hh = window['High'].max()
            ll = window['Low'].min()
            cp = window['Close'].iloc[-1]
            if hh != ll and not pd.isna(hh) and not pd.isna(ll):
                wr = ((hh - cp) / (hh - ll)) * -100
                wr_values.append((i, wr, cp))
        
        if len(wr_values) < 10:
            return "NEUTRAL", 0, []
        
        # Encontrar mínimos de precio en últimos 10 puntos
        recent = wr_values[-10:]
        price_mins = []
        price_maxs = []
        
        for i in range(1, len(recent) - 1):
            # Mínimo local de precio
            if recent[i][2] < recent[i-1][2] and recent[i][2] < recent[i+1][2]:
                price_mins.append((i, recent[i][2], recent[i][1]))
            # Máximo local de precio
            if recent[i][2] > recent[i-1][2] and recent[i][2] > recent[i+1][2]:
                price_maxs.append((i, recent[i][2], recent[i][1]))
        
        # Detectar divergencia alcista: precio lower low, Williams higher low
        div_alcista = False
        if len(price_mins) >= 2:
            last_min = price_mins[-1]
            prev_min = price_mins[-2]
            # Precio hace mínimo más bajo
            if last_min[1] < prev_min[1]:
                # Williams hace mínimo más alto
                if last_min[2] > prev_min[2]:
                    div_alcista = True
        
        # Detectar divergencia bajista: precio higher high, Williams lower high
        div_bajista = False
        if len(price_maxs) >= 2:
            last_max = price_maxs[-1]
            prev_max = price_maxs[-2]
            # Precio hace máximo más alto
            if last_max[1] > prev_max[1]:
                # Williams hace máximo más bajo
                if last_max[2] < prev_max[2]:
                    div_bajista = True
        
        if div_alcista and not div_bajista:
            return "DIVERGENCIA ALCISTA", 75, []
        elif div_bajista and not div_alcista:
            return "DIVERGENCIA BAJISTA", 75, []
        elif div_alcista and div_bajista:
            return "DIVERGENCIAS MIXTAS", 50, []
        
        return "NEUTRAL", 0, []
        
    except Exception as e:
        logger.warning(f"Error en find_williams_divergences: {e}")
        return "NEUTRAL", 0, []


def calc_williams_multi_timeframe(hist_daily, hist_weekly=None):
    """
    Williams %R en múltiples timeframes con señal combinada.
    """
    results = {}
    
    # Daily (siempre)
    wr_d, lb_d, atr_d = calc_williams_r_adaptive(hist_daily, volatility_adjust=True)
    if wr_d is not None:
        results['daily'] = {'wr': wr_d, 'state': classify_williams(wr_d)}
    else:
        results['daily'] = {'wr': -50, 'state': 'NEUTRAL'}
    
    # Weekly (si disponible)
    if hist_weekly is not None and not hist_weekly.empty and len(hist_weekly) >= 2:
        wr_w, lb_w, _ = calc_williams_r_adaptive(hist_weekly, base_lookback=min(14, len(hist_weekly)-1), volatility_adjust=False)
        if wr_w is not None:
            results['weekly'] = {'wr': wr_w, 'state': classify_williams(wr_w)}
        else:
            results['weekly'] = {'wr': -50, 'state': 'NEUTRAL'}
    
    # Señal combinada
    states = [v['state'] for v in results.values()]
    
    sobreventa = sum(1 for s in states if 'SOBREVENTA' in s)
    sobrecompra = sum(1 for s in states if 'SOBRECOMPRA' in s)
    total = len(states)
    
    if total == 0:
        return results, "NEUTRAL", 0
    
    if sobreventa >= 2:
        return results, "SEÑAL ALCISTA FUERTE", 50 + (sobreventa / total) * 50
    elif sobrecompra >= 2:
        return results, "SEÑAL BAJISTA FUERTE", 50 + (sobrecompra / total) * 50
    elif sobreventa == 1 and total >= 2:
        return results, "SEÑAL ALCISTA", 60
    elif sobrecompra == 1 and total >= 2:
        return results, "SEÑAL BAJISTA", 60
    
    return results, "NEUTRAL", 50

def classify_williams(wr):
    if wr is None:
        return "N/A"
    if wr < -90:    return "SOBREVENTA EXTREMA"
    elif wr < -80:  return "SOBREVENTA"
    elif wr < -60:  return "CERCA SOBREVENTA"
    elif wr > -10:  return "SOBRECOMPRA EXTREMA"
    elif wr > -20:  return "SOBRECOMPRA"
    elif wr > -40:  return "CERCA SOBRECOMPRA"
    else:           return "NEUTRAL"


def calc_williams_signal_strength(wr_current, wr_daily, volume_ratio, obv_trend, trend_alignment):
    """
    Fuerza de la señal Williams considerando volumen, OBV y tendencia.
    """
    if wr_current is None:
        return 0, "BAJA"
    
    base_strength = 0
    
    # 1. Extremidad de la señal (0-40 puntos)
    if wr_current < -80:  # Sobreventa
        base_strength = min(40, abs(wr_current + 80) * 2)
    elif wr_current > -20:  # Sobrecompra
        base_strength = min(40, (wr_current + 20) * 2)
    else:
        base_strength = 10
    
    # 2. Confirmación con volumen (0-20 puntos)
    if volume_ratio > 2.0:
        base_strength += 20
    elif volume_ratio > 1.5:
        base_strength += 12
    elif volume_ratio > 1.0:
        base_strength += 6
    
    # 3. Alineación con OBV (0-15 puntos)
    if obv_trend == "ACUMULACIÓN" and wr_current < -60:
        base_strength += 15
    elif obv_trend == "DISTRIBUCIÓN" and wr_current > -40:
        base_strength += 15
    elif obv_trend in ["ACUMULACIÓN", "DISTRIBUCIÓN"]:
        base_strength += 5
    
    # 4. Alineación con tendencia (0-15 puntos)
    if trend_alignment > 0.3 and wr_current < -60:
        base_strength += 15
    elif trend_alignment < -0.3 and wr_current > -40:
        base_strength += 15
    elif abs(trend_alignment) > 0.3:
        base_strength += 5
    
    # 5. Divergencia daily vs current (0-10 puntos)
    if wr_daily is not None:
        if wr_current < -80 and wr_daily > -70:
            base_strength += 10
        elif wr_current > -20 and wr_daily < -30:
            base_strength += 10
    
    strength = min(100, base_strength)
    quality = "ALTA" if strength > 70 else "MEDIA" if strength > 40 else "BAJA"
    
    return strength, quality



# ==============================================================
# 🧠 CACHE ÚNICO DE DATOS POR TICKER (CLAVE DE VELOCIDAD)
# ==============================================================

# Executor global reutilizable para ticker.info con timeout
_YF_INFO_EXECUTOR = ThreadPoolExecutor(max_workers=16, thread_name_prefix="yf_info")


def _safe_ticker_info(ticker, timeout: int = 15) -> dict:
    """
    Obtiene ticker.info con timeout duro usando un executor global.
    Evita que un ticker.info colgado (30s+) bloquee el worker del pool principal.
    """
    if ticker is None:
        return {}
    try:
        fut = _YF_INFO_EXECUTOR.submit(lambda: ticker.info or {})
        return fut.result(timeout=timeout)
    except FuturesTimeoutError:
        logger.warning("ticker.info timeout (15s) — continuando sin info")
        return {}
    except Exception as e:
        logger.warning(f"ticker.info error: {e}")
        return {}




def get_cached_ticker_data(symbol: str) -> Tuple[Any, dict, pd.DataFrame]:
    """Descarga UN SOLO history() por ticker y lo cachea con lock por símbolo."""
    # Fast path
    with _ticker_data_lock:
        if symbol in _ticker_data_cache:
            return _ticker_data_cache[symbol]

    sym_lock = _get_per_symbol_lock(_ticker_data_locks, _ticker_locks_guard, symbol)
    with sym_lock:
        # Double-check
        with _ticker_data_lock:
            if symbol in _ticker_data_cache:
                return _ticker_data_cache[symbol]

        norm_sym = normalize_ticker(symbol)
        try:
            ticker = yf.Ticker(norm_sym)
            info   = _safe_ticker_info(ticker, timeout=15)
            hist   = ticker.history(
                period="2y", interval="1d",
                auto_adjust=True, timeout=10,
            )
        except Exception as e:
            logger.error(f"{symbol}: yfinance crítico: {e}")
            ticker, info, hist = None, {}, pd.DataFrame()

        result = (ticker, info, hist)
        with _ticker_data_lock:
            _ticker_data_cache[symbol] = result
        return result



# ==============================================================
# 🧠 PROCESAMIENTO DE UN TICKER (FUNCIÓN ATÓMICA)
# ==============================================================

def process_ticker(symbol: str) -> Tuple[str, Dict[str, Any], List[str]]:
    results = {key: defaults[key] for key in ranges.keys()}
    # Leer valor actual de Cartera desde la hoja (ya viene en all_results al llamar) # No hacemos nada aquí, se maneja en la orquestación
    alerts = []

    ticker, info, hist = get_cached_ticker_data(symbol)
    current_price = info.get("currentPrice", 0)
    results['Price Actual'] = current_price if current_price else 0
    market_cap_yf = info.get("marketCap", 0)

    # Validación cruzada rápida (solo si FMP vivo)
    if market_cap_yf and current_price and not fmp_cb.is_permanent():
        try:
            fmp_prof = fmp_profile(fmp_ticker(symbol))
            if fmp_prof:
                mc_fmp = fmp_prof.get("mktCap", 0)
                price_fmp = fmp_prof.get("price", 0)
                if mc_fmp and market_cap_yf > 0:
                    ratio = abs(mc_fmp - market_cap_yf) / market_cap_yf
                    if ratio > 0.5:
                        alerts.append(f"DISCREPANCIA MC: YF={market_cap_yf:,} vs FMP={mc_fmp:,}")
                if price_fmp and current_price > 0:
                    ratio_p = abs(price_fmp - current_price) / current_price
                    if ratio_p > 0.10:
                        alerts.append(f"DISCREPANCIA PRECIO: YF=${current_price} vs FMP=${price_fmp}")
        except Exception:
            pass

    sector = get_sector(info, symbol)
    results['Sector'] = sector
    sector_cfg = get_sector_config(sector)

    # ═══════════════════════════════════════════════════════
    # PRINCIPIO 1: PRECIO OBJETIVO
    # ═══════════════════════════════════════════════════════
    try:
        tp = get_target_price(info, ticker, symbol)
        results['Target Mean Price'] = tp if tp is not None else defaults['Target Mean Price']
        ac = get_analyst_count(info, symbol)
        results['Analyst Count'] = ac if ac is not None else defaults['Analyst Count']

        disp_val = None
        if ticker:
            try:
                pts = ticker.analyst_price_targets
                if pts and 'current' in pts:
                    th, tl, tm = pts.get('high',0), pts.get('low',0), pts.get('mean',0)
                    if tm > 0 and th > 0 and tl > 0:
                        disp_val = (th - tl) / tm
            except Exception:
                pass
        if disp_val is None and not fmp_cb.is_permanent():
            try:
                data = fmp_get(f"/price-target/{fmp_ticker(symbol)}")
                if data and isinstance(data, list) and data:
                    targets = [d.get("priceTarget", 0) for d in data if d.get("priceTarget")]
                    if len(targets) > 1:
                        mean_t = sum(targets) / len(targets)
                        if mean_t > 0:
                            disp_val = (max(targets) - min(targets)) / mean_t
            except Exception:
                pass
        results['Target Dispersion'] = f"{disp_val:.2%}" if disp_val is not None else defaults['Target Dispersion']
    except Exception as e:
        logger.error(f"{symbol} error P1: {e}")

    # ═══════════════════════════════════════════════════════
    # PRINCIPIO 2: CRECIMIENTO
    # ═══════════════════════════════════════════════════════
    try:
        rev_growth = get_rev_growth(info, symbol)
        gross_margin, operating_margin = get_margins(info, symbol)
        growth_momentum = "ESTABLE"
        try:
            if ticker:
                financials = ticker.quarterly_financials
                if "Total Revenue" in financials.index and financials.shape[1] >= 2:
                    recent_rev = financials.loc["Total Revenue"].iloc[0]
                    older_rev  = financials.loc["Total Revenue"].iloc[1]
                    qoq_growth = (recent_rev - older_rev) / abs(older_rev) if older_rev != 0 else 0
                    if rev_growth and qoq_growth:
                        growth_momentum = "ACELERANDO" if (qoq_growth * 4) > rev_growth else "DESACELERANDO"
        except Exception:
            pass

        eea = get_earning_estimate_avg(ticker, symbol) if ticker else None
        results['Earning Estimate AVG'] = f"${eea:.2f}" if eea is not None else defaults['Earning Estimate AVG']
        results['Rev_Growth_YoY'] = rev_growth
        results['Gross_Margin'] = gross_margin
        results['Operating_Margin'] = operating_margin
        results['Growth_Momentum'] = growth_momentum
    except Exception as e:
        logger.error(f"{symbol} error P2: {e}")

    # ═══════════════════════════════════════════════════════
    # PRINCIPIO 3: TENDENCIA (SMA / ATR) - REUSA hist CACHED
    # ═══════════════════════════════════════════════════════
    try:
        if hist is not None and not hist.empty and len(hist) >= 250:
            sma_200_current = hist['Close'].tail(200).mean()
            sma_200_50d_ago = hist['Close'].iloc[-250:-50].mean()
            sma_slope = (sma_200_current - sma_200_50d_ago) / sma_200_50d_ago if sma_200_50d_ago > 0 else 0

            if sma_slope > 0.05:    sma_trend = "ALCISTA FUERTE"
            elif sma_slope > 0.02:  sma_trend = "ALCISTA"
            elif sma_slope > -0.02: sma_trend = "LATERAL"
            elif sma_slope > -0.05: sma_trend = "BAJISTA"
            else:                   sma_trend = "BAJISTA FUERTE"

            hist['High_Low'] = hist['High'] - hist['Low']
            atr_14 = hist['High_Low'].tail(14).mean()
            cp = hist['Close'].iloc[-1]
            vol_pct = atr_14 / cp if cp > 0 else 0

            results['SMA_200'] = f"${sma_200_current:.2f}"
            results['SMA_Trend'] = sma_trend
            results['Volatility_ATR'] = vol_pct
        else:
            logger.info(f"{symbol}: históricos insuficientes SMA/ATR")
    except Exception as e:
        logger.error(f"{symbol} error P3: {e}")

    # ═══════════════════════════════════════════════════════
    # PRINCIPIO 4: CONSISTENCIA DE EARNINGS
    # ═══════════════════════════════════════════════════════
    try:
        surprise_data = get_earnings_history(ticker, symbol) if ticker else None
        if surprise_data and len(surprise_data) > 0:
            surprise_data = winsorize(surprise_data, lower_pct=0.05, upper_pct=0.95)
            total_quarters = len(surprise_data)
            total_beats = sum(1 for s in surprise_data if s > 0)
            win_rate = total_beats / total_quarters
            num_recent = min(4, len(surprise_data))
            recent_avg = sum(surprise_data[:num_recent]) / num_recent
            worst_miss = min(surprise_data)

            weighted_score = 0
            for s in surprise_data:
                if   s >  0.10: weighted_score += 1.5
                elif s >  0.05: weighted_score += 1.2
                elif s >  0:    weighted_score += 1.0
                elif s > -0.05: weighted_score += 0.3
                elif s > -0.10: weighted_score += 0.0
                else:           weighted_score -= 0.5
            weighted_consistency = weighted_score / total_quarters

            if len(surprise_data) >= 8:
                r4 = sum(surprise_data[:4]) / 4
                o4 = sum(surprise_data[4:8]) / 4
                if   r4 > o4 + 0.02: surprise_trend = "MEJORANDO"
                elif r4 > o4:         surprise_trend = "MEJORANDO LEVE"
                elif r4 < o4 - 0.02: surprise_trend = "DETERIORANDO"
                elif r4 < o4:         surprise_trend = "DETERIORANDO LEVE"
                else:                 surprise_trend = "ESTABLE"
            elif len(surprise_data) >= 4:
                r2 = sum(surprise_data[:2]) / 2
                o2 = sum(surprise_data[2:4]) / 2
                if   r2 > o2 + 0.03: surprise_trend = "MEJORANDO**"
                elif r2 > o2:         surprise_trend = "MEJORANDO LEVE**"
                elif r2 < o2 - 0.03: surprise_trend = "DETERIORANDO**"
                elif r2 < o2:         surprise_trend = "DETERIORANDO LEVE**"
                else:                 surprise_trend = "ESTABLE**"
            else:
                surprise_trend = "DATOS INSUFICIENTES"

            racha_miss = False
            if len(surprise_data) >= 2:
                racha_miss = (surprise_data[0] < 0 and surprise_data[1] < 0)
            if racha_miss and "MEJORANDO" in surprise_trend:
                surprise_trend = "ÚLTIMO DETERIORO"
            elif racha_miss and surprise_trend == "ESTABLE":
                surprise_trend = "DETERIORANDO LEVE"

            results['Beat Rate'] = win_rate
            results['Recent 4Q Avg'] = recent_avg
            results['Worst Miss'] = worst_miss
            results['Weighted Consistency'] = round(weighted_consistency, 4)
            results['Surprise Trend'] = surprise_trend
        else:
            logger.info(f"{symbol}: sin earnings history")
    except Exception as e:
        logger.error(f"{symbol} error P4 (earnings): {e}")

    try:
        rev_surp_val = None
        try:
            data = finn_get("/stock/earnings", {"symbol": symbol, "limit": 8})
            if data and isinstance(data, list):
                rsurps = []
                for d in data[:4]:
                    rev_actual = d.get("revenueActual")
                    rev_est = d.get("revenueEstimate")
                    if rev_actual is not None and rev_est is not None and rev_est != 0:
                        rsurps.append((rev_actual - rev_est) / abs(rev_est))
                if rsurps:
                    rev_surp_val = sum(rsurps) / len(rsurps)
        except Exception:
            pass
        if rev_surp_val is None and not fmp_cb.is_permanent():
            try:
                actual_data = fmp_get(f"/income-statement/{fmp_ticker(symbol)}", params={"limit": 4, "period": "quarter"})
                est_data = fmp_get(f"/analyst-estimates/{fmp_ticker(symbol)}", params={"limit": 8, "period": "quarter"})
                if actual_data and isinstance(actual_data, list) and est_data and isinstance(est_data, list):
                    rsurps = []
                    for actual_q in actual_data[:4]:
                        q_date = actual_q.get("date", "")[:7]
                        rev_real = actual_q.get("revenue", 0)
                        est_match = next((e for e in est_data if e.get("date", "")[:7] == q_date), None)
                        if est_match:
                            rev_est = est_match.get("estimatedRevenueAvg", 0)
                            if rev_real and rev_est and rev_est != 0:
                                rsurps.append((rev_real - rev_est) / abs(rev_est))
                    if rsurps:
                        rev_surp_val = sum(rsurps) / len(rsurps)
            except Exception:
                pass
        results['Revenue Surprise 4Q'] = rev_surp_val if rev_surp_val is not None else defaults['Revenue Surprise 4Q']
    except Exception as e:
        logger.error(f"{symbol} RevSurp general: {e}")

    try:
        ew_val = "N/A"
        timestamp = info.get("earningsTimestampStart")
        if not timestamp:
            try:
                data = finn_get("/calendar/earnings", {"symbol": symbol})
                if data and "earningsCalendar" in data and data["earningsCalendar"]:
                    date_str = data["earningsCalendar"][0].get("date")
                    if date_str:
                        timestamp = datetime.datetime.strptime(date_str, "%Y-%m-%d").timestamp()
            except Exception:
                pass
        if isinstance(timestamp, (int, float)):
            dt = datetime.datetime.fromtimestamp(timestamp)
            days = (dt - datetime.datetime.today()).days
            if days < 0:       ew_val = "PASADO"
            elif days <= 7:    ew_val = "ESTA SEMANA"
            elif days <= 21:   ew_val = "ESTE MES"
            elif days <= 45:   ew_val = "PRÓXIMO MES"
            else:              ew_val = "LEJANO"
            if days <= 7 and days >= 0:
                alerts.append(f"EARNINGS EN {days} DÍAS")
        results['Earnings Window'] = ew_val
    except Exception as e:
        logger.error(f"{symbol} Earnings Window: {e}")

    # ═══════════════════════════════════════════════════════
    # PRINCIPIO 5: VALORACIÓN FINANCIERA
    # ═══════════════════════════════════════════════════════
    try:
        peg_val = get_peg(info, symbol)
        forward_pe = get_forward_pe(info, symbol)
        results['PEG'] = peg_val if peg_val is not None else defaults['PEG']
        results['Forward PE'] = forward_pe if forward_pe is not None else defaults['Forward PE']

        try:
            cov_val = 0
            ebit = None
            interest = None
            if ticker:
                try:
                    f = ticker.financials
                    for label in ['Ebit', 'Operating Income', 'Operating Profit']:
                        if label in f.index:
                            ebit = f.loc[label].iloc[0]; break
                    il = [i for i in f.index if 'Interest Expense' in i]
                    if il:
                        interest = abs(f.loc[il[0]].iloc[0])
                except Exception:
                    pass
            if ebit is None or interest is None:
                data = fmp_get(f"/ratios/{fmp_ticker(symbol)}", params={"limit": 1})
                if data and isinstance(data, list) and data:
                    cov_val = data[0].get("interestCoverage", 0) or 0
            else:
                if ebit is not None and interest and interest > 0:
                    cov_val = round(ebit / interest, 2)
                elif ebit is not None:
                    cov_val = 100
            results['Interest Coverage'] = cov_val
        except Exception as e:
            logger.error(f"{symbol} Interest Coverage: {e}")
    except Exception as e:
        logger.error(f"{symbol} error P5 (parte 1): {e}")

    try:
        market_cap = info.get("marketCap", 0)
        revenue = info.get("totalRevenue", 0)
        if not revenue and not fmp_cb.is_permanent():
            try:
                data = fmp_get(f"/income-statement/{fmp_ticker(symbol)}", params={"limit": 1})
                if data and isinstance(data, list) and data:
                    revenue = data[0].get("revenue", 0)
            except Exception:
                pass

        net_income = get_net_income(info, ticker, symbol) if ticker else 0
        fcf = get_fcf(info, ticker, symbol) if ticker else 0

        if fcf and market_cap and market_cap > 0:
            results['FCF Yield'] = fcf / market_cap
        else:
            results['FCF Yield'] = defaults['FCF Yield']

        try:
            fcf_growth = 0
            if ticker:
                try:
                    cf = ticker.cashflow
                    if not cf.empty and "Free Cash Flow" in cf.index and cf.shape[1] >= 2:
                        fcf_c = cf.loc["Free Cash Flow"].iloc[0]
                        fcf_p = cf.loc["Free Cash Flow"].iloc[1]
                        if fcf_p and fcf_p != 0:
                            fcf_growth = (fcf_c - fcf_p) / abs(fcf_p)
                except Exception:
                    pass
            if fcf_growth == 0 and not fmp_cb.is_permanent():
                data = fmp_get(f"/cash-flow-statement/{fmp_ticker(symbol)}", params={"limit": 2})
                if data and isinstance(data, list) and len(data) >= 2:
                    fc1, fc2 = data[0].get("freeCashFlow",0), data[1].get("freeCashFlow",0)
                    if fc2 and fc2 != 0:
                        fcf_growth = (fc1 - fc2) / abs(fc2)
            results['FCF Growth YoY'] = fcf_growth
        except Exception as e:
            logger.error(f"{symbol} FCF Growth: {e}")

        results['FCF/NI Ratio'] = fcf / net_income if net_income and net_income != 0 and fcf else defaults['FCF/NI Ratio']
        results['FCF Margin'] = fcf / revenue if fcf and revenue and revenue > 0 else defaults['FCF Margin']
    except Exception as e:
        logger.error(f"{symbol} error P5 (FCF): {e}")

    try:
        cash_val = get_total_cash(info, symbol)
        results['Total Cash'] = cash_val if cash_val else defaults['Total Cash']
        try:
            op_exp = None
            if ticker:
                try:
                    qis = ticker.quarterly_income_stmt
                    if "Operating Expense" in qis.index and qis.shape[1] >= 4:
                        op_exp = abs(qis.loc["Operating Expense"].iloc[0:4].sum())
                except Exception:
                    pass
            if op_exp is None and not fmp_cb.is_permanent():
                data = fmp_get(f"/income-statement/{fmp_ticker(symbol)}", params={"limit": 1})
                if data and isinstance(data, list) and data:
                    op_exp = abs(data[0].get("operatingExpenses", 0) or 0)
            results['Operating Expense TTM'] = op_exp if op_exp is not None else defaults['Operating Expense TTM']
        except Exception as e:
            logger.error(f"{symbol} Operating Expense: {e}")
    except Exception as e:
        logger.error(f"{symbol} error P5 (Cash): {e}")

    try:
        total_debt = get_total_debt(info, symbol)
        ebitda = get_ebitda(info, symbol)
        fcf_debt = info.get("freeCashflow") or fcf or 0

        total_equity = info.get("totalStockholderEquity") or info.get("totalEquity")
        if not total_equity:
            try:
                if ticker:
                    bs = ticker.quarterly_balance_sheet
                    for k in ['Stockholders Equity', 'Total Equity Gross Minority Interest', 'Common Stock Equity']:
                        if k in bs.index:
                            total_equity = bs.loc[k].iloc[0]; break
            except Exception:
                pass
        if not total_equity and not fmp_cb.is_permanent():
            try:
                data = fmp_get(f"/balance-sheet-statement/{fmp_ticker(symbol)}", params={"limit": 1})
                if data and isinstance(data, list) and data:
                    total_equity = data[0].get("totalStockholdersEquity")
            except Exception:
                pass

        results['Total Debt (mrq)'] = f"${int(total_debt):,}" if isinstance(total_debt,(int,float)) and total_debt else defaults['Total Debt (mrq)']

        ie_val = defaults['Interest Expense']
        try:
            if ticker:
                try:
                    is_stmt = ticker.income_stmt
                    if "Interest Expense" in is_stmt.index:
                        ie = is_stmt.loc["Interest Expense"].iloc[0]
                        if ie is not None and isinstance(ie, (int, float)) and ie != 0:
                            ie_val = f"${int(abs(ie)):,}"
                except Exception:
                    pass
            if ie_val == defaults['Interest Expense'] and not fmp_cb.is_permanent():
                data = fmp_get(f"/income-statement/{fmp_ticker(symbol)}", params={"limit": 1})
                if data and isinstance(data, list) and data:
                    ie = data[0].get("interestExpense", 0)
                    if ie:
                        ie_val = f"${int(abs(ie)):,}"
        except Exception:
            pass
        results['Interest Expense'] = ie_val

        results['Debt/Equity'] = f"{total_debt/total_equity:.2f}" if total_equity and total_equity > 0 and total_debt else defaults['Debt/Equity']
        results['Debt/EBITDA'] = f"{total_debt/ebitda:.2f}" if ebitda and ebitda > 0 and total_debt else defaults['Debt/EBITDA']
        results['Years to Pay Debt'] = f"{total_debt/fcf_debt:.1f}" if fcf_debt and fcf_debt > 0 and total_debt else defaults['Years to Pay Debt']
    except Exception as e:
        logger.error(f"{symbol} error P5 (Deuda): {e}")

    try:
        trailing_eps = info.get("trailingEps", 0)
        current_pe = info.get("trailingPE", 0)
        forward_pe_val = info.get("forwardPE", 0)
        profit_margin = get_profit_margin(info, symbol)
        revenue_next_year = get_revenue_estimate(ticker, symbol) if ticker else None
        results['Revenue Estimate AVG'] = f"{int(revenue_next_year):,.0f}" if revenue_next_year else defaults['Revenue Estimate AVG']
        results['Profit Margin'] = f"{profit_margin:.2%}" if profit_margin else defaults['Profit Margin']

        try:
            avg_pe_val = defaults['P/E Promedio 6 meses']
            if trailing_eps and trailing_eps > 0 and hist is not None and not hist.empty:
                # Reutiliza hist cacheado (2y diario) en lugar de descargar interval="1mo"
                cutoff = pd.Timestamp.today(tz=hist.index.tz) - pd.Timedelta(days=180)
                hist_pe = hist[hist.index >= cutoff].resample("ME")["Close"].mean().to_frame()
                if not hist_pe.empty:
                    hist_pe["P/E"] = np.divide(hist_pe["Close"], trailing_eps)
                    avg_pe_val = round(hist_pe["P/E"].mean(), 2)
            results['P/E Promedio 6 meses'] = avg_pe_val
        except Exception:
            pass

        eps_next_year = get_eps_estimate(ticker, symbol) if ticker else None
        results['Future EPS'] = f"${eps_next_year:.2f}" if eps_next_year is not None else defaults['Future EPS']

        if current_pe and forward_pe_val:
            if current_pe > 30:      expected_pe = current_pe * 0.85
            elif current_pe < 10:    expected_pe = current_pe * 1.10
            else:                    expected_pe = current_pe * 0.6 + forward_pe_val * 0.4
        elif forward_pe_val:         expected_pe = forward_pe_val
        elif current_pe:             expected_pe = current_pe
        else:                        expected_pe = 15
        results['Expected PE'] = f"{expected_pe:.1f}"

        has_a = has_b = has_c = False
        method_a = method_b = method_c = 0

        if eps_next_year and current_price > 0:
            method_a = (eps_next_year * expected_pe / current_price) - 1
            has_a = True
            results['Expected Return (EPS)'] = f"{method_a:.2%}"
        else:
            results['Expected Return (EPS)'] = defaults['Expected Return (EPS)']

        if revenue_next_year and profit_margin and market_cap and market_cap > 0:
            method_b = (revenue_next_year * profit_margin * expected_pe / market_cap) - 1
            has_b = True
            results['Expected Return (Rev)'] = f"{method_b:.2%}"
        else:
            results['Expected Return (Rev)'] = defaults['Expected Return (Rev)']

        analyst_target = get_target_price(info, ticker, symbol)
        if analyst_target and current_price > 0:
            method_c = (analyst_target - current_price) / current_price
            has_c = True
            results['Expected Return (Analyst)'] = f"{method_c:.2%}"
        else:
            results['Expected Return (Analyst)'] = defaults['Expected Return (Analyst)']

        rets, wgts = [], []
        if has_a: rets.append(method_a); wgts.append(0.5)
        if has_b: rets.append(method_b); wgts.append(0.3)
        if has_c: rets.append(method_c); wgts.append(0.2)
        if rets:
            consensus = sum(r*w for r,w in zip(rets,wgts)) / sum(wgts)
            results['Expected Return (Consensus)'] = f"{consensus:.2%}"
        else:
            results['Expected Return (Consensus)'] = defaults['Expected Return (Consensus)']
    except Exception as e:
        logger.error(f"{symbol} error P5 (Expected): {e}")

    # ═══════════════════════════════════════════════════════
    # PRINCIPIO 6: SOPORTES Y RESISTENCIAS PRO
    # ═══════════════════════════════════════════════════════
    try:
        if hist is not None and not hist.empty and len(hist) >= 50:
            cp = hist['Close'].iloc[-1]
            hist_200 = hist.tail(200)
            min_200d = hist_200['Low'].min()
            max_200d = hist_200['High'].max()
            results['Min 200d'] = round(min_200d, 4)
            results['Max 200d'] = round(max_200d, 4)

            # ATR para clustering y threshold
            if len(hist) >= 14:
                hist['HL'] = hist['High'] - hist['Low']
                atr_p6 = hist['HL'].tail(14).mean()
                cluster_size = max(atr_p6 * 0.5, cp * 0.003)
                atr_pct = atr_p6 / cp if cp > 0 else 0.02
            else:
                cluster_size = cp * 0.005
                atr_pct = 0.02

            # Threshold relativo al ATR (1.5 ATRs de distancia)
            proximity_threshold = atr_pct * 1.5

            # Fechas para peso temporal — convertir a lista simple
            dates = list(hist.index)
            lows = hist['Low'].values
            highs = hist['High'].values
            volumes = hist['Volume'].values

            # Niveles con peso temporal (volumen + recencia)
            support_levels = calc_levels_pro(lows, volumes, dates, cluster_size)
            resistance_levels = calc_levels_pro(highs, volumes, dates, cluster_size)

            # Pivotes locales (más fuertes) + extraer métricas de pivote
            pivot_strength_support = 0
            pivot_strength_resist = 0
            try:
                support_pivots, resistance_pivots = find_pivot_levels(
                    lows, volumes, dates, window=5
                )
                
                # Calcular fuerza de pivote: basado en profundidad del mínimo/máximo
                if len(support_pivots) > 0:
                    # El pivote más cercano al precio actual
                    closest_pivot_s = min(support_pivots, key=lambda x: abs(x - cp))
                    # Fuerza: qué tan "profundo" es el mínimo vs alrededores
                    pivot_idx = np.where(lows == closest_pivot_s)[0]
                    if len(pivot_idx) > 0:
                        idx = pivot_idx[0]
                        window_vals = lows[max(0, idx-5):min(len(lows), idx+6)]
                        if len(window_vals) > 0:
                            pivot_strength_support = min(100, (1 - closest_pivot_s / np.mean(window_vals)) * 500)
                
                if len(resistance_pivots) > 0:
                    closest_pivot_r = min(resistance_pivots, key=lambda x: abs(x - cp))
                    pivot_idx = np.where(highs == closest_pivot_r)[0]
                    if len(pivot_idx) > 0:
                        idx = pivot_idx[0]
                        window_vals = highs[max(0, idx-5):min(len(highs), idx+6)]
                        if len(window_vals) > 0:
                            pivot_strength_resist = min(100, (closest_pivot_r / np.mean(window_vals) - 1) * 500)
                
                # Combinar: pivotes tienen prioridad en la lista
                support_levels = list(dict.fromkeys(
                    list(support_pivots[:2]) + support_levels
                ))[:4]
                resistance_levels = list(dict.fromkeys(
                    list(resistance_pivots[:2]) + resistance_levels
                ))[:4]
            except Exception as e:
                logger.warning(f"{symbol}: Pivotes fallaron: {e}")

            # Fibonacci levels
            fib_levels = calc_fibonacci_levels(min_200d, max_200d)
            fib_near = []
            fib_proximity = 1.0  # 0 = exacto, 1 = lejos
            
            for name, level in fib_levels.items():
                if name not in ['0%', '100%']:
                    dist = abs(cp - level) / cp
                    fib_proximity = min(fib_proximity, dist)
                    if dist < proximity_threshold * 2:
                        fib_near.append(f"{name}: {level:.2f}")

            # Niveles cercanos al precio actual
            s_below = [s for s in support_levels if s < cp]
            r_above = [r for r in resistance_levels if r > cp]
            nearest_support = max(s_below) if s_below else min_200d
            nearest_resistance = min(r_above) if r_above else max_200d
            dist_to_support = (cp - nearest_support) / cp if nearest_support and nearest_support > 0 else 1
            dist_to_resistance = (nearest_resistance - cp) / cp if nearest_resistance and nearest_resistance > 0 else 1

            # ============================================================
            # NUEVO: Métricas avanzadas de volumen y recencia
            # ============================================================
            
            # Volumen relativo en niveles de soporte/resistencia
            volume_at_support = 0.0
            volume_at_resist = 0.0
            
            if nearest_support > 0:
                # Buscar días donde el low tocó cerca del soporte
                support_mask = abs(hist['Low'] - nearest_support) / nearest_support < 0.015
                if support_mask.any():
                    vol_s = hist.loc[support_mask, 'Volume']
                    if not vol_s.empty:
                        volume_at_support = vol_s.mean() / hist['Volume'].mean()
            
            if nearest_resistance > 0:
                resist_mask = abs(hist['High'] - nearest_resistance) / nearest_resistance < 0.015
                if resist_mask.any():
                    vol_r = hist.loc[resist_mask, 'Volume']
                    if not vol_r.empty:
                        volume_at_resist = vol_r.mean() / hist['Volume'].mean()

            # Recencia: días desde último toque del nivel
            recency_support = 999
            recency_resist = 999
            num_touches_support = 0
            num_touches_resist = 0
            
            if nearest_support > 0:
                touches_s = hist[abs(hist['Low'] - nearest_support) / nearest_support < 0.015]
                num_touches_support = len(touches_s)
                if not touches_s.empty:
                    last_touch = touches_s.index[-1]
                    recency_support = (hist.index[-1] - last_touch).days if hasattr(hist.index[-1], 'days') else 999
            
            if nearest_resistance > 0:
                touches_r = hist[abs(hist['High'] - nearest_resistance) / nearest_resistance < 0.015]
                num_touches_resist = len(touches_r)
                if not touches_r.empty:
                    last_touch = touches_r.index[-1]
                    recency_resist = (hist.index[-1] - last_touch).days if hasattr(hist.index[-1], 'days') else 999

            # Alineación con tendencia (del P3 ya calculado)
            trend_alignment = 0
            sma_trend = results.get('SMA_Trend', 'LATERAL')
            if 'ALCISTA FUERTE' in str(sma_trend): trend_alignment = 1.0
            elif 'ALCISTA' in str(sma_trend): trend_alignment = 0.5
            elif 'BAJISTA FUERTE' in str(sma_trend): trend_alignment = -1.0
            elif 'BAJISTA' in str(sma_trend): trend_alignment = -0.5

            # Score de fuerza del soporte/resistencia (0-100)
            support_strength = 0
            resistance_strength = 0
            
            # Fuerza basada en proximidad + volumen + recencia
            if dist_to_support < proximity_threshold:
                base = min(100, (proximity_threshold - dist_to_support) / proximity_threshold * 100)
                # Ajustar por volumen y recencia
                if volume_at_support > 1.5:
                    base *= 1.2
                if recency_support < 20:
                    base *= 1.1
                support_strength = min(100, base)
                
            if dist_to_resistance < proximity_threshold:
                base = min(100, (proximity_threshold - dist_to_resistance) / proximity_threshold * 100)
                if volume_at_resist > 1.5:
                    base *= 1.2
                if recency_resist < 20:
                    base *= 1.1
                resistance_strength = min(100, base)

            # Clasificación mejorada
            if cp > max_200d * 1.02:
                pos = "Rompimiento al alza"
            elif cp < min_200d * 0.98:
                pos = "Rompimiento bajista"
            elif dist_to_resistance < proximity_threshold and resistance_strength > 60:
                pos = "Cerca de resistencia fuerte"
            elif dist_to_support < proximity_threshold and support_strength > 60:
                pos = "Cerca de soporte fuerte"
            elif dist_to_resistance < proximity_threshold:
                pos = "Cerca de resistencia"
            elif dist_to_support < proximity_threshold:
                pos = "Cerca del soporte"
            elif dist_to_support < dist_to_resistance:
                pos = "Más cerca de soporte"
            elif dist_to_resistance < dist_to_support:
                pos = "Más cerca de resistencia"
            else:
                pos = "En rango"

            # Detectar "sándwich" (S y R muy cercanos = trampa)
            sr_range = dist_to_support + dist_to_resistance
            if sr_range < proximity_threshold * 3:
                pos += " (Rango comprimido)"

            # Guardar TODAS las métricas para scoring y Sheets
            results['Soportes'] = ", ".join([f"{s:.2f}" for s in support_levels])
            results['Resistencias'] = ", ".join([f"{r:.2f}" for r in resistance_levels])
            results['Fibonacci Cerca'] = "; ".join(fib_near) if fib_near else "N/A"
            results['Posición S/R'] = pos
            results['Soporte Cercano'] = round(nearest_support, 4)
            results['Resistencia Cercana'] = round(nearest_resistance, 4)
            results['Dist a Soporte %'] = round(dist_to_support, 6)
            results['Dist a Resistencia %'] = round(dist_to_resistance, 6)
            results['Fuerza Soporte'] = round(support_strength, 2)
            results['Fuerza Resistencia'] = round(resistance_strength, 2)
            results['ATR Threshold %'] = round(proximity_threshold, 4)
            
            # NUEVAS métricas avanzadas
            results['PivotStrengthSupport'] = round(pivot_strength_support, 2)
            results['PivotStrengthResist'] = round(pivot_strength_resist, 2)
            results['VolumeAtSupport'] = round(volume_at_support, 2)
            results['VolumeAtResist'] = round(volume_at_resist, 2)
            results['RecencySupport'] = int(recency_support) if recency_support != 999 else 999
            results['RecencyResist'] = int(recency_resist) if recency_resist != 999 else 999
            results['NumTouchesSupport'] = int(num_touches_support)
            results['NumTouchesResist'] = int(num_touches_resist)
            results['FibProximity'] = round(fib_proximity, 4)
            results['TrendAlignment'] = round(trend_alignment, 2)
            
        else:
            logger.info(f"{symbol}: históricos insuficientes S/R")
    except Exception as e:
        logger.error(f"{symbol} error P6 (S/R): {e}")

    # ═══════════════════════════════════════════════════════
    # PRINCIPIO 7: WILLIAMS %R PRO
    # ═══════════════════════════════════════════════════════
    try:
        if hist is not None and not hist.empty and len(hist) >= 30:
            cp = hist['Close'].iloc[-1]
            
            # 1. Williams %R Adaptativo (current)
            wr_current, lookback_current, atr_pct = calc_williams_r_adaptive(hist, volatility_adjust=True)
            
            # 2. Williams %R Daily (lookback fijo 14 días)
            wr_daily, _, _ = calc_williams_r_adaptive(hist, base_lookback=14, volatility_adjust=False)
            
            # 3. Williams %R Weekly — resamplear a semanal
            wr_weekly = 0
            try:
                # Resamplear a datos semanales
                hist_weekly = hist.resample('W').agg({
                    'Open': 'first',
                    'High': 'max', 
                    'Low': 'min',
                    'Close': 'last',
                    'Volume': 'sum'
                }).dropna()
                
                if len(hist_weekly) >= 14:
                    wr_weekly, _, _ = calc_williams_r_adaptive(hist_weekly, base_lookback=14, volatility_adjust=False)
                elif len(hist_weekly) >= 2:
                    # Fallback: usar lookback más corto
                    wr_weekly, _, _ = calc_williams_r_adaptive(hist_weekly, base_lookback=min(14, len(hist_weekly)-1), volatility_adjust=False)
            except Exception as e:
                logger.warning(f"{symbol}: Error weekly Williams: {e}")
                wr_weekly = wr_current if wr_current is not None else 0  # Fallback a current
            
            # 4. Williams %R de 1 semana atrás (usando datos semanales)
            wr_1w = 0
            try:
                if len(hist_weekly) >= 3:
                    # Tomar el cierre de hace 1 semana y calcular Williams en su ventana
                    hist_1w = hist_weekly.iloc[:-1]  # Todo excepto la última semana
                    if len(hist_1w) >= 14:
                        wr_1w, _, _ = calc_williams_r_adaptive(hist_1w, base_lookback=14, volatility_adjust=False)
                    elif len(hist_1w) >= 2:
                        wr_1w, _, _ = calc_williams_r_adaptive(hist_1w, base_lookback=min(14, len(hist_1w)-1), volatility_adjust=False)
            except Exception as e:
                logger.warning(f"{symbol}: Error Williams 1w: {e}")
            
            # 5. Williams %R de 2 semanas atrás
            wr_2w = 0
            try:
                if len(hist_weekly) >= 4:
                    hist_2w = hist_weekly.iloc[:-2]  # Todo excepto las últimas 2 semanas
                    if len(hist_2w) >= 14:
                        wr_2w, _, _ = calc_williams_r_adaptive(hist_2w, base_lookback=14, volatility_adjust=False)
                    elif len(hist_2w) >= 2:
                        wr_2w, _, _ = calc_williams_r_adaptive(hist_2w, base_lookback=min(14, len(hist_2w)-1), volatility_adjust=False)
            except Exception as e:
                logger.warning(f"{symbol}: Error Williams 2w: {e}")
            
            # 6. Divergencias (simplificado para evitar errores)
            div_signal = "NEUTRAL"
            div_strength = 0
            try:
                div_signal, div_strength, _ = find_williams_divergences(hist, lookback=20)
            except Exception as e:
                logger.warning(f"{symbol}: Error divergencias Williams: {e}")
            
            # 7. Señal combinada multi-timeframe
            combined_signal = "NEUTRAL"
            combined_strength = 0
            try:
                mt_results, combined_signal, combined_strength = calc_williams_multi_timeframe(
                    hist, hist_weekly=hist_weekly if len(hist_weekly) >= 2 else None
                )
            except Exception as e:
                logger.warning(f"{symbol}: Error multi-timeframe Williams: {e}")
            
            # 8. Fuerza de señal con volumen
            signal_strength = 0
            signal_quality = "BAJA"
            try:
                vol_ratio = results.get('Volume Ratio', 1.0)
                obv_trend = results.get('OBV Trend', 'NEUTRAL')
                trend_alignment = results.get('TrendAlignment', 0)
                
                signal_strength, signal_quality = calc_williams_signal_strength(
                    wr_current, wr_daily, vol_ratio, obv_trend, trend_alignment
                )
            except Exception as e:
                logger.warning(f"{symbol}: Error signal strength Williams: {e}")
            
            # Asegurar valores válidos (no None)
            wr_current = wr_current if wr_current is not None else 0
            wr_daily = wr_daily if wr_daily is not None else 0
            wr_weekly = wr_weekly if wr_weekly is not None else 0
            
            # Guardar TODAS las métricas
            results['Williams %R (Current)'] = round(wr_current, 2)
            results['Williams %R (Daily)'] = round(wr_daily, 2)
            results['Williams %R (Weekly)'] = round(wr_weekly, 2)
            results['Williams %R (1w ago)'] = round(wr_1w, 2)
            results['Williams %R (2w ago)'] = round(wr_2w, 2)
            results['Williams Lookback'] = lookback_current
            results['Williams ATR%'] = round(atr_pct, 4)
            results['Williams Divergence'] = div_signal
            results['Williams Div Strength'] = round(div_strength, 2)
            results['Williams Combined Signal'] = combined_signal
            results['Williams Combined Strength'] = round(combined_strength, 2)
            results['Williams Signal Strength'] = round(signal_strength, 2)
            results['Williams Signal Quality'] = signal_quality
            
            # Clasificación del estado
            if wr_current < -90:      wr_state = "SOBREVENTA EXTREMA"
            elif wr_current < -80:    wr_state = "SOBREVENTA"
            elif wr_current < -60:    wr_state = "CERCA SOBREVENTA"
            elif wr_current > -10:    wr_state = "SOBRECOMPRA EXTREMA"
            elif wr_current > -20:    wr_state = "SOBRECOMPRA"
            elif wr_current > -40:    wr_state = "CERCA SOBRECOMPRA"
            else:                     wr_state = "NEUTRAL"
            
            results['Williams State'] = wr_state
            
            # Alertas especiales
            if "DIVERGENCIA ALCISTA" in div_signal and wr_current < -70:
                alerts.append("WILLIAMS: Divergencia alcista en sobreventa")
            elif "DIVERGENCIA BAJISTA" in div_signal and wr_current > -30:
                alerts.append("WILLIAMS: Divergencia bajista en sobrecompra")
            elif combined_signal == "SEÑAL ALCISTA FUERTE":
                alerts.append("WILLIAMS: Señal alcista fuerte multi-timeframe")
            elif combined_signal == "SEÑAL BAJISTA FUERTE":
                alerts.append("WILLIAMS: Señal bajista fuerte multi-timeframe")
            
        else:
            logger.info(f"{symbol}: históricos insuficientes Williams (need 30, got {len(hist) if hist is not None else 0})")
    except Exception as e:
        logger.error(f"{symbol} error P7 (Williams): {e}")
        # Valores por defecto para no romper el scoring
        results['Williams %R (Current)'] = 0
        results['Williams %R (Daily)'] = 0
        results['Williams %R (Weekly)'] = 0
        results['Williams %R (1w ago)'] = 0
        results['Williams %R (2w ago)'] = 0
        results['Williams Lookback'] = 14
        results['Williams ATR%'] = 0.02
        results['Williams Divergence'] = "NEUTRAL"
        results['Williams Div Strength'] = 0
        results['Williams Combined Signal'] = "NEUTRAL"
        results['Williams Combined Strength'] = 0
        results['Williams Signal Strength'] = 0
        results['Williams Signal Quality'] = "BAJA"
        results['Williams State'] = "N/A"



    # ═══════════════════════════════════════════════════════
    # PRINCIPIO 8: VOLUMEN Y MOMENTUM - REUSA hist CACHED
    # ═══════════════════════════════════════════════════════
    try:
        if hist is not None and not hist.empty and len(hist) >= 50:
            avg_vol_20 = hist['Volume'].tail(20).mean()
            avg_vol_50 = hist['Volume'].tail(50).mean()
            cur_vol = hist['Volume'].iloc[-1]
            vol_ratio = cur_vol / avg_vol_50 if avg_vol_50 > 0 else 1

            if   vol_ratio > 2.0: vol_level = "MUY ALTO"
            elif vol_ratio > 1.5: vol_level = "ALTO"
            elif vol_ratio > 0.8: vol_level = "NORMAL"
            elif vol_ratio > 0.5: vol_level = "BAJO"
            else:                 vol_level = "MUY BAJO"

            results['Volume Ratio'] = round(vol_ratio, 4)
            results['Volume Level'] = vol_level

            obv = [0]
            for i in range(1, len(hist)):
                if   hist['Close'].iloc[i] > hist['Close'].iloc[i-1]:
                    obv.append(obv[-1] + hist['Volume'].iloc[i])
                elif hist['Close'].iloc[i] < hist['Close'].iloc[i-1]:
                    obv.append(obv[-1] - hist['Volume'].iloc[i])
                else:
                    obv.append(obv[-1])
            hist_copy = hist.copy()
            hist_copy['OBV'] = obv
            obv_sma30 = hist_copy['OBV'].tail(30).mean()
            obv_cur = hist_copy['OBV'].iloc[-1]

            if   obv_cur > obv_sma30 * 1.05: obv_trend = "ACUMULACIÓN"
            elif obv_cur < obv_sma30 * 0.95: obv_trend = "DISTRIBUCIÓN"
            else:                             obv_trend = "NEUTRAL"
            results['OBV Trend'] = obv_trend

            pc20 = (hist['Close'].iloc[-1] - hist['Close'].iloc[-20]) / hist['Close'].iloc[-20] if len(hist) >= 20 else 0
            vc20 = (avg_vol_20 - avg_vol_50) / avg_vol_50 if avg_vol_50 > 0 else 0
            if   pc20 >  0.05 and vc20 >  0.20: div = "ALCISTA FUERTE"
            elif pc20 >  0.05 and vc20 < -0.20: div = "ALCISTA DÉBIL"
            elif pc20 < -0.05 and vc20 >  0.20: div = "BAJISTA FUERTE"
            elif pc20 < -0.05 and vc20 < -0.20: div = "BAJISTA DÉBIL"
            else:                                div = "NEUTRAL"
            results['Price-Volume Div'] = div

            tp_series = (hist['High'] + hist['Low'] + hist['Close']) / 3
            mf_series = tp_series * hist['Volume']
            pos_flow, neg_flow = [], []
            for i in range(1, len(hist)):
                if tp_series.iloc[i] > tp_series.iloc[i-1]:
                    pos_flow.append(mf_series.iloc[i]); neg_flow.append(0)
                else:
                    pos_flow.append(0); neg_flow.append(mf_series.iloc[i])
            if len(pos_flow) >= 14:
                pmf = sum(pos_flow[-14:])
                nmf = sum(neg_flow[-14:])
                if nmf == 0 and pmf == 0: mfi_val = 50
                elif nmf == 0: mfi_val = 100
                else: mfi_val = 100 - (100 / (1 + pmf / nmf))
                if   mfi_val > 80: mfi_level = "SOBRECOMPRADO"
                elif mfi_val > 60: mfi_level = "COMPRADO"
                elif mfi_val > 40: mfi_level = "NEUTRAL"
                elif mfi_val > 20: mfi_level = "VENDIDO"
                else:              mfi_level = "SOBREVENDIDO"
                results['MFI'] = round(mfi_val, 2)
                results['MFI Level'] = mfi_level
            else:
                results['MFI'] = 50
                results['MFI Level'] = "N/A"
        else:
            logger.info(f"{symbol}: históricos insuficientes Volumen")
    except Exception as e:
        logger.error(f"{symbol} error P8 (Volumen): {e}")

    # ═══════════════════════════════════════════════════════
    # DATOS ADICIONALES
    # ═══════════════════════════════════════════════════════
    try:
        dp_val = defaults['Days Public']
        epoch = info.get("firstTradeDateEpochUtc")
        if epoch:
            try:
                first_date = datetime.datetime.fromtimestamp(
                    int(epoch), tz=datetime.timezone.utc
                ).date()
                dp_val = (datetime.date.today() - first_date).days
            except Exception as e:
                logger.warning(f"{symbol}: firstTradeDateEpochUtc inválido: {e}")
        results['Days Public'] = dp_val
    except Exception as e:
        logger.error(f"{symbol} Days Public: {e}")

    beta_val = get_beta(info, symbol)
    results['Beta'] = beta_val if beta_val is not None else defaults['Beta']
    results['Official URL'] = get_website(info, symbol)
        # ── Guardar equity para el veto de riesgo (no se escribe a Sheets) ──
    try:
        _eq = (
            info.get("totalStockholderEquity")
            or info.get("totalEquity")
            or 0
        )
        if not _eq and ticker:
            try:
                bs = ticker.quarterly_balance_sheet
                for k in ['Stockholders Equity', 'Total Equity Gross Minority Interest', 'Common Stock Equity']:
                    if k in bs.index:
                        _eq = bs.loc[k].iloc[0]; break
            except Exception:
                pass
        results['_total_equity'] = float(_eq) if _eq else 0.0
    except Exception:
        results['_total_equity'] = 0.0

    # ── Piotroski F-Score ──
    try:
        f_score = get_piotroski_f_score(info, ticker, symbol)
        results['Piotroski F-Score'] = f_score if f_score is not None else defaults['Piotroski F-Score']
    except Exception as e:
        logger.debug(f"{symbol}: Piotroski error: {e}")
        results['Piotroski F-Score'] = defaults['Piotroski F-Score']

    # ── Altman Z-Score ──
    try:
        z, zone = get_altman_z_score(info, ticker, symbol,
                                      market_cap=market_cap_yf,
                                      sector=sector)
        results['Altman Z-Score'] = z if z is not None else defaults['Altman Z-Score']
        results['Altman Zone'] = zone
    except Exception as e:
        logger.debug(f"{symbol}: Altman error: {e}")
        results['Altman Z-Score'] = defaults['Altman Z-Score']
        results['Altman Zone'] = defaults['Altman Zone']

    # ═══════════════════════════════════════════════════════
    # SCORING AUTOMÁTICO - ROBUSTO A STRINGS
    # ═══════════════════════════════════════════════════════
        # ═══════════════════════════════════════════════════════
    # SCORING (raw — la normalización por sector se hace en main)
    # ═══════════════════════════════════════════════════════
    try:
        scores = {}
        scores['precio_objetivo'] = score_precio_objetivo(
            safe_float(current_price), safe_float(results['Target Mean Price']),
            safe_float(results['Analyst Count'])
        )
        scores['crecimiento'] = score_crecimiento(
            results['Rev_Growth_YoY'], results['Gross_Margin'],
            results['Operating_Margin'], results['Growth_Momentum']
        )
        scores['tendencia'] = score_tendencia(
            results['SMA_Trend'], results['Volatility_ATR']
        )
        scores['consistencia'] = score_consistencia(
            results['Beat Rate'], results['Weighted Consistency'],
            results['Surprise Trend'], results['Worst Miss']
        )
        de_val = results['Debt/EBITDA']
        de_num = safe_float(de_val, 999)
        scores['valoracion'] = score_valoracion(
            results['PEG'], results['Forward PE'],
            results['FCF Yield'], results['Interest Coverage'],
            de_num, results['FCF Growth YoY'], sector_cfg
        )
        scores['soportes'] = score_soportes_pro(
            results['Dist a Soporte %'],
            results['Dist a Resistencia %'],
            results['Posición S/R'],
            results.get('Fuerza Soporte', 0),
            results.get('Fuerza Resistencia', 0),
            results.get('ATR Threshold %', 0.02),
            pivot_strength_support=results.get('PivotStrengthSupport', 0),
            pivot_strength_resist=results.get('PivotStrengthResist', 0),
            volume_at_support=results.get('VolumeAtSupport', 0),
            volume_at_resist=results.get('VolumeAtResist', 0),
            recency_support=results.get('RecencySupport', 999),
            recency_resist=results.get('RecencyResist', 999),
            num_touches_support=results.get('NumTouchesSupport', 0),
            num_touches_resist=results.get('NumTouchesResist', 0),
            fib_proximity=results.get('FibProximity', 1.0),
            trend_alignment=results.get('TrendAlignment', 0)
        )
        scores['williams'] = score_williams_pro(
            results.get('Williams %R (Current)', 0),
            results.get('Williams %R (Daily)', 0),
            results.get('Williams %R (1w ago)', 0),
            results.get('Williams %R (2w ago)', 0),
            results.get('Williams Signal Strength', 0),
            results.get('Williams Divergence', 'NEUTRAL'),
            results.get('Williams Div Strength', 0),
            results.get('Williams Combined Signal', 'NEUTRAL'),
            results.get('Williams Combined Strength', 0),
            results.get('Volume Ratio', 1.0),
            results.get('OBV Trend', 'NEUTRAL'),
            results.get('TrendAlignment', 0)
        )
        scores['volumen'] = score_volumen(
            results['Volume Ratio'], results['OBV Trend'],
            results['Price-Volume Div'], results['MFI Level']
        )

        # Cap de riesgo (calculado aquí porque depende de datos del ticker)
        risk_cap, cap_reasons = apply_risk_caps(results, sector_cfg)
        results['Risk Cap'] = risk_cap
        results['Cap Reasons'] = " | ".join(cap_reasons) if cap_reasons else ""

        # Score final RAW (pre-normalización) — Pass 2 lo reemplaza
        final_score, grade, disp = compute_final_score(
            scores, sector_cfg['weights'], risk_cap=risk_cap
        )

        results['Score_Precio']       = scores['precio_objetivo']
        results['Score_Crecimiento']  = scores['crecimiento']
        results['Score_Tendencia']    = scores['tendencia']
        results['Score_Consistencia'] = scores['consistencia']
        results['Score_Valoracion']   = scores['valoracion']
        results['Score_Soportes']     = scores['soportes']
        results['Score_Williams']     = scores['williams']
        results['Score_Volumen']      = scores['volumen']
        results['Score_Final']        = final_score
        results['Grade']              = grade
        results['Score_Dispersion']   = disp

        # Guardar scores crudos para la normalización (no se escriben a Sheets)
        results['_raw_scores'] = dict(scores)
        results['_sector_weights'] = sector_cfg['weights']

        if scores['tendencia'] < 30 and scores['soportes'] < 30:
            alerts.append("SEÑAL BAJISTA FUERTE")
        if scores['williams'] > 80 and scores['volumen'] > 70:
            alerts.append("SEÑAL ALCISTA FUERTE")
        if scores['consistencia'] < 30:
            alerts.append("CONSISTENCIA DÉBIL")
        if grade in ("A+", "A") and scores['volumen'] < 40:
            alerts.append("ALTO POTENCIAL, VOLUMEN BAJO")
        if cap_reasons:
            alerts.append(f"RIESGO: {' | '.join(cap_reasons)}")
    except Exception as e:
        logger.error(f"{symbol} error en Scoring: {e}")
    if fmp_cb.is_permanent():
        alerts.append("FMP INACTIVO: datos de perfil/ratios incompletos")

    results['Alertas'] = " | ".join(alerts) if alerts else "OK"
    logger.info(f"✅ {symbol} procesado. Score: {results.get('Score_Final', 'N/A')} | Grade: {results.get('Grade', 'N/A')}")
    return symbol, results, alerts

# ==============================================================
# 🚀 ORQUESTACIÓN PRINCIPAL (PARALELO CON 8 WORKERS)
# ==============================================================

def write_to_sheets(worksheet, all_results: Dict[str, List], symbols: List[str]):
    """
    Actualización SELECTIVA: solo modifica las filas de los tickers procesados.
    Preserva datos de tickers no incluidos en esta ejecución.
    Añade timestamp de última actualización por ticker.
    """
    logger.info("--- Escribiendo datos en Google Sheets (modo selectivo) ---")
    
    # 1. Leer tickers EXISTENTES en la hoja (para mapear índices)
    try:
        existing_tickers_raw = worksheet.get(ticker_range)
        existing_tickers = [row[0].strip().upper() if row and row[0] else "" 
                           for row in existing_tickers_raw]
    except Exception as e:
        logger.error(f"Error leyendo tickers existentes: {e}")
        existing_tickers = []
    
    # 2. Construir mapa: ticker → número de fila en Sheets (1-based)
    # START_ROW=7 significa que el índice 0 de existing_tickers = fila 7
    ticker_to_row = {}
    for idx, t in enumerate(existing_tickers):
        if t:
            ticker_to_row[t] = START_ROW + idx  # fila real en Sheets
    
    # 3. Timestamp actual para esta ejecución
    now_str = datetime.datetime.now().strftime("%Y-%m-%d %H:%M")
    
    # 4. Para cada ticker procesado, determinar su fila objetivo
    updates_by_row = {}  # row_number → {column_letter: value}
    new_tickers = []     # tickers que no existen en la hoja
    
    for i, sym in enumerate(symbols):
        sym_upper = sym.strip().upper()
        
        if sym_upper in ticker_to_row:
            target_row = ticker_to_row[sym_upper]
        else:
            # Ticker nuevo: asignar siguiente fila disponible
            next_row = START_ROW + len(existing_tickers) + len(new_tickers)
            if next_row > END_ROW:
                logger.warning(f"⚠️ {sym}: No hay filas disponibles (max {END_ROW})")
                continue
            target_row = next_row
            new_tickers.append(sym_upper)
            ticker_to_row[sym_upper] = target_row  # para evitar duplicados si aparece 2 veces
        
        # Preparar datos de esta fila
        row_data = {}
        for metric in ranges.keys():
            if metric in all_results and i < len(all_results[metric]):
                val = all_results[metric][i][0] if all_results[metric][i] else None
                row_data[metric] = sanitize_for_sheets(val)
            else:
                row_data[metric] = defaults.get(metric)
        
        # Añadir timestamp
        row_data['Last Update'] = now_str
        
        updates_by_row[target_row] = row_data
    
    # 5. Convertir a formato batch_update por columnas (más eficiente)
    # Agrupar por métrica: cada métrica necesita una lista de [fila, valor]
    batch_updates = []
    
    for metric, range_str in ranges.items():
            
        values_to_update = []
        rows_to_update = []
        
        for row_num, row_data in updates_by_row.items():
            val = row_data.get(metric, defaults.get(metric))
            values_to_update.append([val])
            rows_to_update.append(row_num)
        
        if not values_to_update:
            continue
        
        # Si es actualización contigua de muchas filas, usar rango
        # Si es dispersa, hacer updates individuales
        if len(rows_to_update) == 1:
            # Una sola fila: update directo
            col_letter = range_str.split(':')[0][0]  # extraer letra de columna
            cell = f"{col_letter}{rows_to_update[0]}"
            batch_updates.append({
                'range': cell,
                'values': values_to_update
            })
        else:
            # Múltiples filas: ver si son contiguas
            min_row = min(rows_to_update)
            max_row = max(rows_to_update)
            
            # Construir array completo del rango (con valores existentes o None)
            # Para no borrar datos de otras filas, solo actualizamos celdas específicas
            # Usamos batch_update con múltiples rangos pequeños
            
            # Estrategia: una entrada por fila (más seguro, no borra vecinos)
            for row_num in rows_to_update:
                col_start = range_str.split(':')[0]
                col_end = range_str.split(':')[1]
                # Extraer solo la letra de columna (asume formato A7:A190)
                col_letter = ''.join(c for c in col_start if c.isalpha())
                cell = f"{col_letter}{row_num}"
                val = updates_by_row[row_num].get(metric, defaults.get(metric))
                batch_updates.append({
                    'range': cell,
                    'values': [[val]]
                })  
    # 6. Ejecutar batch update
    if batch_updates:
        try:
            # gspread permite batch_update con múltiples rangos
            worksheet.batch_update(batch_updates, value_input_option='USER_ENTERED')
            logger.info(f"✅ {len(batch_updates)} celdas actualizadas ({len(updates_by_row)} tickers)")
            if new_tickers:
                logger.info(f"   🆕 Nuevos tickers añadidos: {new_tickers}")
        except Exception as e:
            logger.error(f"❌ Error en batch_update: {e}")
            # Fallback: individual
            for upd in batch_updates:
                try:
                    worksheet.update(range_name=upd['range'], values=upd['values'])
                    time.sleep(0.5)
                except Exception as e2:
                    logger.error(f"   ✗ Fallo en {upd['range']}: {e2}")
    else:
        logger.warning("No hay actualizaciones para aplicar")

def test_fmp_connectivity() -> bool:
    if fmp_cb.is_permanent():
        return False
    try:
        r = _session.get(
            f"{FMP_STABLE_BASE}/profile",
            params={"symbol": "AAPL", "apikey": FMP_KEY},
            timeout=8,
        )
        if r.status_code == 200:
            data = r.json()
            if isinstance(data, list) and data:
                logger.info("✅ FMP conectividad OK (stable API)")
                return True
            logger.warning("⚠️ FMP responde 200 pero payload vacío → degradado")
            return False
        if r.status_code == 403:
            logger.error("🔴 FMP 403 Forbidden - Clave inválida")
            return False
        if r.status_code == 401:
            logger.error("🔴 FMP 401 Unauthorized")
            return False
        logger.warning(f"⚠️ FMP status {r.status_code}")
        return False
    except Exception as e:
        logger.warning(f"⚠️ FMP conectividad falló: {e}")
        return False

def main():
    # ── Detectar modo de ejecución ──
    run_mode = os.getenv("RUN_MODE", "deep").lower()
    is_fast_mode = run_mode == "fast"
    logger.info(f"▶ Modo de ejecución: {run_mode.upper()}")

    # Limpiar caches de sesión en cada ejecución
    with _av_cache_lock:
        _av_cache.clear()
    with _ticker_data_lock:
        _ticker_data_cache.clear()
    with _fmp_profile_lock:
        _fmp_profile_cache.clear()
    with _fmp_profile_locks_guard:
        _fmp_profile_locks.clear()
    with _ticker_locks_guard:
        _ticker_data_locks.clear()

    # ── FAST: desactivar FMP y Alpha Vantage ──
    if is_fast_mode:
        logger.info("⚡ Modo FAST: FMP y Alpha Vantage desactivados (yfinance + Finnhub)")
        fmp_cb._permanent = True
        av_cb._permanent = True
        fmp_available = False
    else:
        fmp_available = test_fmp_connectivity()
        if not fmp_available:
            logger.warning("⚠️ FMP no disponible. Modo DEGRADADO (yfinance + Finnhub only).")

    try:
        sh = gc.open(SPREADSHEET_NAME)
        worksheet = sh.worksheet(WORKSHEET_NAME)

        tickers_list = worksheet.get(ticker_range)
        raw_symbols = [item[0] for item in tickers_list if item and item[0]]
        symbols = [s.strip().upper() for s in raw_symbols if validate_ticker(s)]
        invalid = [s for s in raw_symbols if not validate_ticker(s)]
        if invalid:
            logger.warning(f"Tickers inválidos omitidos: {invalid}")

        if not symbols:
            logger.error("No se encontraron tickers válidos.")
            return

        logger.info(f"🔍 Tickers válidos: {len(symbols)}")

        # ── FAST: filtrar solo los que están en cartera (columna CT = "Sí") ──
        if is_fast_mode:
            try:
                cartera_raw = worksheet.get('CT7:CT190')
                tickers_raw = worksheet.get(ticker_range)
                cartera_tickers = []
                for i, item in enumerate(tickers_raw):
                    if not item or not item[0]:
                        continue
                    sym = item[0].strip().upper()
                    if sym not in symbols:
                        continue
                    if i < len(cartera_raw) and cartera_raw[i] and cartera_raw[i][0]:
                        val = str(cartera_raw[i][0]).strip().lower()
                        if val in ("sí", "si", "yes", "1", "true"):
                            cartera_tickers.append(sym)

                if cartera_tickers:
                    logger.info(f"⚡ Modo FAST: {len(cartera_tickers)} tickers en cartera (de {len(symbols)} totales)")
                    symbols = cartera_tickers
                else:
                    logger.warning("⚠️ No hay tickers marcados en cartera → procesando todos")
            except Exception as e:
                logger.error(f"Error filtrando cartera: {e}")

        all_results = {key: [] for key in ranges.keys()}
        # Datos auxiliares de Firebase, no asociados a columnas de Google Sheets.
        all_results['_Score Explanation'] = []

        ticker_results = {}
        # ─── LEER Cartera por TICKER (no por índice) para evitar desfase ───
        cartera_map = {}
        try:
            # Leer tickers crudos (sin filtrar) de A7:A190 para mantener alineación con CT
            tickers_raw_for_cartera = worksheet.get(ticker_range)
            cartera_column = worksheet.get('CT7:CT190')
            
            for i, item in enumerate(tickers_raw_for_cartera):
                if item and item[0] and validate_ticker(item[0]):
                    ticker_key = item[0].strip().upper()
                    if i < len(cartera_column) and cartera_column[i] and cartera_column[i][0]:
                        cartera_map[ticker_key] = cartera_column[i][0].strip()
                    else:
                        cartera_map[ticker_key] = 'No'
        except Exception as e:
            logger.warning(f"No se pudo leer columna Cartera: {e}")


        with ThreadPoolExecutor(max_workers=8) as executor:
            future_to_idx = {
                executor.submit(process_ticker, sym): idx
                for idx, sym in enumerate(symbols)
            }
            for future in as_completed(future_to_idx):
                idx = future_to_idx[future]
                try:
                    symbol, results, alerts = future.result()
                    ticker_results[idx] = (symbol, results, alerts)
                    logger.info(f"✅ {symbol} completado (posición {idx})")
                except Exception as e:
                    logger.error(f"{symbols[idx]}: Error fatal: {e}")
                    default_results = {key: defaults[key] for key in ranges.keys()}
                    default_results['Alertas'] = f"ERROR: {str(e)[:50]}"
                    ticker_results[idx] = (symbols[idx], default_results, [])

        # ══════════════════════════════════════════════════════
        # PASS 2: NORMALIZACIÓN POR SECTOR + RECOMPUTE
        # ══════════════════════════════════════════════════════
        logger.info("🔬 Normalizando scores intra-sector...")
        
        norm_stats = normalize_scores_by_sector(ticker_results, min_peers=3)
        for sec, n in sorted(norm_stats.items()):
            if n > 0:
                logger.info(f"   • {sec}: {n} tickers normalizados")
            elif n == 0:
                logger.info(f"   • {sec}: sin peers suficientes (raw scores)")

        # Recalcular Score_Final con scores normalizados + dispersión + cap
        logger.info("🎯 Recalculando Score_Final post-normalización...")
        for idx, (sym, res, _) in ticker_results.items():
            try:
                norm_scores = {
                    'precio_objetivo': safe_float(res.get('Score_Precio', 50)),
                    'crecimiento':     safe_float(res.get('Score_Crecimiento', 50)),
                    'tendencia':       safe_float(res.get('Score_Tendencia', 50)),
                    'consistencia':    safe_float(res.get('Score_Consistencia', 50)),
                    'valoracion':      safe_float(res.get('Score_Valoracion', 50)),
                    'soportes':        safe_float(res.get('Score_Soportes', 50)),
                    'williams':        safe_float(res.get('Score_Williams', 50)),
                    'volumen':         safe_float(res.get('Score_Volumen', 50)),
                }
                weights = res.get('_sector_weights') or get_sector_config(res.get('Sector', ''))['weights']
                risk_cap = safe_float(res.get('Risk Cap', 100), 100)

                final, grade, disp = compute_final_score(norm_scores, weights, risk_cap=risk_cap)
                res['Score_Final']      = final
                res['Grade']            = grade
                res['Score_Dispersion'] = disp
                res['Sector Normalized'] = "Sí" if norm_stats.get(res.get('Sector', 'N/A'), 0) > 0 else "No"
                total_weight = sum(weights.values()) or 1.0
                weighted_average = sum(norm_scores[k] * weights.get(k, 0) for k in norm_scores) / total_weight
                principle_inputs = {
                    'precio_objetivo': {'name': 'P1 Precio objetivo', 'inputs': {'Precio actual': res.get('Price Actual'), 'Precio objetivo medio': res.get('Target Mean Price'), 'Analistas': res.get('Analyst Count')}, 'method': 'Upside = (objetivo − actual) / actual. Puntaje base 50 + upside × 200, ponderado por confianza min(analistas / 10, 1) y limitado a 0–100.'},
                    'crecimiento': {'name': 'P2 Crecimiento', 'inputs': {'Crecimiento ingresos': res.get('Rev_Growth_YoY'), 'Margen bruto': res.get('Gross_Margin'), 'Margen operativo': res.get('Operating_Margin'), 'Momentum': res.get('Growth_Momentum')}, 'method': 'Parte de 50. Ingresos: >20% +25, >10% +15, >5% +5, negativo −15. Margen bruto >50% +10 o >30% +5; margen operativo >20% +10 o >10% +5; momentum acelerando +5 o desacelerando −5.'},
                    'tendencia': {'name': 'P3 Tendencia', 'inputs': {'Tendencia SMA 200': res.get('SMA_Trend'), 'ATR / precio': res.get('Volatility_ATR')}, 'method': 'Puntaje base por tendencia: alcista fuerte 95, alcista 80, lateral 50, bajista 30, bajista fuerte 15. ATR >5% resta 5.'},
                    'consistencia': {'name': 'P4 Consistencia', 'inputs': {'Tasa de beats': res.get('Beat Rate'), 'Consistencia ponderada': res.get('Weighted Consistency'), 'Tendencia de sorpresas': res.get('Surprise Trend'), 'Peor sorpresa': res.get('Worst Miss')}, 'method': 'Parte de 50. Beat rate >85% +25, >70% +15, >50% +5; si no, −10. Consistencia >1 +15, >0.5 +5, negativa −10; mejora +5, deterioro −5; peor sorpresa <−20% resta 10.'},
                    'valoracion': {'name': 'P5 Valoración', 'inputs': {'PEG': res.get('PEG'), 'P/E forward': res.get('Forward PE'), 'FCF yield': res.get('FCF Yield'), 'Cobertura de intereses': res.get('Interest Coverage'), 'Deuda/EBITDA': res.get('Debt/EBITDA'), 'Crecimiento FCF': res.get('FCF Growth YoY'), 'Umbral FCF sectorial': get_sector_config(res.get('Sector', '')).get('thresholds', {}).get('fcf_yield_min'), 'Umbral deuda sectorial': get_sector_config(res.get('Sector', '')).get('thresholds', {}).get('debt_ebitda_max')}, 'method': 'Parte de 50. PEG <1 +15, <1.5 +5, >2.5 −10; P/E forward <15 +10, >30 −10. FCF yield sobre umbral sectorial +5 o +15 (si lo supera por 2 pp), <1% −10. Cobertura >5 +5, <1 −10; deuda/EBITDA <mitad del máximo sectorial +10, mayor al máximo −15. Crecimiento FCF >20% +10, negativo −5.'},
                    'soportes': {'name': 'P6 Soportes y resistencias', 'inputs': {'Distancia a soporte/resistencia': [res.get('Dist a Soporte %'), res.get('Dist a Resistencia %')], 'Niveles cercanos': [res.get('Soporte Cercano'), res.get('Resistencia Cercana')], 'Umbral ATR': res.get('ATR Threshold %'), 'Fuerza soporte/resistencia': [res.get('Fuerza Soporte'), res.get('Fuerza Resistencia')], 'Pivotes': [res.get('PivotStrengthSupport'), res.get('PivotStrengthResist')], 'Volumen en niveles': [res.get('VolumeAtSupport'), res.get('VolumeAtResist')], 'Recencia y toques': [res.get('RecencySupport'), res.get('RecencyResist'), res.get('NumTouchesSupport'), res.get('NumTouchesResist')], 'Fibonacci y tendencia': [res.get('FibProximity'), res.get('TrendAlignment')], 'Posición S/R': res.get('Posición S/R')}, 'method': 'Parte de 50. Combina proximidad (zona de influencia de 2×ATR), fuerza, pivotes, volumen, recencia y toques; añade confluencia Fibonacci, tendencia, rompimientos y posición relativa. Bonos y penalizaciones tienen topes.'},
                    'williams': {'name': 'P7 Williams %R', 'inputs': {'Williams actual/diario/semanal': [res.get('Williams %R (Current)'), res.get('Williams %R (Daily)'), res.get('Williams %R (Weekly)')], 'Divergencia': [res.get('Williams Divergence'), res.get('Williams Div Strength')], 'Señal multi-timeframe': [res.get('Williams Combined Signal'), res.get('Williams Combined Strength')], 'Fuerza señal': res.get('Williams Signal Strength'), 'OBV': res.get('OBV Trend'), 'Alineación tendencia': res.get('TrendAlignment'), 'Williams hace 1 y 2 semanas': [res.get('Williams %R (1w ago)'), res.get('Williams %R (2w ago)')]}, 'method': 'Parte de 50. Williams actual <−90 suma 15, <−80 suma 12, <−70 suma 8; >−10 resta 15, >−20 resta 12, >−30 resta 8. Añade/resta por divergencia (hasta 25), señal combinada (12/20), fuerza de señal (hasta 15), OBV y tendencia (10 cada uno), y momentum semanal (5). Se limita a 0–100.'},
                    'volumen': {'name': 'P8 Volumen', 'inputs': {'Ratio de volumen': res.get('Volume Ratio'), 'OBV': res.get('OBV Trend'), 'Divergencia precio/volumen': res.get('Price-Volume Div'), 'MFI': res.get('MFI Level')}, 'method': 'Parte de 50. Ratio >2 +10 o >1.5 +5; OBV acumulación +10 o distribución −10; divergencia alcista +10 o bajista −10; MFI sobrevendido +5 o sobrecomprado −5.'},
                }
                raw_scores = res.get('_raw_scores', {})
                principle_details = {
                    key: {**detail, 'rawScore': round(safe_float(raw_scores.get(key, 50)), 2), 'adjustedScore': round(norm_scores.get(key, 50), 2)}
                    for key, detail in principle_inputs.items()
                }
                res['_score_explanation'] = {
                    'weights': dict(weights),
                    'scores': dict(norm_scores),
                    'contributions': {k: round(norm_scores[k] * weights.get(k, 0) / total_weight, 2) for k in norm_scores},
                    'weightedAverage': round(weighted_average, 2),
                    'dispersionPenalty': round(disp, 2),
                    'scoreAfterDispersion': round(weighted_average - disp, 2),
                    'riskCap': risk_cap,
                    'riskReasons': res.get('Cap Reasons', ''),
                    'scoreFinal': final,
                    'sectorNormalized': res['Sector Normalized'] == 'Sí',
                    'principles': principle_details,
                }
            except Exception as e:
                logger.warning(f"{sym}: recompute post-norm falló: {e}")

        # ── Construir all_results en el orden original ──
        for idx in range(len(symbols)):
            if idx in ticker_results:
                _, results, _ = ticker_results[idx]
            else:
                results = {key: defaults[key] for key in ranges.keys()}
                results['Alertas'] = "ERROR: Sin resultados"

            sym = symbols[idx]
            if sym in cartera_map:
                results['Cartera'] = cartera_map[sym]
            else:
                results['Cartera'] = 'No'

            for key in ranges.keys():
                all_results[key].append([sanitize_for_sheets(results.get(key, defaults.get(key)))])
            all_results['_Score Explanation'].append([results.get('_score_explanation')])

        write_to_sheets(worksheet, all_results, symbols)

        try:
            score_sheet = sh.worksheet(SCORESHEET_NAME)
        except gspread.exceptions.WorksheetNotFound:
            score_sheet = sh.add_worksheet(title=SCORESHEET_NAME, rows=50, cols=20)
            headers = ["Ticker", "Score_Final", "Grade", "P1_Precio", "P2_Crecimiento",
                       "P3_Tendencia", "P4_Consistencia", "P5_Valoracion",
                       "P6_Soportes", "P7_Williams", "P8_Volumen", "Alertas"]
            score_sheet.update('A1:L1', [headers])

        score_data = []
        for i, sym in enumerate(symbols):
            score_data.append([
                sym,
                sanitize_for_sheets(all_results['Score_Final'][i][0]),
                sanitize_for_sheets(all_results['Grade'][i][0]),
                sanitize_for_sheets(all_results['Score_Precio'][i][0]),
                sanitize_for_sheets(all_results['Score_Crecimiento'][i][0]),
                sanitize_for_sheets(all_results['Score_Tendencia'][i][0]),
                sanitize_for_sheets(all_results['Score_Consistencia'][i][0]),
                sanitize_for_sheets(all_results['Score_Valoracion'][i][0]),
                sanitize_for_sheets(all_results['Score_Soportes'][i][0]),
                sanitize_for_sheets(all_results['Score_Williams'][i][0]),
                sanitize_for_sheets(all_results['Score_Volumen'][i][0]),
                sanitize_for_sheets(all_results['Alertas'][i][0]),
            ])
        score_sheet.update(range_name=f'A2:L{1+len(score_data)}', values=score_data)
        logger.info(f"✅ Pestaña '{SCORESHEET_NAME}' actualizada con {len(score_data)} tickers.")
        logger.info("🎉 ¡Proceso completado!")

                # Subir a Firestore
        try:
            from firebase_uploader import upload_to_firestore
            upload_to_firestore(all_results, symbols)
        except Exception as e:
            logger.error(f"❌ Error subiendo a Firestore: {e}")
                # ── Snapshot logging (Sprint 3) ──
        try:
            from snapshot_logger import log_snapshot
            log_snapshot(all_results, symbols)
        except Exception as e:
            logger.error(f"❌ Snapshot logging falló: {e}")

    except gspread.exceptions.SpreadsheetNotFound:
        logger.error(f'❌ Hoja "{SPREADSHEET_NAME}" no encontrada.')
    except gspread.exceptions.WorksheetNotFound:
        logger.error(f'❌ Pestaña "{WORKSHEET_NAME}" no encontrada.')
    except Exception as e:
        import traceback
        logger.error(f"❌ Error inesperado: {e}")
        traceback.print_exc()
    
    finally:
        _YF_INFO_EXECUTOR.shutdown(wait=False)  
        _session.close()

if __name__ == "__main__":
    main()
