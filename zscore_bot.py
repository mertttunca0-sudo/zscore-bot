"""
Uptrick: Universal Z-Score Valuation -> Telegram alarm botu
-----------------------------------------------------------
TradingView'daki indikatorun varsayilan ayarlarini Python'da hesaplar ve
"Up" (AL) / "Down" (SAT) sinyali olusunca Telegram'a mesaj atar.

Orijinal indikator: (c) Uptrick, CC BY-SA 4.0
"""

import json
from datetime import datetime, timedelta, timezone
import os
import socket
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, wait

# --- Takilma korumasi -------------------------------------------------
# Cevap vermeyen bir veri kaynagi botu saatlerce kilitlemesin diye:
RUN_LIMIT_S = 11 * 60        # bot ne olursa olsun bu surede kendini kapatir
PREFETCH_LIMIT_S = 7 * 60    # veri indirme icin toplam sure
DOWNLOAD_LIMIT_S = 9 * 60    # bu sureden sonra yeni indirme baslatilmaz
SOURCE_TIMEOUT_S = 60        # tek bir indirme (Dukascopy / Yahoo) en fazla bu kadar bekler
socket.setdefaulttimeout(30) # zaman asimi verilmemis tum baglantilar icin
_T0 = time.time()


def _watchdog() -> None:
    print(f"!!! Bot {RUN_LIMIT_S // 60} dakikada bitmedi, zorla kapatiliyor (takilma korumasi)", flush=True)
    os._exit(1)


def _with_deadline(fn, seconds: float, what: str):
    """fn()'i ayri bir is parcaciginda calistirir; suresinde bitmezse TimeoutError."""
    box = {}

    def run():
        try:
            box["v"] = fn()
        except BaseException as e:  # noqa: BLE001
            box["e"] = e

    t = threading.Thread(target=run, daemon=True)
    t.start()
    t.join(seconds)
    if t.is_alive():
        raise TimeoutError(f"{what}: {int(seconds)} sn icinde cevap gelmedi")
    if "e" in box:
        raise box["e"]
    return box["v"]


_DUKA_TIMEOUTS = []           # bu calismada cevap vermeyen Dukascopy istekleri
DUKA_MAX_TIMEOUTS = 2         # bu kadar zaman asimindan sonra Dukascopy atlanir, Yahoo kullanilir


def _check_download_time(what: str) -> None:
    if time.time() - _T0 > DOWNLOAD_LIMIT_S:
        raise RuntimeError(f"{what}: sure doldu, indirme atlandi")

import numpy as np
import pandas as pd
import requests

# =====================================================================
# AYARLAR  (sadece bu bolumu degistirmen yeterli)
# =====================================================================

# TradingView adi  ->  veri kaynagindaki karsiligi
#   "yahoo:XXX"   = Yahoo Finance sembolu
#   "binance:XXX" = Binance sembolu (kripto, orn. "binance:ETHUSDT")
#   "gramaltin"   = Ons altin x USD/TRY / 31.1035 (XAUTRYG icin)
SYMBOLS = {
    # "duka:X|yahoo:Y" = once Dukascopy, olmazsa Yahoo
    "XAUUSD":  "duka:XAU/USD|yahoo:GC=F",
    "XAGUSD":  "duka:XAG/USD|yahoo:SI=F",
    "USDX":    "duka:DOLLAR.IDX/USD|yahoo:DX-Y.NYB",
    "USOIL":   "duka:LIGHT.CMD/USD|yahoo:CL=F",
    "BTCUSD":  "duka:BTC/USD|yahoo:BTC-USD",
    "EURUSD":  "duka:EUR/USD|yahoo:EURUSD=X",
    "AUDUSD":  "duka:AUD/USD|yahoo:AUDUSD=X",
    "GBPUSD":  "duka:GBP/USD|yahoo:GBPUSD=X",
    "XAUTRYG": "gramduka|gramaltin",          # ons altin x USD/TRY / 31.1035
    "USDCHF":  "duka:USD/CHF|yahoo:USDCHF=X",
    "USDCAD":  "duka:USD/CAD|yahoo:USDCAD=X",
    "SWI20":   "duka:CHE.IDX/CHF|yahoo:^SSMI",
    "NAS100":  "duka:USATECH.IDX/USD|yahoo:NQ=F",
    "AUS200":  "duka:AUS.IDX/AUD|yahoo:^AXJO",
    "GBPCHF":  "duka:GBP/CHF|yahoo:GBPCHF=X",
    "GBPCAD":  "duka:GBP/CAD|yahoo:GBPCAD=X",
    "GBPAUD":  "duka:GBP/AUD|yahoo:GBPAUD=X",
    "EURNZD":  "duka:EUR/NZD|yahoo:EURNZD=X",
    "AUDCHF":  "duka:AUD/CHF|yahoo:AUDCHF=X",
    "EURGBP":  "duka:EUR/GBP|yahoo:EURGBP=X",
    "JPN225":  "duka:JPN.IDX/JPY|yahoo:^N225",
    "NZDUSD":  "duka:NZD/USD|yahoo:NZDUSD=X",
    "SP500":   "duka:USA500.IDX/USD|yahoo:ES=F",
    "GER40":   "duka:DEU.IDX/EUR|yahoo:^GDAXI",  # DE30 ile ayni endeks
    "USDJPY":  "duka:USD/JPY|yahoo:USDJPY=X",
    "FRA40":   "duka:FRA.IDX/EUR|yahoo:^FCHI",
    # --- MT5 listesinden eklenenler (14.12.2026) ---
    # Forex
    "AUDCAD":  "duka:AUD/CAD|yahoo:AUDCAD=X",
    "AUDJPY":  "duka:AUD/JPY|yahoo:AUDJPY=X",
    "AUDNZD":  "duka:AUD/NZD|yahoo:AUDNZD=X",
    "CADCHF":  "duka:CAD/CHF|yahoo:CADCHF=X",
    "CADJPY":  "duka:CAD/JPY|yahoo:CADJPY=X",
    "CHFJPY":  "duka:CHF/JPY|yahoo:CHFJPY=X",
    "CHFSGD":  "duka:CHF/SGD|yahoo:CHFSGD=X",
    "EURAUD":  "duka:EUR/AUD|yahoo:EURAUD=X",
    "EURCAD":  "duka:EUR/CAD|yahoo:EURCAD=X",
    "EURCHF":  "duka:EUR/CHF|yahoo:EURCHF=X",
    "EURDKK":  "duka:EUR/DKK|yahoo:EURDKK=X",
    "EURHKD":  "duka:EUR/HKD|yahoo:EURHKD=X",
    "EURHUF":  "duka:EUR/HUF|yahoo:EURHUF=X",
    "EURJPY":  "duka:EUR/JPY|yahoo:EURJPY=X",
    "EURNOK":  "duka:EUR/NOK|yahoo:EURNOK=X",
    "EURPLN":  "duka:EUR/PLN|yahoo:EURPLN=X",
    "EURSEK":  "duka:EUR/SEK|yahoo:EURSEK=X",
    "EURSGD":  "duka:EUR/SGD|yahoo:EURSGD=X",
    "EURTRY":  "duka:EUR/TRY|yahoo:EURTRY=X",
    "EURZAR":  "duka:EUR/ZAR|yahoo:EURZAR=X",
    "GBPDKK":  "duka:GBP/DKK|yahoo:GBPDKK=X",
    "GBPJPY":  "duka:GBP/JPY|yahoo:GBPJPY=X",
    "GBPNOK":  "duka:GBP/NOK|yahoo:GBPNOK=X",
    "GBPNZD":  "duka:GBP/NZD|yahoo:GBPNZD=X",
    "GBPSEK":  "duka:GBP/SEK|yahoo:GBPSEK=X",
    "GBPSGD":  "duka:GBP/SGD|yahoo:GBPSGD=X",
    "NZDCAD":  "duka:NZD/CAD|yahoo:NZDCAD=X",
    "NZDCHF":  "duka:NZD/CHF|yahoo:NZDCHF=X",
    "NZDJPY":  "duka:NZD/JPY|yahoo:NZDJPY=X",
    "NZDSGD":  "duka:NZD/SGD|yahoo:NZDSGD=X",
    "SGDJPY":  "duka:SGD/JPY|yahoo:SGDJPY=X",
    "USDCNH":  "duka:USD/CNH|yahoo:USDCNH=X",
    "USDDKK":  "duka:USD/DKK|yahoo:USDDKK=X",
    "USDHKD":  "duka:USD/HKD|yahoo:USDHKD=X",
    "USDHUF":  "duka:USD/HUF|yahoo:USDHUF=X",
    "USDMXN":  "duka:USD/MXN|yahoo:USDMXN=X",
    "USDNOK":  "duka:USD/NOK|yahoo:USDNOK=X",
    "USDPLN":  "duka:USD/PLN|yahoo:USDPLN=X",
    "USDSEK":  "duka:USD/SEK|yahoo:USDSEK=X",
    "USDSGD":  "duka:USD/SGD|yahoo:USDSGD=X",
    "USDTHB":  "duka:USD/THB|yahoo:USDTHB=X",
    "USDTRY":  "duka:USD/TRY|yahoo:USDTRY=X",
    "USDZAR":  "duka:USD/ZAR|yahoo:USDZAR=X",
    "USDAED":  "yahoo:USDAED=X",
    "USDBRL":  "yahoo:USDBRL=X",
    "USDKRW":  "yahoo:USDKRW=X",
    # Emtia / kripto
    "XAUEUR":   "duka:XAU/EUR",
    "BRENT":    "duka:BRENT.CMD/USD|yahoo:BZ=F",
    "NGAS":     "duka:GAS.CMD/USD|yahoo:NG=F",
    "ETHUSD":   "duka:ETH/USD|yahoo:ETH-USD",
    # Endeksler
    "US30":     "duka:USA30.IDX/USD|yahoo:^DJI",
    "US2000":   "duka:USSC2000.IDX/USD|yahoo:^RUT",
    "US400":    "yahoo:^MID",
    "USFANG":   "yahoo:^NYFANG",
    "VIX":      "duka:VOL.IDX/USD|yahoo:^VIX",
    "UK100":    "duka:GBR.IDX/GBP|yahoo:^FTSE",
    "EU50":     "duka:EUS.IDX/EUR|yahoo:^STOXX50E",
    "IT40":     "duka:ITA.IDX/EUR|yahoo:FTSEMIB.MI",
    "NETH25":   "duka:NLD.IDX/EUR|yahoo:^AEX",
    "SPAIN35":  "duka:ESP.IDX/EUR|yahoo:^IBEX",
    "GERMID50": "yahoo:^MDAXI",
    "GERTECH30": "yahoo:^TECDAX",
    "HK50":     "duka:HKG.IDX/HKD|yahoo:^HSI",
    "CHINAH":   "yahoo:^HSCE",
    "CHN50":    "duka:CHI.IDX/USD|yahoo:XIN9.FGI",
    "TAIWAN":   "yahoo:^TWII",
    "SING30":   "duka:SGD.IDX/SGD|yahoo:^STI",
    "SA40":     "duka:SOA.IDX/ZAR|yahoo:^J200.JO",
    "CA60":     "yahoo:^GSPTSE",
}

# Karsilastirma: her mesajda Yahoo'nun degerlerini de goster
COMPARE_YAHOO = True
# Sadece Yahoo'da olusan (Dukascopy'de olmayan) sinyalleri de "Sadece Yahoo" diye gonder
SEND_YAHOO_ONLY = False   # puansiz karsilastirma mesajlari kapali
MIN_STRENGTH = 4          # sadece 4/5 ve 5/5 guclu sinyaller gonderilir
# Strateji filtresi: sadece endeks AL sinyalleri, 4 saat ve ustu. SAT mesaji = acik AL'i kapat (puan sarti yok).
STRATEGY_FILTER = False   # True yaparsan: sadece endeks AL, 4 saat ve ustu
FILTER_TFS = {"4h", "12h", "1d"}
INDEXES = {"SWI20", "NAS100", "AUS200", "JPN225", "SP500", "GER40", "FRA40", "US30", "US2000", "US400",
           "USFANG", "UK100", "EU50", "IT40", "NETH25", "SPAIN35", "GERMID50", "GERTECH30", "HK50",
           "CHINAH", "CHN50", "TAIWAN", "SING30", "SA40", "CA60"}

# Zaman dilimleri: "15m", "30m", "1h", "4h", "12h", "1d" (ayrica "2h", "6h", "7h" de olur)
TIMEFRAMES = ["30m", "1h", "4h", "12h", "1d"]   # 15m kaldirildi

# Indikator ayarlari (TradingView'daki varsayilanlar)
LENGTH = 100          # Z-Score Lookback
ROC_LEN = 10          # ROC Length
BUY_LEVEL = -2.0      # Z = -2 cizgisi
SELL_LEVEL = 2.0      # Z = +2 cizgisi

BB_LEN = 20          # Bollinger Basis Length
BB_MULT = 2.0        # Bollinger Deviation Multiplier

# Hangi bilesenler kullanilsin (senin TradingView ayarlarin)
USE_VWAP = False
USE_SORTINO = False
USE_ROC = True
USE_PRICE = True
USE_PCTB = True      # Bollinger %B
USE_OMEGA = True
USE_SHARPE = True

# WaveTrend onayi (Mert Full Merged ile ayni hesap)
WT_CONFIRM = True     # False yaparsan onay aranmaz
WT_N1 = 10            # Channel Length
WT_N2 = 21            # Average Length
WT_BUY_LEVEL = -50.0  # BUY onayi: sari cizgi maviyi YUKARI keserken bunun ALTINDA olmali
WT_SELL_LEVEL = 45.0  # SELL onayi: sari cizgi maviyi ASAGI keserken bunun USTUNDE olmali
CONFIRM_BARS = 3      # Z-Skor sinyali ile WaveTrend donusu arasinda en fazla kac mum olabilir

# --- Sinyal gucu ---
# Ust zaman dilimi onayi: sinyal geldiginde ust zaman diliminde Z-Skor ayni tarafta mi?
HIGHER_TF = {"15m": "1h", "30m": "4h", "1h": "4h", "4h": "1d", "12h": "1d"}
HTF_LEVEL = 1.0          # ust TF Z-Skor -1 altindaysa BUY'i, +1 ustundeyse SELL'i destekler

# --- Fiyat seviyeleri ---
ATR_LEN = 14             # ATR uzunlugu
SWING_BARS = 10          # stop icin son kac mumun dip/tepesine bakilsin
STOP_ATR_PAD = 0.25      # stop, dip/tepenin bu kadar ATR otesine konur
TP1_R = 1.0              # Hedef 1 = risk x 1
TP2_R = 2.0              # Hedef 2 = risk x 2

# Bayat sinyal korumasi: bot gec calisirsa eski sinyalleri GONDERME.
# Sinyal mumu kapandiktan en fazla bu kadar dakika sonra gonderilir (0 = sinir yok).
MAX_SIGNAL_AGE_MIN = 45

# Hangi durumlarda mesaj gelsin
ALERT_SIGNALS = True     # Grafikteki Up / Down etiketleri
ALERT_ZONES = True       # Asiri alim (+2 ustu) / asiri satim (-2 alti) bolgesine giris

# Yahoo'da vadeliler ~10 dk gecikmeli; mum kapandiktan bu kadar dakika sonra
# "kapandi" sayilir (yoksa eksik mumla yanlis sinyal cikabilir)
YAHOO_DELAY_MIN = 15
YAHOO_FAST_DELAY_MIN = 1   # Yahoo forex (=X) ve kripto (-USD) anlik geliyor, 15 dk beklemeye gerek yok


def _yahoo_delay(ticker: str) -> int:
    return YAHOO_FAST_DELAY_MIN if ticker.endswith(("=X", "-USD")) else YAHOO_DELAY_MIN

STATE_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "state.json")

# =====================================================================

TELEGRAM_TOKEN = os.environ.get("TELEGRAM_TOKEN", "")
OANDA_TOKEN = os.environ.get("OANDA_TOKEN", "").strip()
OANDA_ENV = os.environ.get("OANDA_ENV", "practice").strip().lower()  # practice = demo, live = gercek
OANDA_HOST = "https://api-fxtrade.oanda.com" if OANDA_ENV == "live" else "https://api-fxpractice.oanda.com"
OANDA_PRICE = "B"   # B = bid (TradingView OANDA grafikleri gibi), M = orta fiyat
OANDA_GRAN = {"15m": "M15", "30m": "M30", "1h": "H1", "2h": "H2", "4h": "H4", "6h": "H6",
              "12h": "H12", "1d": "D"}
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "")

BINANCE_HOSTS = ["https://data-api.binance.vision", "https://api.binance.com"]
TF_MIN = {"15m": 15, "30m": 30, "1h": 60, "2h": 120, "4h": 240, "6h": 360, "7h": 420, "12h": 720, "1d": 1440}
YAHOO_NATIVE = {"15m": "60d", "30m": "60d", "1h": "730d", "1d": "10y"}
BINANCE_NATIVE = {"15m", "30m", "1h", "2h", "4h", "6h", "12h", "1d"}
GRAM_PER_OZ = 31.1034768


def now_utc() -> pd.Timestamp:
    return pd.Timestamp.now(tz="UTC")


# ---------------------------------------------------------------------
# Veri
# ---------------------------------------------------------------------
def _yahoo_raw(ticker: str, interval: str) -> pd.DataFrame:
    import yfinance as yf

    last = None
    for attempt in range(3):
        try:
            df = _with_deadline(
                lambda: yf.Ticker(ticker).history(
                    period=YAHOO_NATIVE[interval], interval=interval, auto_adjust=False
                ),
                SOURCE_TIMEOUT_S, f"Yahoo {ticker} {interval}",
            )
            if not df.empty:
                df = df.rename(columns=str.lower)[["open", "high", "low", "close", "volume"]]
                return df.dropna(subset=["open", "high", "low", "close"])
            last = "bos veri"
        except Exception as e:
            last = e
        time.sleep(2 + attempt * 3)
    raise RuntimeError(f"Yahoo verisi alinamadi ({ticker} {interval}): {last}")


def _binance_raw(symbol: str, interval: str, pages: int = 1) -> pd.DataFrame:
    rows, end = [], None
    for _ in range(pages):
        params = {"symbol": symbol.upper(), "interval": interval, "limit": 1000}
        if end:
            params["endTime"] = end
        data, last = None, None
        for host in BINANCE_HOSTS:
            try:
                r = requests.get(f"{host}/api/v3/klines", params=params, timeout=20)
                r.raise_for_status()
                data = r.json()
                break
            except Exception as e:
                last = e
        if data is None:
            raise RuntimeError(f"Binance verisi alinamadi: {last}")
        if not data:
            break
        rows = data + rows
        end = data[0][0] - 1
    df = pd.DataFrame(rows).iloc[:, :6]
    df.columns = ["t", "open", "high", "low", "close", "volume"]
    df = df.astype(float).drop_duplicates("t")
    df.index = pd.to_datetime(df.pop("t"), unit="ms", utc=True)
    return df


def _oanda_raw(instrument: str, tf: str) -> pd.DataFrame:
    if not OANDA_TOKEN:
        raise RuntimeError("OANDA_TOKEN tanimli degil")
    r = requests.get(
        f"{OANDA_HOST}/v3/instruments/{instrument}/candles",
        headers={"Authorization": f"Bearer {OANDA_TOKEN}"},
        params={"granularity": OANDA_GRAN[tf], "count": 3000, "price": OANDA_PRICE,
                "dailyAlignment": 17, "alignmentTimezone": "America/New_York"},
        timeout=30,
    )
    if not r.ok:
        raise RuntimeError(f"OANDA {instrument} {tf}: HTTP {r.status_code} {r.text[:120]}")
    key = {"B": "bid", "A": "ask", "M": "mid"}[OANDA_PRICE]
    rows = [
        (c["time"], float(c[key]["o"]), float(c[key]["h"]), float(c[key]["l"]),
         float(c[key]["c"]), float(c.get("volume", 0)))
        for c in r.json().get("candles", []) if c.get("complete")
    ]
    if not rows:
        raise RuntimeError(f"OANDA {instrument} {tf}: bos veri")
    df = pd.DataFrame(rows, columns=["time", "open", "high", "low", "close", "volume"])
    df.index = pd.to_datetime(df.pop("time"), utc=True).dt.tz_convert("America/New_York")
    df.index.name = None
    df = df[~df.index.duplicated(keep="last")].sort_index()
    df = df.copy()
    # OANDA islem gunu 17:00 New York'ta baslar
    df["session"] = (df.index + pd.Timedelta(hours=7)).date
    return df


DUKA_LOOKBACK_DAYS = {"15m": 20, "30m": 40, "1h": 420, "1d": 1100}
DUKA_DELAY_MIN = 0   # Dukascopy mumu kapanir kapanmaz kullanilir (eskiden 2 dk bekliyordu)


def _duka_frame(rows) -> pd.DataFrame:
    """Dukascopy kutuphanesinin dondurdugu veriyi standart OHLCV tablosuna cevir."""
    if isinstance(rows, pd.DataFrame):
        df = rows.copy()
    else:
        rows = list(rows)
        if not rows:
            return pd.DataFrame()
        try:
            import dukascopy_python as duka
            df = duka.to_dataframe(rows)
        except Exception:
            from dataclasses import asdict, is_dataclass
            df = pd.DataFrame([asdict(r) if is_dataclass(r) else dict(r) for r in rows])
    df.columns = [str(c).lower() for c in df.columns]
    for tcol in ("timestamp", "time", "date", "datetime"):
        if tcol in df.columns:
            df.index = pd.to_datetime(df.pop(tcol), utc=True)
            break
    if df.index.tz is None:
        df.index = pd.to_datetime(df.index, utc=True)
    if "volume" not in df.columns:
        df["volume"] = 0.0
    df = df[["open", "high", "low", "close", "volume"]].astype(float)
    df = df[~df.index.duplicated(keep="last")].sort_index()
    df.index.name = None
    return df


def _duka_instrument(name: str):
    """'XAU/USD' gibi ismi kutuphanenin kendi sabitine cevir (I_XAU_USD)."""
    import re as _re
    from dukascopy_python import instruments as I
    const = "I_" + _re.sub(r"[^A-Za-z0-9]+", "_", name).strip("_").upper()
    if hasattr(I, const):
        return getattr(I, const)
    # Bulunamazsa: benzer isimleri teshis icin listele
    key = _re.split(r"[^A-Za-z0-9]+", name)[0].upper()
    similar = [n for n in dir(I) if n.startswith("I_") and key in n][:8]
    raise RuntimeError(f"isim bulunamadi ({const}); benzerleri: {similar}")


def _duka_raw(instrument: str, tf: str) -> pd.DataFrame:
    if len(_DUKA_TIMEOUTS) >= DUKA_MAX_TIMEOUTS:
        raise RuntimeError("Dukascopy bu calismada cevap vermiyor, atlandi")
    import dukascopy_python as duka
    end = datetime.now(timezone.utc)
    start = end - timedelta(days=DUKA_LOOKBACK_DAYS[tf])
    n, unit_name = {"15m": (15, "MINUTE"), "30m": (30, "MINUTE"), "1h": (1, "HOUR"), "1d": (1, "DAY")}[tf]
    unit = getattr(duka.TimeUnit, unit_name)
    inst = _duka_instrument(instrument)
    errs = []
    for version in (2, None):
        try:
            kw = {"version": version} if version else {}
            df = _with_deadline(
                lambda: _duka_frame(duka.fetch_candles(inst, n, unit, duka.OfferSide.BID, start, end, **kw)),
                SOURCE_TIMEOUT_S, f"Dukascopy {instrument} {tf}",
            )
            if len(df):
                return df
            errs.append(f"v{version}: bos veri")
        except TimeoutError as e:
            errs.append(f"v{version}: {e}")
            _DUKA_TIMEOUTS.append(instrument)
            break
        except Exception as e:
            errs.append(f"v{version}: {e}")
    raise RuntimeError(f"Dukascopy {instrument} {tf}: " + " / ".join(e[:200] for e in errs))


def _closed(df: pd.DataFrame, minutes: int, delay_min: int) -> pd.DataFrame:
    """Sadece kapanmis (ve veri gecikmesi kadar beklenmis) mumlari birak."""
    end = df.index + pd.Timedelta(minutes=minutes + delay_min)
    return df[end <= now_utc()]


def _with_session(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df["session"] = df.index.date  # yerel (borsa saati) tarih: VWAP sifirlanmasi
    return df


DIAG = []  # test mesajinda gosterilecek ilk Dukascopy hatalari


def _duka_info() -> str:
    try:
        import importlib.metadata as md
        import dukascopy_python as duka
        names = [n for n in dir(duka) if not n.startswith("_")]
        return f"dukascopy-python {md.version('dukascopy-python')} | {', '.join(names)[:600]}"
    except Exception as e:
        return f"dukascopy-python yuklenemedi: {e}"


class Data:
    """Bir calismada her veriyi bir kez indirir."""

    def __init__(self):
        self.cache = {}
        self.used = {}

    def base(self, source: str, interval: str) -> pd.DataFrame:
        key = (source, interval)
        if key not in self.cache:
            try:
                self.cache[key] = self._load(source, interval)
            except Exception as e:
                self.cache[key] = e   # ayni basarisiz indirmeyi tekrar deneme
                raise
        if isinstance(self.cache[key], Exception):
            raise self.cache[key]
        if self.cache[key] is None:
            raise RuntimeError(f"veri indirilemedi ({source} {interval})")
        return self.cache[key]

    def _load(self, source: str, interval: str) -> pd.DataFrame:
        m = TF_MIN[interval]
        if source == "gramaltin":
            if OANDA_TOKEN:
                try:
                    gc = self.get("oanda:XAU_USD", interval)
                    fx = self.get("oanda:USD_TRY", interval)
                    # Ayni kaynak, ayni mum saatleri: dogrudan eslestir
                    j = gc.drop(columns=["session"]).join(fx["close"].rename("fx"), how="inner")
                    for c in ["open", "high", "low", "close"]:
                        j[c] = j[c] * j["fx"] / GRAM_PER_OZ
                    j = j.drop(columns=["fx"])
                    j["session"] = gc["session"].reindex(j.index)
                    self.used[("gramaltin", interval)] = "oanda:gram"
                    return j
                except Exception as e:
                    print(f"Gram altin OANDA'dan alinamadi, Yahoo kullaniliyor: {e}")
            self.used[("gramaltin", interval)] = "yahoo:gram"
            if interval not in YAHOO_NATIVE:
                return resample_session(self.base("gramaltin", "1h"), m)
            return self._gram_yahoo(interval)
        if source == "gramduka":
            gc = self.get("duka:XAU/USD", interval)
            fx = self.get("duka:USD/TRY", interval)
            j = gc.drop(columns=["session"]).join(fx["close"].rename("fx"), how="inner")
            for c in ["open", "high", "low", "close"]:
                j[c] = j[c] * j["fx"] / GRAM_PER_OZ
            j = j.drop(columns=["fx"])
            j["session"] = gc["session"].reindex(j.index)
            return j
        kind, sym = source.split(":", 1)
        _check_download_time(source)
        if kind == "duka":
            df = _duka_raw(sym, interval)
            df = _closed(df, m, DUKA_DELAY_MIN)
            df.index = df.index.tz_convert("America/New_York")
            df["session"] = (df.index + pd.Timedelta(hours=7)).date  # OANDA/TradingView gibi 17:00 NY
            return df
        if kind == "oanda":
            return _oanda_raw(sym, interval)
        if kind == "yahoo":
            df = _yahoo_raw(sym, interval)
            return _with_session(_closed(df, m, _yahoo_delay(sym)))
        if kind == "binance":
            df = _binance_raw(sym, interval)
            return _with_session(_closed(df, m, 0))
        raise ValueError(f"Bilinmeyen kaynak: {source}")

    def _gram_yahoo(self, interval: str) -> pd.DataFrame:
        gc = self.base("yahoo:GC=F", interval)
        fx = self.base("yahoo:USDTRY=X", interval)
        a = gc.drop(columns=["session"]).copy()
        b = fx["close"].copy()
        if interval == "1d":
            a.index = pd.DatetimeIndex(a.index.date).tz_localize("Europe/Istanbul")
            b.index = pd.DatetimeIndex(b.index.date).tz_localize("Europe/Istanbul")
            b = b[~b.index.duplicated(keep="last")]
            j = a.join(b.rename("fx"), how="inner")
        else:
            a.index = a.index.tz_convert("UTC")
            b.index = b.index.tz_convert("UTC")
            j = a.join(b.rename("fx"), how="inner")
            j.index = j.index.tz_convert("Europe/Istanbul")
        for c in ["open", "high", "low", "close"]:
            j[c] = j[c] * j["fx"] / GRAM_PER_OZ
        return _with_session(j.drop(columns=["fx"]))

    def get(self, source: str, tf: str) -> pd.DataFrame:
        if "|" in source:
            errs = []
            for part in source.split("|"):
                try:
                    df = self.get(part, tf)
                    self.used[(source, tf)] = part
                    return df
                except Exception as e:
                    errs.append(str(e)[:300])
                    msg = f"{part} {tf}: {str(e)[:300]}"
                    print(f"Kaynak hatasi -> {msg}")
                    if part.startswith(("duka", "gramduka")) and len(DIAG) < 15 \
                            and not any(d.startswith(part + " ") for d in DIAG):
                        DIAG.append(msg)
            raise RuntimeError(" / ".join(errs))
        kind = source.split(":", 1)[0]
        if kind in ("oanda", "gramaltin", "gramduka"):
            return self.base(source, tf)
        if kind == "duka":
            if tf in DUKA_LOOKBACK_DAYS:
                return self.base(source, tf)
            return resample_session(self.base(source, "1h"), TF_MIN[tf])
        if kind == "binance" and tf in BINANCE_NATIVE:
            return self.base(source, tf)
        if kind in ("yahoo", "gramaltin") and tf in YAHOO_NATIVE:
            return self.base(source, tf)
        if kind == "binance":
            key = (source, "1h_long")
            if key not in self.cache:
                df = _binance_raw(source.split(":", 1)[1], "1h", pages=5)
                self.cache[key] = _with_session(_closed(df, 60, 0))
            hourly = self.cache[key]
        else:
            hourly = self.base(source, "1h")
        return resample_session(hourly, TF_MIN[tf])


def resample_session(h: pd.DataFrame, minutes: int) -> pd.DataFrame:
    """
    1 saatlik mumlardan 4h / 7h gibi mumlar olusturur.
    TradingView gibi her gun (seans) basindan itibaren sayar; gun sonunda kesilir.
    """
    if h.empty:
        return h
    step = pd.Timedelta(minutes=minutes)
    ts = h.index.to_series()
    first = ts.groupby(h["session"]).transform("min")
    bucket = ((ts - first) // step).astype(int)
    start = first + bucket * step
    g = h.assign(_start=start).groupby("_start", sort=True)
    out = pd.DataFrame({
        "open": g["open"].first(),
        "high": g["high"].max(),
        "low": g["low"].min(),
        "close": g["close"].last(),
        "volume": g["volume"].sum(),
        "session": g["session"].first(),
    })
    # Son mum tamamlandi mi?
    last_start = out.index[-1]
    last_hour_end = h.index[-1] + pd.Timedelta(hours=1)
    done = (last_start + step <= now_utc()) or (now_utc() - last_hour_end >= pd.Timedelta(minutes=120))
    return out if done else out.iloc[:-1]


# ---------------------------------------------------------------------
# Pine Script fonksiyonlarinin karsiliklari
# (Pine'da ta.sma / ta.stdev, na degerleri atlayip son N gecerli degere bakar)
# ---------------------------------------------------------------------
def pine_sma(s: pd.Series, n: int) -> pd.Series:
    c = s.dropna()
    return c.rolling(n).mean().reindex(s.index).ffill()


def pine_stdev(s: pd.Series, n: int) -> pd.Series:
    c = s.dropna()
    return c.rolling(n).std(ddof=0).reindex(s.index).ffill()  # Pine: populasyon std


def zscore(s: pd.Series, n: int) -> pd.Series:
    return (s - pine_sma(s, n)) / pine_stdev(s, n)


def safe_div(a, b):
    return (a / b).replace([np.inf, -np.inf], np.nan)


def compute_zavg(df: pd.DataFrame) -> pd.Series:
    close = df["close"]
    L = LENGTH
    returns = close.diff()
    neg_returns = returns.where(returns < 0)
    parts = []

    if USE_VWAP:
        vol = df["volume"].fillna(0)
        if (vol <= 0).mean() > 0.5:
            # Forex/endekslerde Yahoo hacim vermiyor -> esit agirlikli seans ortalamasi
            vol = pd.Series(1.0, index=df.index)
        hlc3 = (df["high"] + df["low"] + df["close"]) / 3
        pv = (hlc3 * vol).groupby(df["session"]).cumsum()
        vv = vol.groupby(df["session"]).cumsum()
        parts.append(zscore(safe_div(pv, vv), L))
    if USE_SORTINO:
        parts.append(zscore(pine_sma(safe_div(returns, pine_stdev(neg_returns, L)), L), L))
    if USE_ROC:
        roc = 100 * (close - close.shift(ROC_LEN)) / close.shift(ROC_LEN)
        parts.append(zscore(roc, L))
    if USE_PRICE:
        parts.append(zscore(close, L))
    if USE_PCTB:
        basis = close.rolling(BB_LEN).mean()
        dev = close.rolling(BB_LEN).std(ddof=0)
        pctb = safe_div(close - (basis - dev * BB_MULT), dev * (BB_MULT * 2))
        parts.append(zscore(pctb, L))
    if USE_OMEGA:
        up = returns.where(returns > 0, 0.0)
        dn = (-returns).where(returns < 0, 0.0)
        parts.append(zscore(safe_div(up.rolling(L).sum(), dn.rolling(L).sum()), L))
    if USE_SHARPE:
        parts.append(zscore(pine_sma(safe_div(returns, pine_stdev(returns, L)), L), L))

    if not parts:
        raise ValueError("En az bir bilesen secili olmali.")
    return pd.concat(parts, axis=1).mean(axis=1, skipna=False)


def atr(df: pd.DataFrame, n: int) -> pd.Series:
    prev_close = df["close"].shift(1)
    tr = pd.concat([df["high"] - df["low"], (df["high"] - prev_close).abs(),
                    (df["low"] - prev_close).abs()], axis=1).max(axis=1)
    return tr.ewm(alpha=1 / n, adjust=False).mean()  # Pine ta.atr (RMA)


def fmt(x: float) -> str:
    a = abs(x)
    d = 1 if a >= 1000 else 2 if a >= 100 else 3 if a >= 10 else 5
    return f"{x:,.{d}f}".replace(",", " ")


def strength(is_buy: bool, z_depth: float, wt: float, htf_z):
    """0-5 puan: Z derinligi (0-2) + WaveTrend derinligi (0-2) + ust TF onayi (0-1)."""
    pts, notes = 0, []
    zd = -z_depth if is_buy else z_depth
    if zd >= 3:
        pts += 2; notes.append(f"Z cok derin ({z_depth:+.2f})")
    elif zd >= 2.5:
        pts += 1; notes.append(f"Z derin ({z_depth:+.2f})")
    w = -wt if is_buy else wt
    if w >= 70:
        pts += 2; notes.append(f"WT cok derin ({wt:+.0f})")
    elif w >= 60:
        pts += 1; notes.append(f"WT derin ({wt:+.0f})")
    if htf_z is not None and not np.isnan(htf_z):
        if (is_buy and htf_z < -HTF_LEVEL) or (not is_buy and htf_z > HTF_LEVEL):
            pts += 1; notes.append(f"ust TF ayni yonde ({htf_z:+.2f})")
    if pts >= 4:
        label = "⭐⭐⭐ GUCLU"
    elif pts >= 2:
        label = "⭐⭐ ORTA"
    else:
        label = "⭐ ZAYIF"
    return f"{label} ({pts}/5)", notes


def levels(df: pd.DataFrame, t, is_buy: bool):
    a = atr(df, ATR_LEN)
    i = df.index.get_loc(t)
    win = df.iloc[max(0, i - SWING_BARS + 1): i + 1]
    entry = df["close"].iloc[i]
    pad = STOP_ATR_PAD * a.iloc[i]
    if is_buy:
        stop = win["low"].min() - pad
        risk = entry - stop
        tp1, tp2 = entry + TP1_R * risk, entry + TP2_R * risk
    else:
        stop = win["high"].max() + pad
        risk = stop - entry
        tp1, tp2 = entry - TP1_R * risk, entry - TP2_R * risk
    pct = 100 * risk / entry
    return entry, stop, tp1, tp2, pct


def wavetrend(df: pd.DataFrame) -> pd.Series:
    ap = (df["high"] + df["low"] + df["close"]) / 3
    esa = ap.ewm(span=WT_N1, adjust=False).mean()
    d = (ap - esa).abs().ewm(span=WT_N1, adjust=False).mean()
    ci = safe_div(ap - esa, 0.015 * d)
    return ci.ewm(span=WT_N2, adjust=False).mean()


def signals(z: pd.Series, wt: pd.Series) -> pd.DataFrame:
    prev = z.shift(1)
    buy = (z > BUY_LEVEL) & (prev <= BUY_LEVEL)      # ta.crossunder(zNeg2, zAvg)
    sell = (z < SELL_LEVEL) & (prev >= SELL_LEVEL)   # ta.crossover(zPos2, zAvg)
    os_in = (z < BUY_LEVEL) & (prev >= BUY_LEVEL)    # asiri satima giris
    ob_in = (z > SELL_LEVEL) & (prev <= SELL_LEVEL)  # asiri alima giris
    if not ALERT_SIGNALS:
        buy = sell = buy & False
    if not ALERT_ZONES:
        os_in = ob_in = os_in & False
    if WT_CONFIRM:
        # Mert Full Merged'deki sari nokta: wt1 (sari) wt2'yi (mavi) kesiyor
        wt2 = wt.rolling(4).mean()
        cross_up = (wt > wt2) & (wt.shift(1) <= wt2.shift(1)) & (wt < WT_BUY_LEVEL)
        cross_dn = (wt < wt2) & (wt.shift(1) >= wt2.shift(1)) & (wt > WT_SELL_LEVEL)
        buy, os_in = _pair(buy, os_in, cross_up)
        sell, ob_in = _pair(sell, ob_in, cross_dn)
    return pd.DataFrame({"z": z, "wt": wt, "buy": buy, "sell": sell, "os": os_in, "ob": ob_in})


def _recent(x: pd.Series, n: int) -> pd.Series:
    return x.fillna(False).astype(float).rolling(n, min_periods=1).max().astype(bool)


def _pair(z_sig: pd.Series, z_zone: pd.Series, wt_cross: pd.Series):
    """
    Z-Skor olayi ve WaveTrend donusu, en fazla CONFIRM_BARS mum arayla olmali.
    Mesaj, ikisinden SONRA gelenin mumunda bir kez gonderilir.
    """
    w = CONFIRM_BARS + 1
    z_any = z_sig | z_zone
    done = (_recent(z_any, w) & _recent(wt_cross, w) & (z_any | wt_cross)).fillna(False)
    # ayni dongu icin tekrar mesaj atma
    done = done & ~_recent(done.shift(1, fill_value=False), CONFIRM_BARS)
    by_sig = done & _recent(z_sig, w)
    by_zone = done & ~by_sig
    return by_sig, by_zone


# ---------------------------------------------------------------------
# Telegram & durum
# ---------------------------------------------------------------------
def send_telegram(text: str) -> None:
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        print("[Telegram ayarli degil] " + text.replace("\n", " | "))
        return
    for i in range(0, len(text), 3800):  # Telegram mesaj siniri
        r = requests.post(
            f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage",
            data={"chat_id": TELEGRAM_CHAT_ID, "text": text[i:i + 3800],
                  "disable_web_page_preview": True},
            timeout=20,
        )
        if not r.ok:
            print("Telegram hatasi:", r.status_code, r.text)


def load_state() -> dict:
    try:
        with open(STATE_FILE, encoding="utf-8") as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return {}


def save_state(state: dict) -> None:
    with open(STATE_FILE, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=2, sort_keys=True)


# ---------------------------------------------------------------------
# Ana akis
# ---------------------------------------------------------------------
def _events(v: pd.DataFrame) -> pd.DataFrame:
    return v[v["buy"] | v["sell"] | v["os"] | v["ob"]]


def _side(row) -> str:
    return "🟢 BUY" if (row["buy"] or row["os"]) else "🔴 SELL"


def _near_event(ev: pd.DataFrame, t, is_buy: bool, tf: str) -> bool:
    """Diger kaynakta ayni yonde, yakin zamanda sinyal var mi?"""
    win = pd.Timedelta(minutes=TF_MIN[tf] * (CONFIRM_BARS + 1))
    near = ev[(ev.index >= t - win) & (ev.index <= t + win)]
    return any(bool(r["buy"] or r["os"]) == is_buy for _, r in near.iterrows())


def _compare_source(source: str, data: Data, tf: str):
    """Karsilastirma icin Yahoo kaynagi (birincil zaten Yahoo ise None)."""
    if not COMPARE_YAHOO or "|" not in source:
        return None
    used = data.used.get((source, tf), "")
    ysrc = source.split("|")[-1]
    if used == ysrc:
        return None
    try:
        ydf = data.get(ysrc, tf)
        return signals(compute_zavg(ydf), wavetrend(ydf)).dropna(subset=["z"])
    except Exception as e:
        print(f"Yahoo karsilastirma alinamadi ({source} {tf}): {e}")
        return None


def _asof(v: pd.DataFrame, t):
    if v is None or not len(v):
        return None
    sub = v[v.index <= t]
    return sub.iloc[-1] if len(sub) else None


def check(name: str, source: str, tf: str, data: Data, state: dict, test_mode: bool):
    df = data.get(source, tf)
    sig = signals(compute_zavg(df), wavetrend(df))
    valid = sig.dropna(subset=["z"])
    yv = _compare_source(source, data, tf)
    if len(valid) < 2:
        return f"{name} {tf}: yeterli veri yok ({len(df)} mum)", []

    last_t, last_z = valid.index[-1], valid["z"].iloc[-1]
    src_used = data.used.get((source, tf), source).split(":")[0].upper()
    summary = f"{name} {tf}: Z {last_z:+.2f} | WT {valid['wt'].iloc[-1]:+.0f} [{src_used}]"
    if test_mode:
        ev = valid[valid["buy"] | valid["sell"] | valid["os"] | valid["ob"]]
        if len(ev):
            t0, r0 = ev.index[-1], ev.iloc[-1]
            side = "🟢 BUY" if (r0["buy"] or r0["os"]) else "🔴 SELL"
            summary += f" | son: {side} {t0.tz_convert('Europe/Istanbul'):%d.%m %H:%M}"
        else:
            summary += " | son: sinyal yok"
        if yv is not None and len(yv):
            yz, yw = yv["z"].iloc[-1], yv["wt"].iloc[-1]
            summary += f"\n   Yahoo: Z {yz:+.2f} | WT {yw:+.0f} (fark Z {last_z - yz:+.2f})"
        return summary, []

    key = f"{name}_{tf}"
    if key not in state:
        state[key] = valid.index[-2].isoformat()  # ilk calisma: eski sinyalleri gonderme

    last_sent = pd.Timestamp(state[key])
    any_ev = valid["buy"] | valid["sell"] | valid["os"] | valid["ob"]
    recent = valid[(valid.index > last_sent) & any_ev]
    msgs = []
    htf_sig = None
    if len(recent) and tf in HIGHER_TF:
        try:
            hdf = data.get(source, HIGHER_TF[tf])
            htf_sig = compute_zavg(hdf)
        except Exception as e:
            print(f"Ust TF alinamadi ({name} {HIGHER_TF[tf]}): {e}")
    if MAX_SIGNAL_AGE_MIN:
        bar_end = recent.index + pd.Timedelta(minutes=TF_MIN[tf])
        too_old = (now_utc() - bar_end) > pd.Timedelta(minutes=MAX_SIGNAL_AGE_MIN + YAHOO_DELAY_MIN)
        for t in recent.index[too_old]:
            print(f"Bayat sinyal atlandi: {name} {tf} {t}")
        recent = recent[~too_old]
    for t, row in recent.tail(1).iterrows():
        is_buy = bool(row["buy"] or row["os"])
        if STRATEGY_FILTER:
            if name not in INDEXES or tf not in FILTER_TFS:
                continue
            if not is_buy:
                msgs.append(f"🔴 CIKIS\n{name} - {tf}\nSAT sinyali geldi: bu endekste acik AL pozisyonun varsa kapat.\n"
                            f"(Aciga satis yapma.)\nFiyat: {fmt(float(df['close'].loc[t]))}\n"
                            f"Mum: {t.tz_convert('Europe/Istanbul'):%d.%m %H:%M} (TR)")
                continue
        # Z derinligi: son 10 mumdaki en uc deger
        zwin = valid["z"].loc[:t].tail(10)
        z_depth = zwin.min() if is_buy else zwin.max()
        htf_z = None
        if htf_sig is not None:
            h = htf_sig.dropna()
            h = h[h.index <= t]
            htf_z = h.iloc[-1] if len(h) else None
        power, notes = strength(is_buy, z_depth, row["wt"], htf_z)
        pts = int(power.rsplit("(", 1)[1].split("/")[0])
        if pts < MIN_STRENGTH:
            print(f"Zayif sinyal gonderilmedi ({pts}/5): {name} {tf} {t}")
            continue
        entry, stop, tp1, tp2, pct = levels(df, t, is_buy)
        if row["buy"]:
            kind = "🟢 BUY\nZ-Skor Up + WaveTrend donusu"
        elif row["sell"]:
            kind = "🔴 SELL\nZ-Skor Down + WaveTrend donusu"
        elif row["os"]:
            kind = "🔵 BUY\nAsiri satim (Z < -2) + WaveTrend donusu"
        else:
            kind = "🟣 SELL\nAsiri alim (Z > +2) + WaveTrend donusu"
        htf_txt = f"{HIGHER_TF[tf]} Z: {htf_z:+.2f}" if htf_z is not None else "ust TF yok"
        ytxt = ""
        if yv is not None:
            yr = _asof(yv, t)
            if yr is not None:
                ysig = "VAR ✅" if _near_event(_events(yv), t, is_buy, tf) else "YOK ❌"
                ytxt = f"\nYahoo: Z {yr['z']:+.2f} | WT {yr['wt']:+.1f} | sinyal {ysig}"
        msgs.append(
            f"{kind}\n{name} - {tf}\n"
            f"Guc: {power}\n"
            + (f"  ({', '.join(notes)})\n" if notes else "")
            + f"\nGiris: {fmt(entry)}\n"
            f"Stop:  {fmt(stop)}  (risk %{pct:.2f})\n"
            f"Hedef 1: {fmt(tp1)}  ({TP1_R:g}R)\n"
            f"Hedef 2: {fmt(tp2)}  ({TP2_R:g}R)\n"
            f"\n[{src_used}] Z-Skor: {row['z']:+.2f} | WT: {row['wt']:+.1f} | {htf_txt}"
            f"{ytxt}\n"
            f"Mum: {t.tz_convert('Europe/Istanbul'):%d.%m %H:%M} (TR)"
        )
    state[key] = last_t.isoformat()

    # Sadece Yahoo'da olan sinyaller (karsilastirma icin)
    if SEND_YAHOO_ONLY and yv is not None and len(yv):
        ykey = f"{name}_{tf}_Y"
        if ykey not in state:
            state[ykey] = yv.index[-2].isoformat()
        yrecent = _events(yv)
        yrecent = yrecent[yrecent.index > pd.Timestamp(state[ykey])]
        if MAX_SIGNAL_AGE_MIN and len(yrecent):
            yend = yrecent.index + pd.Timedelta(minutes=TF_MIN[tf])
            yrecent = yrecent[(now_utc() - yend) <= pd.Timedelta(minutes=MAX_SIGNAL_AGE_MIN + YAHOO_DELAY_MIN)]
        pev = _events(valid)
        for t, r in yrecent.tail(1).iterrows():
            yb = bool(r["buy"] or r["os"])
            if _near_event(pev, t, yb, tf):
                continue
            pr = _asof(valid, t)
            ptxt = f"Z {pr['z']:+.2f} | WT {pr['wt']:+.1f}" if pr is not None else "veri yok"
            msgs.append(
                f"⚪ SADECE YAHOO sinyali\n{_side(r)}\n{name} - {tf}\n"
                f"Yahoo: Z {r['z']:+.2f} | WT {r['wt']:+.1f}\n"
                f"[{src_used}]: {ptxt} | sinyal YOK ❌\n"
                f"Mum: {t.tz_convert('Europe/Istanbul'):%d.%m %H:%M} (TR)\n"
                f"(Sadece karsilastirma icin, islem sinyali degil)"
            )
        state[ykey] = yv.index[-1].isoformat()
    return summary, msgs


def main() -> int:
    test_mode = "--test" in sys.argv
    state = load_state()
    data = Data()

    # Verileri paralel indir (hizlandirmak icin)
    srcs = set(SYMBOLS.values())
    if COMPARE_YAHOO:
        srcs |= {v.split("|")[-1] for v in SYMBOLS.values() if "|" in v}
    jobs = [(src, tf) for src in srcs if src != "gramaltin" for tf in TIMEFRAMES]
    def _pre(k):
        try:
            data.get(*k)
        except Exception as e:
            print(f"Uyari: {k[0]} {k[1]} indirilemedi: {e}")
    ex = ThreadPoolExecutor(max_workers=10)
    futs = [ex.submit(_pre, k) for k in jobs]
    _, late = wait(futs, timeout=PREFETCH_LIMIT_S)
    if late:
        print(f"Uyari: {len(late)} veri indirmesi {PREFETCH_LIMIT_S // 60} dk icinde bitmedi, atlaniyor")
    ex.shutdown(wait=False, cancel_futures=True)

    lines, all_msgs, errors = [], [], 0
    for name, source in SYMBOLS.items():
        for tf in TIMEFRAMES:
            try:
                line, msgs = check(name, source, tf, data, state, test_mode)
                lines.append(line)
                all_msgs += msgs
            except Exception as e:
                errors += 1
                lines.append(f"{name} {tf}: HATA - {e}")
    print("\n".join(lines))

    for m in all_msgs:
        send_telegram(m)
        print("Gonderildi:", m.replace("\n", " | "))

    if test_mode:
        diag = ""
        if DIAG:
            diag = "\n\n⚠️ DUKASCOPY HATASI:\n" + "\n".join(DIAG) + "\n\n" + _duka_info()
        send_telegram("✅ Z-Skor botu calisiyor." + diag + "\n\nGuncel Z-Skorlar:\n\n" + "\n".join(lines))
    else:
        save_state(state)
    return 1 if errors == len(SYMBOLS) * len(TIMEFRAMES) else 0


def _safe_prefetch(data: Data, source: str, interval: str) -> None:
    try:
        data.base(source, interval)
    except Exception as e:
        data.cache[(source, interval)] = None
        print(f"Uyari: {source} {interval} indirilemedi: {e}")


if __name__ == "__main__":
    _wd = threading.Timer(RUN_LIMIT_S, _watchdog)
    _wd.daemon = True
    _wd.start()
    try:
        code = main()
    except Exception as e:  # noqa: BLE001
        import traceback
        traceback.print_exc()
        code = 1
    sys.stdout.flush()
    sys.stderr.flush()
    # Arka planda takili kalmis indirme varsa beklemeden cik
    os._exit(code)
