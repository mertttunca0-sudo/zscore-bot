"""
Uptrick: Universal Z-Score Valuation -> Telegram alarm botu
-----------------------------------------------------------
TradingView'daki indikatorun varsayilan ayarlarini Python'da hesaplar ve
"Up" (AL) / "Down" (SAT) sinyali olusunca Telegram'a mesaj atar.

Orijinal indikator: (c) Uptrick, CC BY-SA 4.0
"""

import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor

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
    "XAUUSD":  "yahoo:GC=F",       # Altin (COMEX vadeli)
    "XAGUSD":  "yahoo:SI=F",       # Gumus (COMEX vadeli)
    "USDX":    "yahoo:DX-Y.NYB",   # Dolar endeksi
    "USOIL":   "yahoo:CL=F",       # WTI petrol (vadeli)
    "BTCUSD":  "yahoo:BTC-USD",
    "EURUSD":  "yahoo:EURUSD=X",
    "AUDUSD":  "yahoo:AUDUSD=X",
    "GBPUSD":  "yahoo:GBPUSD=X",
    "XAUTRYG": "gramaltin",        # Gram altin TL (hesaplanan)
    "USDCHF":  "yahoo:USDCHF=X",
    "USDCAD":  "yahoo:USDCAD=X",
    "SWI20":   "yahoo:^SSMI",      # Isvicre SMI
    "NAS100":  "yahoo:NQ=F",       # Nasdaq 100 (vadeli)
    "AUS200":  "yahoo:^AXJO",      # ASX 200
    "GBPCHF":  "yahoo:GBPCHF=X",
    "GBPCAD":  "yahoo:GBPCAD=X",
    "GBPAUD":  "yahoo:GBPAUD=X",
    "EURNZD":  "yahoo:EURNZD=X",
    "AUDCHF":  "yahoo:AUDCHF=X",
    "EURGBP":  "yahoo:EURGBP=X",
    "JPN225":  "yahoo:^N225",      # Nikkei 225
    "NZDUSD":  "yahoo:NZDUSD=X",
    "SP500":   "yahoo:ES=F",       # S&P 500 (vadeli)
    "GER40":   "yahoo:^GDAXI",     # DAX (DE30 ile ayni endeks)
    "USDJPY":  "yahoo:USDJPY=X",
    "FRA40":   "yahoo:^FCHI",      # CAC 40
}

# Zaman dilimleri: "15m", "30m", "1h", "4h", "12h", "1d" (ayrica "2h", "6h", "7h" de olur)
TIMEFRAMES = ["15m", "30m", "1h", "4h", "12h", "1d"]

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

STATE_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "state.json")

# =====================================================================

TELEGRAM_TOKEN = os.environ.get("TELEGRAM_TOKEN", "")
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
            df = yf.Ticker(ticker).history(
                period=YAHOO_NATIVE[interval], interval=interval, auto_adjust=False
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


def _closed(df: pd.DataFrame, minutes: int, delay_min: int) -> pd.DataFrame:
    """Sadece kapanmis (ve veri gecikmesi kadar beklenmis) mumlari birak."""
    end = df.index + pd.Timedelta(minutes=minutes + delay_min)
    return df[end <= now_utc()]


def _with_session(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df["session"] = df.index.date  # yerel (borsa saati) tarih: VWAP sifirlanmasi
    return df


class Data:
    """Bir calismada her veriyi bir kez indirir."""

    def __init__(self):
        self.cache = {}

    def base(self, source: str, interval: str) -> pd.DataFrame:
        key = (source, interval)
        if key not in self.cache:
            self.cache[key] = self._load(source, interval)
        if self.cache[key] is None:
            raise RuntimeError(f"veri indirilemedi ({source} {interval})")
        return self.cache[key]

    def _load(self, source: str, interval: str) -> pd.DataFrame:
        m = TF_MIN[interval]
        if source == "gramaltin":
            gc = self.base("yahoo:GC=F", interval)
            fx = self.base("yahoo:USDTRY=X", interval)
            a = gc.drop(columns=["session"]).copy()
            b = fx["close"].copy()
            if interval == "1d":
                # Gunluk mumlarda saat dilimleri farkli: tarihe gore eslestir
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
            j = j.drop(columns=["fx"])
            return _with_session(j)
        kind, sym = source.split(":", 1)
        if kind == "yahoo":
            df = _yahoo_raw(sym, interval)
            return _with_session(_closed(df, m, YAHOO_DELAY_MIN))
        if kind == "binance":
            df = _binance_raw(sym, interval)
            return _with_session(_closed(df, m, 0))
        raise ValueError(f"Bilinmeyen kaynak: {source}")

    def get(self, source: str, tf: str) -> pd.DataFrame:
        kind = source.split(":", 1)[0]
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
def check(name: str, source: str, tf: str, data: Data, state: dict, test_mode: bool):
    df = data.get(source, tf)
    sig = signals(compute_zavg(df), wavetrend(df))
    valid = sig.dropna(subset=["z"])
    if len(valid) < 2:
        return f"{name} {tf}: yeterli veri yok ({len(df)} mum)", []

    last_t, last_z = valid.index[-1], valid["z"].iloc[-1]
    summary = f"{name} {tf}: Z {last_z:+.2f} | WT {valid['wt'].iloc[-1]:+.0f}"
    if test_mode:
        ev = valid[valid["buy"] | valid["sell"] | valid["os"] | valid["ob"]]
        if len(ev):
            t0, r0 = ev.index[-1], ev.iloc[-1]
            side = "🟢 BUY" if (r0["buy"] or r0["os"]) else "🔴 SELL"
            summary += f" | son: {side} {t0.tz_convert('Europe/Istanbul'):%d.%m %H:%M}"
        else:
            summary += " | son: sinyal yok"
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
        # Z derinligi: son 10 mumdaki en uc deger
        zwin = valid["z"].loc[:t].tail(10)
        z_depth = zwin.min() if is_buy else zwin.max()
        htf_z = None
        if htf_sig is not None:
            h = htf_sig.dropna()
            h = h[h.index <= t]
            htf_z = h.iloc[-1] if len(h) else None
        power, notes = strength(is_buy, z_depth, row["wt"], htf_z)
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
        msgs.append(
            f"{kind}\n{name} - {tf}\n"
            f"Guc: {power}\n"
            + (f"  ({', '.join(notes)})\n" if notes else "")
            + f"\nGiris: {fmt(entry)}\n"
            f"Stop:  {fmt(stop)}  (risk %{pct:.2f})\n"
            f"Hedef 1: {fmt(tp1)}  ({TP1_R:g}R)\n"
            f"Hedef 2: {fmt(tp2)}  ({TP2_R:g}R)\n"
            f"\nZ-Skor: {row['z']:+.2f} | WT: {row['wt']:+.1f} | {htf_txt}\n"
            f"Mum: {t.tz_convert('Europe/Istanbul'):%d.%m %H:%M} (TR)"
        )
    state[key] = last_t.isoformat()
    return summary, msgs


def main() -> int:
    test_mode = "--test" in sys.argv
    state = load_state()
    data = Data()

    # Verileri paralel indir (hizlandirmak icin)
    sources = set(SYMBOLS.values())
    if "gramaltin" in sources:
        sources.discard("gramaltin")
        sources |= {"yahoo:GC=F", "yahoo:USDTRY=X"}
    bases = set()
    for s in sources:
        for tf in TIMEFRAMES:
            native = BINANCE_NATIVE if s.startswith("binance") else YAHOO_NATIVE
            bases.add((s, tf if tf in native else "1h"))
    with ThreadPoolExecutor(max_workers=4) as ex:
        list(ex.map(lambda k: _safe_prefetch(data, *k), sorted(bases)))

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
        send_telegram("✅ Z-Skor botu calisiyor. Guncel Z-Skorlar:\n\n" + "\n".join(lines))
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
    sys.exit(main())
