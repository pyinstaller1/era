import json
import math
import os
import re
import time
from datetime import datetime, timedelta, timezone
from io import StringIO
from pathlib import Path
from urllib.parse import urlencode

import FinanceDataReader as fdr
import pandas as pd
import requests

import db as db_mod

MACRO_COLS = ["code", "date", "close"]

FDR_TARGETS = (
    ("원달러", "USD/KRW"),
    ("엔원", "JPY/KRW"),
    ("달러엔", "USD/JPY"),
    ("달러인덱스", "DX-Y.NYB"),
    ("VIX", "^VIX"),
    ("WTI", "CL=F"),
    ("금", "GC=F"),
    ("구리", "HG=F"),
    ("미단기채대용", "SHY"),
)

YF_TARGETS = ()

BIS_RATE_CODES = {
    "KR": "KR_RATE",
    "US": "US_RATE",
    "JP": "JP_RATE",
}

BIS_CBPOL_URL = "https://stats.bis.org/api/v1/data/WS_CBPOL/.?"

CACHE_DIR = Path(os.getenv("MACRO_CACHE_DIR", "./cache"))
BOK_SCHEDULE_CACHE = CACHE_DIR / "bok_schedule_cache.json"
ECOS_M2_CACHE = CACHE_DIR / "ecos_m2_cache.json"
M2_TTL_SEC = int(os.getenv("MACRO_M2_TTL_SEC", "3600"))

ECOS_KEY = os.getenv("ECOS_API_KEY", "sample").strip()
ECOS_URL = "https://ecos.bok.or.kr/api/StatisticSearch"

KOFIA_URL = "https://freesis.kofia.or.kr/meta/getMetaDataList.do"
KOFIA_HEADERS = {
    "User-Agent": "Mozilla/5.0",
    "Referer": "https://freesis.kofia.or.kr/",
}

BOK_SCHEDULE_URL = (
    "https://www.bok.or.kr/portal/stats/statsPublictSchdul/listKnd.do"
)

WEB_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    ),
    "Referer": "https://finance.naver.com/",
}


def to_num(series):
    return pd.to_numeric(
        pd.Series(series).astype(str).str.replace(",", "").str.strip(),
        errors="coerce",
    )


def _to_number_scalar(value):
    if value is None:
        return None
    s = str(value).replace(",", "").strip()
    if s in ("", "-", "None", "nan", "NaN"):
        return None
    try:
        return float(s)
    except ValueError:
        return None


def _find_records(obj):
    result = []
    if isinstance(obj, dict):
        if "TMPV1" in obj and "TMPV2" in obj:
            result.append(obj)
        for v in obj.values():
            result.extend(_find_records(v))
    elif isinstance(obj, list):
        for v in obj:
            result.extend(_find_records(v))
    return result


def _normalize_macro_df(code: str, df: pd.DataFrame, days: int) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame(columns=MACRO_COLS)
    out = df.copy()
    out["code"] = code
    out["date"] = pd.to_datetime(out["date"], errors="coerce").dt.strftime("%Y-%m-%d")
    out["close"] = to_num(out["close"])
    out = (
        out.dropna(subset=["code", "date", "close"])
        .drop_duplicates(subset=["date"], keep="last")
        .sort_values("date")
        .tail(days)
        .reset_index(drop=True)
    )
    return out[MACRO_COLS]


def fetch_fdr_all(days: int = 500) -> pd.DataFrame:
    start_dt = (datetime.now() - timedelta(days=max(days * 2 + 200, 400))).strftime("%Y-%m-%d")
    frames = []
    for code, sym in FDR_TARGETS:
        t0 = time.perf_counter()
        try:
            hist = fdr.DataReader(sym, start_dt)
            if hist is None or hist.empty:
                continue
            hist = hist.reset_index()
            dt_col = "Date" if "Date" in hist.columns else hist.columns[0]
            val_col = next((c for c in ("Close", "Adj Close", "Price") if c in hist.columns), None)
            if not val_col:
                continue
            df = _normalize_macro_df(
                code,
                pd.DataFrame({"date": hist[dt_col], "close": hist[val_col]}),
                days,
            )
            if df.empty:
                continue
            frames.append(df)
            print(f"✓ FDR {code} ({len(df)}행, {time.perf_counter() - t0:.2f}s)", flush=True)
        except Exception as e:
            print(f"[WARN] FDR {code}({sym}) 실패: {e}", flush=True)
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=MACRO_COLS)


def fetch_yahoo_all(days: int = 500) -> pd.DataFrame:
    if not YF_TARGETS:
        return pd.DataFrame(columns=MACRO_COLS)
    headers = {"User-Agent": "Mozilla/5.0"}
    frames = []
    for code, sym in YF_TARGETS:
        t0 = time.perf_counter()
        try:
            url = f"https://query2.finance.yahoo.com/v8/finance/chart/{sym}?range=2y&interval=1d"
            r = requests.get(url, headers=headers, timeout=15)
            r.raise_for_status()
            res = (r.json().get("chart", {}).get("result") or [None])[0] or {}
            ts = res.get("timestamp") or []
            closes = (res.get("indicators", {}).get("quote", [{}])[0].get("close")) or []
            df = _normalize_macro_df(
                code,
                pd.DataFrame({
                    "date": pd.to_datetime(ts, unit="s", utc=True).tz_convert("Asia/Seoul"),
                    "close": closes,
                }),
                days,
            )
            if df.empty:
                continue
            frames.append(df)
            print(f"✓ YF {code} ({len(df)}행, {time.perf_counter() - t0:.2f}s)", flush=True)
        except Exception as e:
            print(f"[WARN] YF {code}({sym}) 실패: {e}", flush=True)
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=MACRO_COLS)


def fetch_bis_policy_rates(days: int = 500) -> pd.DataFrame:
    t0 = time.perf_counter()
    end_dt = datetime.now().date()
    start_dt = end_dt - timedelta(days=max(int(days) - 1, 1))
    r = requests.get(
        BIS_CBPOL_URL,
        params={"startPeriod": start_dt.strftime("%Y-%m-%d"), "format": "csvfile"},
        timeout=60,
    )
    r.raise_for_status()
    raw = pd.read_csv(StringIO(r.text))
    raw = raw[raw["REF_AREA"].isin(BIS_RATE_CODES.keys()) & (raw["FREQ"] == "D")].copy()
    if raw.empty:
        return pd.DataFrame(columns=MACRO_COLS)
    raw["dt"] = pd.to_datetime(raw["TIME_PERIOD"], errors="coerce")
    raw["val"] = pd.to_numeric(raw["OBS_VALUE"], errors="coerce")
    piv = (
        raw.dropna(subset=["dt", "val"])
        .pivot_table(index="dt", columns="REF_AREA", values="val", aggfunc="last")
        .reindex(pd.date_range(start_dt, end_dt, freq="D"))
        .ffill()
    )
    frames = []
    for area, code in BIS_RATE_CODES.items():
        if area not in piv.columns:
            continue
        s = piv[area].dropna()
        if s.empty:
            continue
        frames.append(pd.DataFrame({"code": code, "date": s.index.strftime("%Y-%m-%d"), "close": s.values}))
        print(f"✓ BIS {code} ({len(s)}행)", flush=True)
    if frames:
        print(f"✓ BIS 완료 ({time.perf_counter() - t0:.2f}s)", flush=True)
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=MACRO_COLS)


def _fetch_naver_close_series(symbol: str, days: int = 500) -> pd.DataFrame:
    seen = set()
    rows = []
    for page in range(1, 8):
        params = urlencode({
            "symbol": symbol,
            "requestType": "1",
            "startTime": "20200101",
            "endTime": "20991231",
            "timeframe": "day",
            "page": page,
            "pageSize": 250,
        })
        resp = requests.get(
            f"https://api.finance.naver.com/siseJson.nhn?{params}",
            headers=WEB_HEADERS,
            timeout=15,
        )
        resp.raise_for_status()
        matches = re.findall(
            r'\[\s*"(\d{8})"\s*,\s*([0-9.]+)\s*,\s*([0-9.]+)\s*,\s*([0-9.]+)\s*,\s*([0-9.]+)',
            resp.text,
        )
        if not matches:
            break
        for d, _o, _h, _l, c in matches:
            iso = f"{d[:4]}-{d[4:6]}-{d[6:8]}"
            if iso not in seen:
                seen.add(iso)
                rows.append({"date": iso, "close": float(c)})
        if len(rows) >= days:
            break
    df = pd.DataFrame(rows)
    if df.empty:
        return pd.DataFrame(columns=["date", "close"])
    return df.drop_duplicates("date", keep="last").sort_values("date").tail(days).reset_index(drop=True)


def fetch_kr_re(days: int = 500) -> pd.DataFrame:
    raw = _fetch_naver_close_series("476800", days)
    return _normalize_macro_df("KR_RE", raw, days)


def fetch_btc(days: int = 500) -> pd.DataFrame:
    try:
        url = f"https://api.binance.com/api/v3/klines?symbol=BTCUSDT&interval=1d&limit={min(days, 1000)}"
        resp = requests.get(url, headers=WEB_HEADERS, timeout=15)
        resp.raise_for_status()
        data = resp.json()
        rows = [
            {
                "date": datetime.fromtimestamp(int(k[0]) // 1000, tz=timezone.utc).strftime("%Y-%m-%d"),
                "close": float(k[4]),
            }
            for k in data
        ]
        df = _normalize_macro_df("BTC", pd.DataFrame(rows), days)
        if not df.empty:
            return df
    except Exception as e:
        print(f"[WARN] BTC Binance 실패, Coinbase 폴백: {e}", flush=True)

    end = datetime.now(timezone.utc)
    rows = []
    for _ in range(3):
        start = end - timedelta(days=250)
        resp = requests.get(
            "https://api.exchange.coinbase.com/products/BTC-USD/candles",
            params={
                "granularity": 86400,
                "start": start.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "end": end.strftime("%Y-%m-%dT%H:%M:%SZ"),
            },
            headers={"Accept": "application/json", "User-Agent": "Mozilla/5.0"},
            timeout=15,
        )
        resp.raise_for_status()
        candles = resp.json()
        if not isinstance(candles, list) or not candles:
            break
        for c in candles:
            d = datetime.fromtimestamp(int(c[0]), tz=timezone.utc).strftime("%Y-%m-%d")
            rows.append({"date": d, "close": float(c[4])})
        end = start - timedelta(seconds=1)
    return _normalize_macro_df("BTC", pd.DataFrame(rows), days)


def fetch_vkospi_proxy(days: int = 500) -> pd.DataFrame:
    kospi = _fetch_naver_close_series("KOSPI", days + 40)
    if len(kospi) < 25:
        return pd.DataFrame(columns=MACRO_COLS)
    vals = kospi["close"].astype(float).tolist()
    dates = kospi["date"].tolist()
    rows = []
    for i in range(20, len(vals)):
        rets = [
            math.log(vals[j] / vals[j - 1])
            for j in range(i - 19, i + 1)
            if vals[j - 1] > 0 and vals[j] > 0
        ]
        if len(rets) >= 15:
            s = pd.Series(rets)
            hv = round(float(s.std(ddof=1) * math.sqrt(252) * 100.0), 2)
            rows.append({"date": dates[i], "close": hv})
    return _normalize_macro_df("VKOSPI", pd.DataFrame(rows), days)


def _fetch_kofia_series(code: str, service_id: str, days: int = 500) -> pd.DataFrame:
    today = pd.Timestamp.today().normalize()
    start = today - timedelta(days=max(days - 1, 1))
    payload = {
        "dmSearch": {
            "tmpV40": "1000000",
            "tmpV41": "1",
            "tmpV1": "D",
            "tmpV45": start.strftime("%Y%m%d"),
            "tmpV46": today.strftime("%Y%m%d"),
            "OBJ_NM": service_id + "BO",
        }
    }
    resp = requests.post(KOFIA_URL, headers=KOFIA_HEADERS, json=payload, timeout=30)
    resp.raise_for_status()
    records = _find_records(resp.json())

    rows = []
    for item in records:
        val = _to_number_scalar(item.get("TMPV2"))
        digits = re.sub(r"\D", "", str(item.get("TMPV1") or ""))
        if val is None or len(digits) < 8:
            continue
        try:
            dt = pd.to_datetime(digits[:8], format="%Y%m%d")
        except ValueError:
            continue
        rows.append({"date": dt, "close": val / 1_000_000})

    if not rows:
        return pd.DataFrame(columns=MACRO_COLS)

    daily = pd.DataFrame({"date": pd.date_range(start=start, end=today, freq="D")})
    raw_df = (
        pd.DataFrame(rows)
        .drop_duplicates("date", keep="last")
        .sort_values("date")
    )
    merged = daily.merge(raw_df, on="date", how="left")
    merged["close"] = merged["close"].ffill().bfill()
    return _normalize_macro_df(code, merged, days)


def _fetch_ecos_m2_monthly_cached(today: pd.Timestamp, start: pd.Timestamp) -> pd.DataFrame:
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    now = time.time()
    if ECOS_M2_CACHE.exists():
        try:
            cached = json.loads(ECOS_M2_CACHE.read_text(encoding="utf-8"))
            if now - float(cached.get("ts", 0)) <= M2_TTL_SEC and cached.get("rows"):
                df = pd.DataFrame(cached["rows"])
                df["month"] = pd.to_datetime(df["month"])
                return df
        except Exception:
            pass

    start_month = (start - pd.DateOffset(months=4)).to_period("M")
    end_month = today.to_period("M")
    results = []
    for period in pd.period_range(start=start_month, end=end_month, freq="M"):
        ym = period.strftime("%Y%m")
        url = f"{ECOS_URL}/{ECOS_KEY}/json/kr/1/10/161Y008/M/{ym}/{ym}/BBGA00"
        try:
            resp = requests.get(url, timeout=30)
            resp.raise_for_status()
            data = resp.json()
            if "StatisticSearch" not in data:
                code = (data.get("RESULT") or {}).get("CODE", "")
                if code != "INFO-200":
                    print(f"[WARN] ECOS M2 {ym}: {data}", flush=True)
                continue
            for row in data["StatisticSearch"].get("row", []):
                val = _to_number_scalar(row.get("DATA_VALUE"))
                if val is None:
                    continue
                results.append({
                    "month": pd.Timestamp(str(row["TIME"]) + "01"),
                    "M2": val / 1000,
                })
        except Exception as e:
            print(f"[WARN] ECOS M2 {ym} 실패: {e}", flush=True)
        time.sleep(0.2)

    if not results:
        if ECOS_M2_CACHE.exists():
            cached = json.loads(ECOS_M2_CACHE.read_text(encoding="utf-8"))
            if cached.get("rows"):
                df = pd.DataFrame(cached["rows"])
                df["month"] = pd.to_datetime(df["month"])
                return df
        return pd.DataFrame(columns=["month", "M2"])

    out = (
        pd.DataFrame(results)
        .drop_duplicates("month", keep="last")
        .sort_values("month")
        .reset_index(drop=True)
    )
    ECOS_M2_CACHE.write_text(
        json.dumps(
            {
                "ts": now,
                "rows": [
                    {"month": r["month"].strftime("%Y-%m-%d"), "M2": float(r["M2"])}
                    for _, r in out.iterrows()
                ],
            },
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )
    return out


def _get_bok_schedule_safe(m2: pd.DataFrame, start: pd.Timestamp, today: pd.Timestamp) -> pd.DataFrame:
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    parts = []
    for year in range((start - pd.DateOffset(months=4)).year, today.year + 1):
        try:
            resp = requests.get(
                BOK_SCHEDULE_URL,
                params={"menuNo": "200776", "year": str(year)},
                headers={"User-Agent": "Mozilla/5.0", "Referer": "https://www.bok.or.kr/"},
                timeout=30,
            )
            resp.raise_for_status()
            tables = pd.read_html(StringIO(resp.text))
            rows = []
            for table in tables:
                for _, r in table.iterrows():
                    row_text = " ".join(str(v) for v in r.values)
                    if "통화 및 유동성" not in row_text:
                        continue
                    dates = re.findall(r"(?<!\d)(20\d{6})(?!\d)", row_text)
                    months = re.findall(r"\(\s*(20\d{2})\s+(\d{1,2})\s*\)", row_text)
                    for d_txt, (yy, mm) in zip(dates, months):
                        rows.append({
                            "month": pd.Timestamp(int(yy), int(mm), 1),
                            "available_date": pd.to_datetime(d_txt, format="%Y%m%d"),
                        })
            if rows:
                parts.append(pd.DataFrame(rows))
        except Exception as e:
            print(f"[WARN] BOK 공표일정 {year}년 실패: {e}", flush=True)

    if parts:
        sched = (
            pd.concat(parts, ignore_index=True)
            .drop_duplicates("month", keep="last")
            .sort_values("available_date")
            .reset_index(drop=True)
        )
        BOK_SCHEDULE_CACHE.write_text(
            json.dumps(
                [
                    {
                        "month": r["month"].strftime("%Y-%m-%d"),
                        "available_date": r["available_date"].strftime("%Y-%m-%d"),
                    }
                    for _, r in sched.iterrows()
                ],
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf-8",
        )
        return sched

    if BOK_SCHEDULE_CACHE.exists():
        try:
            cached = json.loads(BOK_SCHEDULE_CACHE.read_text(encoding="utf-8"))
            if cached:
                return pd.DataFrame({
                    "month": pd.to_datetime([x["month"] for x in cached]),
                    "available_date": pd.to_datetime([x["available_date"] for x in cached]),
                })
        except Exception:
            pass

    return pd.DataFrame({
        "month": m2["month"],
        "available_date": m2["month"] + timedelta(days=45),
    })


def fetch_kr_m2_daily(days: int = 500) -> pd.DataFrame:
    today = pd.Timestamp.today().normalize()
    start = today - timedelta(days=max(days - 1, 1))
    m2 = _fetch_ecos_m2_monthly_cached(today, start)
    if m2.empty:
        return pd.DataFrame(columns=MACRO_COLS)
    sched = _get_bok_schedule_safe(m2, start, today)
    m2_sched = (
        sched.merge(m2, on="month", how="inner")
        .sort_values("available_date")
        .reset_index(drop=True)
    )
    if m2_sched.empty:
        m2_sched = m2.copy()
        m2_sched["available_date"] = m2_sched["month"] + timedelta(days=45)
        m2_sched = m2_sched.sort_values("available_date").reset_index(drop=True)

    daily = pd.DataFrame({"date": pd.date_range(start=start, end=today, freq="D")})
    merged = pd.merge_asof(
        daily.sort_values("date"),
        m2_sched[["available_date", "M2"]].sort_values("available_date"),
        left_on="date",
        right_on="available_date",
        direction="backward",
    ).rename(columns={"M2": "close"})
    merged["close"] = merged["close"].ffill().bfill()
    return _normalize_macro_df("KR_M2", merged, days)


def fetch_extended_6_all(days: int = 500) -> pd.DataFrame:
    collectors = (
        ("KR_DEPOSIT", lambda: _fetch_kofia_series("KR_DEPOSIT", "STATSCU0100000060", days)),
        ("KR_MARGIN", lambda: _fetch_kofia_series("KR_MARGIN", "STATSCU0100000070", days)),
        ("KR_M2", lambda: fetch_kr_m2_daily(days)),
        ("VKOSPI", lambda: fetch_vkospi_proxy(days)),
        ("BTC", lambda: fetch_btc(days)),
        ("KR_RE", lambda: fetch_kr_re(days)),
    )
    frames = []
    for code, fn in collectors:
        t0 = time.perf_counter()
        try:
            df = fn()
            if df is None or df.empty:
                print(f"[WARN] EXT {code} 빈 결과 ({time.perf_counter() - t0:.2f}s)", flush=True)
                continue
            frames.append(df[MACRO_COLS])
            print(f"✓ EXT {code} ({len(df)}행, {time.perf_counter() - t0:.2f}s)", flush=True)
        except Exception as e:
            print(f"[WARN] EXT {code} 실패(스킵, {time.perf_counter() - t0:.2f}s): {e}", flush=True)
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=MACRO_COLS)


def collect_macro(days: int = 500, save_db: bool = True) -> pd.DataFrame:
    
    parts = [fetch_fdr_all(days), fetch_yahoo_all(days), fetch_extended_6_all(days)]

    t0 = time.perf_counter()
    try:
        df_bis = fetch_bis_policy_rates(days)
        if df_bis is not None and not df_bis.empty:
            parts.append(df_bis)
    except Exception as e:
        print(f"[WARN] BIS 수집 실패(스킵, {time.perf_counter() - t0:.2f}s): {e}", flush=True)

    parts = [df for df in parts if df is not None and not df.empty]
    if not parts:
        return pd.DataFrame(columns=MACRO_COLS)

    out = (
        pd.concat(parts, ignore_index=True)
        .dropna(subset=["code", "date", "close"])
        .drop_duplicates(subset=["code", "date"], keep="last")
        .sort_values(["code", "date"])
        .reset_index(drop=True)[MACRO_COLS]
    )

    if save_db and not out.empty:
        create_fn = getattr(db_mod, "create_tb_macro", None)
        insert_fn = getattr(db_mod, "insert_tb_macro", None)
        if callable(create_fn):
            create_fn(verbose=False)
        if callable(insert_fn):
            t0 = time.perf_counter()
            ok = insert_fn(out, verbose=False)
            print(f"✓ DB tb_macro ({ok}, {len(out)}행, {time.perf_counter() - t0:.2f}s)", flush=True)
    return out


if __name__ == "__main__":
    t0 = time.perf_counter()
    df_all = collect_macro(days=500, save_db=True)
    print(f"✓ 전체 완료: {len(df_all)}행 ({time.perf_counter() - t0:.2f}s)", flush=True)
