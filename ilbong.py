import json
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import requests

from key import CONFIG
import db as db_mod
from db import create_tb_ilbong, insert_tb_ilbong, select_tb_kospi_name

MODE = "hantu001"
ACCOUNT_CONFIG = CONFIG[MODE]
BASE_URL = ACCOUNT_CONFIG["URL"].rstrip("/")
APP_KEY = ACCOUNT_CONFIG["APP_KEY"]
APP_SECRET = ACCOUNT_CONFIG["APP_SECRET"]

CODE = "005930"
DAYS = 500

TOKEN_FILE = Path(f"token_{MODE}.json")
TOKEN = None
MARKET_DIV = "UN"
INVESTOR_API_DISABLED = False

API_DAILY = "/uapi/domestic-stock/v1/quotations/inquire-daily-itemchartprice"
TR_DAILY = "FHKST03010100"

API_INVESTOR = "/uapi/domestic-stock/v1/quotations/investor-trade-by-stock-daily"
TR_INVESTOR = "FHPTJ04160001"

API_PROGRAM = "/uapi/domestic-stock/v1/quotations/program-trade-by-stock-daily"
TR_PROGRAM = "FHPPG04650201"

API_SHORT = "/uapi/domestic-stock/v1/quotations/daily-short-sale"
TR_SHORT = "FHPST04830000"

API_INDEX_DAILY = "/uapi/domestic-stock/v1/quotations/inquire-daily-indexchartprice"
TR_INDEX_DAILY = "FHKUP03500100"

API_MARKET_INVESTOR = "/uapi/domestic-stock/v1/quotations/inquire-investor-daily-by-market"
TR_MARKET_INVESTOR = "FHPTJ04040000"

TB_ILBONG_COLS = [
    "code", "date",
    "open", "high", "low", "close", "volume",
    "ma5", "ma20", "ma60", "ma120", "ema26",
    "rsi14", "macd", "macd9",
    "bol_u", "bol_l", "bol_size", "bol_dolpa",
    "ilmok_a", "ilmok_b", "ilmok_dolpa", "ilmok_yang",
    "개인", "외국인", "기관", "연기금", "사모펀드", "프로그램",
    "공매도수량", "공매도대금",
]

JISU_COLS = [
    "code", "date",
    "open", "high", "low", "close", "volume",
    "ma5", "ma20", "ma60", "ma120", "ema26",
    "rsi14", "macd", "macd9",
    "bol_u", "bol_l", "bol_size", "bol_dolpa",
    "ilmok_a", "ilmok_b", "ilmok_dolpa", "ilmok_yang",
    "개인", "외국인", "기관", "연기금", "사모펀드", "프로그램",
]

# ============================================================
# 토큰
# ============================================================

def get_token():
    global TOKEN

    if TOKEN:
        return TOKEN

    if TOKEN_FILE.exists():
        saved = json.loads(TOKEN_FILE.read_text(encoding="utf-8"))

        try:
            expires_at = float(saved.get("expires_at", 0) or 0)
        except (TypeError, ValueError):
            expires_at = 0

        if saved.get("access_token") and time.time() < expires_at - 60:
            TOKEN = saved["access_token"]
            return TOKEN

    r = requests.post(
        BASE_URL + "/oauth2/tokenP",
        json={
            "grant_type": "client_credentials",
            "appkey": APP_KEY,
            "appsecret": APP_SECRET,
        },
        timeout=30,
    )

    r.raise_for_status()

    data = r.json()
    expires_in = int(data.get("expires_in", 86400))

    TOKEN = data["access_token"]

    TOKEN_FILE.write_text(
        json.dumps({
            "access_token": TOKEN,
            "expires_at": time.time() + expires_in,
        }),
        encoding="utf-8",
    )

    print("토큰 발급 완료")

    return TOKEN

# ============================================================
# API 공통 호출
# ============================================================

def kis_get(path, tr_id, params, tr_cont=""):
    token = get_token()

    headers = {
        "content-type": "application/json",
        "authorization": f"Bearer {token}",
        "appkey": APP_KEY,
        "appsecret": APP_SECRET,
        "tr_id": tr_id,
        "tr_cont": tr_cont,
        "custtype": "P",
    }

    r = requests.get(BASE_URL + path, headers=headers, params=params, timeout=30)

    r.raise_for_status()

    data = r.json()

    if data.get("rt_cd") != "0":
        raise RuntimeError(
            f"{tr_id}: {data.get('msg_cd')} {data.get('msg1')}"
        )

    return data, r.headers

def request_with_retry(path, tr_id, params, retries=3, retry_wait=1.0):
    last_err = None

    for attempt in range(retries + 1):
        try:
            return kis_get(path, tr_id, params)

        except requests.HTTPError as e:
            last_err = e

            status = (
                e.response.status_code
                if e.response is not None
                else None
            )

            if status in (429, 500, 502, 503, 504) and attempt < retries:
                time.sleep(retry_wait * (attempt + 1))
                continue

            raise

        except (requests.ConnectionError, requests.Timeout) as e:
            last_err = e

            if attempt < retries:
                time.sleep(retry_wait * (attempt + 1))
                continue

            raise

        except Exception as e:
            last_err = e
            raise

    raise last_err

# ============================================================
# 수집 일수
# ============================================================

def resolve_days(days=None):
    """수집 일수: 기본 500일, 허용 범위 1~500일."""

    val = DAYS if days is None else days

    try:
        val = int(val)

    except (TypeError, ValueError):
        raise ValueError("수집 일수는 1~500 사이의 정수여야 합니다.")

    if not 1 <= val <= 500:
        raise ValueError("수집 일수는 1~500 사이여야 합니다.")

    return val

def resolve_fetch_rows(days=None, extra=0):
    req_days = resolve_days(days)
    return req_days + max(0, int(extra))

# ============================================================
# 일봉 데이터 페이지 수집
# ============================================================

def fetch_rows_once(path, tr_id, out_key, base_params, date_key, max_rows=None, allow_partial_500=False):
    limit_rows = DAYS if max_rows is None else max(1, int(max_rows))

    rows = []
    seen = set()

    end_date = datetime.now().strftime("%Y%m%d")
    had_error = False

    while len(rows) < limit_rows:

        params = dict(
            base_params,
            **{date_key: end_date},
        )

        try:
            data, _ = request_with_retry(path, tr_id, params)

        except requests.HTTPError as e:

            if (
                allow_partial_500
                and e.response is not None
                and e.response.status_code == 500
            ):
                had_error = True
                break

            raise

        except Exception:

            if allow_partial_500 and rows:
                had_error = True
                break

            raise

        items = data.get(out_key, [])

        if not items:
            break

        new_rows = [
            r for r in items
            if str(r.get("stck_bsop_date", "")) not in seen
        ]

        if not new_rows:
            break

        for r in new_rows:
            seen.add(str(r["stck_bsop_date"]))

        rows.extend(new_rows)
        rows = rows[:limit_rows]

        prev_date = (
            datetime.strptime(
                str(rows[-1]["stck_bsop_date"])[:8],
                "%Y%m%d",
            )
            - timedelta(days=1)
        ).strftime("%Y%m%d")

        if prev_date >= end_date:
            break

        end_date = prev_date

        time.sleep(0.1)

    df = pd.DataFrame(rows)

    if not df.empty and "stck_bsop_date" in df.columns:

        df = (
            df.drop_duplicates(subset=["stck_bsop_date"])
            .sort_values(
                "stck_bsop_date",
                ascending=False,
            )
            .head(limit_rows)
            .reset_index(drop=True)
        )

    df.attrs["had_error"] = had_error

    return df

def fetch_rows(path, tr_id, out_key, base_params, date_key, max_rows=None, allow_partial_500=False):
    df = fetch_rows_once(
        path,
        tr_id,
        out_key,
        dict(base_params, FID_COND_MRKT_DIV_CODE=MARKET_DIV),
        date_key,
        max_rows=max_rows,
        allow_partial_500=allow_partial_500,
    )

    if df.empty and MARKET_DIV != "J":

        fallback = fetch_rows_once(
            path,
            tr_id,
            out_key,
            dict(base_params, FID_COND_MRKT_DIV_CODE="J"),
            date_key,
            max_rows=max_rows,
            allow_partial_500=allow_partial_500,
        )

        if not fallback.empty:
            return fallback

    return df

# ============================================================
# 종목 일봉 API
# ============================================================

def fetch_ilbong_api(code=None, days=None):
    c = str(code or CODE).zfill(6)

    max_rows = resolve_fetch_rows(days, extra=150)

    params = {
        "FID_INPUT_ISCD": c,
        "FID_INPUT_DATE_1": "19900101",
        "FID_PERIOD_DIV_CODE": "D",
        "FID_ORG_ADJ_PRC": "0",
    }

    return fetch_rows(API_DAILY, TR_DAILY, "output2", params, "FID_INPUT_DATE_2", max_rows=max_rows)

# ============================================================
# 지수 일봉 API
# ============================================================

def fetch_jisu_api(code="0001", days=None, market_div="U"):
    c = str(code or "0001")

    limit_rows = resolve_fetch_rows(days, extra=150)

    rows = []
    seen = set()

    end_date = datetime.now().strftime("%Y%m%d")

    while len(rows) < limit_rows:

        params = {
            "FID_COND_MRKT_DIV_CODE": market_div,
            "FID_INPUT_ISCD": c,
            "FID_INPUT_DATE_1": "19900101",
            "FID_INPUT_DATE_2": end_date,
            "FID_PERIOD_DIV_CODE": "D",
        }

        data, _ = request_with_retry(API_INDEX_DAILY, TR_INDEX_DAILY, params)

        items = data.get("output2") or []

        if not items:
            break

        new_rows = [
            r for r in items
            if str(r.get("stck_bsop_date", "")) not in seen
        ]

        if not new_rows:
            break

        for r in new_rows:
            seen.add(str(r["stck_bsop_date"]))

        rows.extend(new_rows)
        rows = rows[:limit_rows]

        prev_date = (
            datetime.strptime(
                str(rows[-1]["stck_bsop_date"])[:8],
                "%Y%m%d",
            )
            - timedelta(days=1)
        ).strftime("%Y%m%d")

        if prev_date >= end_date:
            break

        end_date = prev_date

        time.sleep(0.1)

    df = pd.DataFrame(rows)

    if not df.empty and "stck_bsop_date" in df.columns:

        df = (
            df.drop_duplicates(subset=["stck_bsop_date"])
            .sort_values(
                "stck_bsop_date",
                ascending=False,
            )
            .head(limit_rows)
            .reset_index(drop=True)
        )

    return df

# ============================================================
# 투자자 / 프로그램 / 공매도
# ============================================================

def get_investor(code=None, days=None):
    c = str(code or CODE).zfill(6)

    max_rows = resolve_fetch_rows(days)

    params = {
        "FID_INPUT_ISCD": c,
        "FID_ORG_ADJ_PRC": "",
        "FID_ETC_CLS_CODE": "",
    }

    return fetch_rows(
        API_INVESTOR,
        TR_INVESTOR,
        "output2",
        params,
        "FID_INPUT_DATE_1",
        max_rows=max_rows,
        allow_partial_500=True,
    )

def get_program(code=None, days=None):
    c = str(code or CODE).zfill(6)

    max_rows = resolve_fetch_rows(days)

    params = {
        "FID_INPUT_ISCD": c,
    }

    return fetch_rows(
        API_PROGRAM,
        TR_PROGRAM,
        "output",
        params,
        "FID_INPUT_DATE_1",
        max_rows=max_rows,
        allow_partial_500=True,
    )

def get_short(start_date, end_date, code=None, days=None):
    c = str(code or CODE).zfill(6)

    max_rows = resolve_fetch_rows(days)

    params = {
        "FID_INPUT_ISCD": c,
        "FID_INPUT_DATE_1": start_date,
    }

    return fetch_rows(
        API_SHORT,
        TR_SHORT,
        "output2",
        params,
        "FID_INPUT_DATE_2",
        max_rows=max_rows,
        allow_partial_500=True,
    )

# ============================================================
# 데이터 변환
# ============================================================

def fmt_date(v):
    s = str(v).replace("-", "")[:8]

    if len(s) == 8 and s.isdigit():
        return f"{s[:4]}-{s[4:6]}-{s[6:8]}"

    return str(v)

def to_num(s):
    return pd.to_numeric(
        s.astype(str)
        .str.replace(",", "")
        .str.strip(),
        errors="coerce",
    )

def normalize_date(df, name):

    if df is None or df.empty:
        return pd.DataFrame(columns=["date"])

    date_col = next(
        (
            c for c in (
                "stck_bsop_date",
                "bsop_date",
                "trd_date",
                "date",
            )
            if c in df.columns
        ),
        None,
    )

    if date_col is None:
        return pd.DataFrame(columns=["date"])

    df = df.copy()

    df["date"] = df[date_col].map(fmt_date)

    df = df.drop_duplicates(subset=["date"])

    if name == "investor":

        col_map = {
            "개인": "prsn_ntby_qty",
            "외국인": "frgn_ntby_qty",
            "기관": "orgn_ntby_qty",
            "연기금": "fund_ntby_qty",
            "사모펀드": "pe_fund_ntby_vol",
        }

    elif name == "program":

        src = next(
            (
                c for c in (
                    "whol_smtn_ntby_qty",
                    "prgm_trd_ntby_qty",
                    "ntby_qty",
                )
                if c in df.columns
            ),
            None,
        )

        col_map = {"프로그램": src} if src else {}

    elif name == "short":

        col_map = {
            "공매도수량": "ssts_cntg_qty",
            "공매도대금": "ssts_tr_pbmn",
        }

    else:
        return pd.DataFrame(columns=["date"])

    out = pd.DataFrame({
        "date": df["date"],
    })

    for col, src in col_map.items():

        out[col] = (
            to_num(df[src])
            if src in df.columns
            else None
        )

    return out

# ============================================================
# RSI / 보조지표 계산
# ============================================================

def get_ilbong_rsi(ilbong, tail_n=None):

    if not ilbong:
        return []

    ilbong.sort(key=lambda row: row["date"])

    df = pd.DataFrame(ilbong)

    df["high"] = pd.to_numeric(df["high"])
    df["low"] = pd.to_numeric(df["low"])
    df["close"] = pd.to_numeric(df["close"])

    df["ma5"] = df["close"].rolling(window=5).mean()
    df["ma20"] = df["close"].rolling(window=20).mean()
    df["ma60"] = df["close"].rolling(window=60).mean()
    df["ma120"] = df["close"].rolling(window=120).mean()

    closes = df["close"]

    N_rsi = 14

    delta = closes.diff()

    u = delta.apply(lambda x: x if x > 0 else 0)
    d = delta.apply(lambda x: -x if x < 0 else 0)

    df["au"] = u.ewm(com=N_rsi - 1, adjust=False).mean()

    df["ad"] = d.ewm(com=N_rsi - 1, adjust=False).mean()

    df["rsi14"] = (
        100 * df["au"] / (df["au"] + df["ad"])
    )

    ema_short, ema_long, signal_n = 12, 26, 9

    df["ema12"] = closes.ewm(span=ema_short, adjust=False).mean()

    df["ema26"] = closes.ewm(span=ema_long, adjust=False).mean()

    df["macd"] = df["ema12"] - df["ema26"]

    df["macd9"] = df["macd"].ewm(span=signal_n, adjust=False).mean()

    N_bol = 20

    df["ma20_bol"] = closes.rolling(window=N_bol).mean()

    stddev_20 = closes.rolling(window=N_bol).std()

    df["bol_u"] = df["ma20_bol"] + stddev_20 * 2
    df["bol_l"] = df["ma20_bol"] - stddev_20 * 2

    df["bol_width"] = df["bol_u"] - df["bol_l"]

    bol_mean = df["bol_width"].mean()

    df["bol_size"] = np.where(
        df["bol_u"].isna(),
        None,
        np.where(df["bol_width"] > bol_mean * 1.5, "Big", "Small"),
    )

    df["bol_dolpa"] = np.where(
        df["bol_u"].isna(),
        None,
        np.where(
            df["close"] > df["bol_u"],
            "상향돌파",
            np.where(df["close"] < df["bol_l"], "하향돌파", "보통"),
        ),
    )

    high_26 = df["high"].rolling(window=26).max()
    low_26 = df["low"].rolling(window=26).min()

    kijun = (high_26 + low_26) / 2

    high_9 = df["high"].rolling(window=9).max()
    low_9 = df["low"].rolling(window=9).min()

    tenkan = (high_9 + low_9) / 2

    df["ilmok_a"] = ((kijun + tenkan) / 2).shift(25)

    high_52 = df["high"].rolling(window=52).max()
    low_52 = df["low"].rolling(window=52).min()

    df["ilmok_b"] = ((high_52 + low_52) / 2).shift(25)

    df["ilmok_yang"] = np.where(
        df["ilmok_a"].isna() | df["ilmok_b"].isna(),
        None,
        np.where(df["ilmok_a"] > df["ilmok_b"], "양운", "음운"),
    )

    nan_condition = (
        df["ilmok_a"].isna()
        | df["ilmok_b"].isna()
    )

    df["ilmok_dolpa"] = np.where(
        nan_condition,
        None,
        np.where(
            (df["high"] > df["ilmok_a"])
            & (df["high"] > df["ilmok_b"]),
            "상향돌파",
            np.where(
                (df["low"] < df["ilmok_a"])
                & (df["low"] < df["ilmok_b"]),
                "하향돌파",
                np.where(
                    (
                        (df["low"] > df["ilmok_a"])
                        & (df["low"] < df["ilmok_b"])
                    )
                    | (
                        (df["low"] < df["ilmok_a"])
                        & (df["low"] > df["ilmok_b"])
                    )
                    | (
                        (df["high"] > df["ilmok_a"])
                        & (df["high"] < df["ilmok_b"])
                    )
                    | (
                        (df["high"] < df["ilmok_a"])
                        & (df["high"] > df["ilmok_b"])
                    ),
                    "구름내부",
                    "보통",
                ),
            ),
        ),
    )

    if tail_n is not None and tail_n > 0:

        target_ilbong = ilbong[-tail_n:]
        start_idx = len(df) - tail_n

    else:

        target_ilbong = ilbong
        start_idx = 0

    for i, row in enumerate(target_ilbong):

        df_idx = start_idx + i

        if df_idx < 0 or df_idx >= len(df):
            continue

        row["ma5"] = (
            round(df["ma5"].iloc[df_idx], 2)
            if pd.notna(df["ma5"].iloc[df_idx])
            else None
        )

        row["ma20"] = (
            round(df["ma20"].iloc[df_idx], 2)
            if pd.notna(df["ma20"].iloc[df_idx])
            else None
        )

        row["ma60"] = (
            round(df["ma60"].iloc[df_idx], 2)
            if pd.notna(df["ma60"].iloc[df_idx])
            else None
        )

        row["ma120"] = (
            round(df["ma120"].iloc[df_idx], 2)
            if pd.notna(df["ma120"].iloc[df_idx])
            else None
        )

        row["ema26"] = (
            round(df["ema26"].iloc[df_idx], 4)
            if pd.notna(df["ema26"].iloc[df_idx])
            else None
        )

        row["rsi14"] = (
            round(df["rsi14"].iloc[df_idx], 4)
            if pd.notna(df["rsi14"].iloc[df_idx])
            else None
        )

        row["macd"] = (
            round(df["macd"].iloc[df_idx], 4)
            if pd.notna(df["macd"].iloc[df_idx])
            else None
        )

        row["macd9"] = (
            round(df["macd9"].iloc[df_idx], 4)
            if pd.notna(df["macd9"].iloc[df_idx])
            else None
        )

        row["bol_u"] = (
            round(df["bol_u"].iloc[df_idx], 2)
            if pd.notna(df["bol_u"].iloc[df_idx])
            else None
        )

        row["bol_l"] = (
            round(df["bol_l"].iloc[df_idx], 2)
            if pd.notna(df["bol_l"].iloc[df_idx])
            else None
        )

        row["bol_size"] = (
            df["bol_size"].iloc[df_idx]
            if pd.notna(df["bol_size"].iloc[df_idx])
            else None
        )

        row["bol_dolpa"] = (
            df["bol_dolpa"].iloc[df_idx]
            if pd.notna(df["bol_dolpa"].iloc[df_idx])
            else None
        )

        row["ilmok_a"] = (
            round(df["ilmok_a"].iloc[df_idx], 2)
            if pd.notna(df["ilmok_a"].iloc[df_idx])
            else None
        )

        row["ilmok_b"] = (
            round(df["ilmok_b"].iloc[df_idx], 2)
            if pd.notna(df["ilmok_b"].iloc[df_idx])
            else None
        )

        row["ilmok_yang"] = (
            df["ilmok_yang"].iloc[df_idx]
            if (
                pd.notna(df["ilmok_yang"].iloc[df_idx])
                and df["ilmok_yang"].iloc[df_idx] != "?"
            )
            else None
        )

        row["ilmok_dolpa"] = (
            df["ilmok_dolpa"].iloc[df_idx]
            if (
                pd.notna(df["ilmok_dolpa"].iloc[df_idx])
                and df["ilmok_dolpa"].iloc[df_idx] != "?"
            )
            else None
        )

    return target_ilbong

# ============================================================
# 시장별 투자자 수급 (코스피)
# ============================================================

def get_market_investor(days=None, date=None, code="코스피"):
    """
    국내 지수별 시장 투자자 수급을 조회합니다.
    API 1회 최대 300건 제한을 고려해 과거 기준일을 이동하며 반복 조회합니다.
    """
    max_rows = resolve_fetch_rows(days)
    target_date = str(date or datetime.now().strftime("%Y%m%d")).replace("-", "")[:8]

    market_map = {
        "코스피": ("KSP", "0001", "0001"),
        "코스닥": ("KSQ", "1001", "1001"),
        "한국반도체": ("KSP", "0001", "0027"),
        "한국바이오": ("KSP", "0001", "0026"),
        "한국에너지": ("KSP", "0001", "0021"),
    }

    target = market_map.get(str(code).strip())
    empty_cols = ["date", "개인", "외국인", "기관", "연기금", "사모펀드"]
    if target is None:
        return pd.DataFrame(columns=empty_cols)

    market_code, input_code, sub_code = target
    collected = []
    seen_dates = set()
    cursor_date = target_date

    while len(seen_dates) < max_rows:
        params = {
            "FID_COND_MRKT_DIV_CODE": "U",
            "FID_INPUT_ISCD": input_code,
            "FID_INPUT_DATE_1": cursor_date,
            "FID_INPUT_ISCD_1": market_code,
            "FID_INPUT_DATE_2": cursor_date,
            "FID_INPUT_ISCD_2": sub_code,
        }

        data, _ = request_with_retry(
            API_MARKET_INVESTOR,
            TR_MARKET_INVESTOR,
            params,
        )

        page_rows = data.get("output") or []
        if not page_rows:
            break

        page_dates = []
        for item in page_rows:
            raw_date = str(item.get("stck_bsop_date") or "").replace("-", "")[:8]
            if len(raw_date) != 8 or not raw_date.isdigit():
                continue
            page_dates.append(raw_date)
            if raw_date in seen_dates:
                continue

            collected.append({
                "date": fmt_date(raw_date),
                "개인": pd.to_numeric(item.get("prsn_ntby_qty"), errors="coerce"),
                "외국인": pd.to_numeric(item.get("frgn_ntby_qty"), errors="coerce"),
                "기관": pd.to_numeric(item.get("orgn_ntby_qty"), errors="coerce"),
                "연기금": pd.to_numeric(item.get("fund_ntby_qty"), errors="coerce"),
                "사모펀드": pd.to_numeric(item.get("pe_fund_ntby_vol"), errors="coerce"),
            })
            seen_dates.add(raw_date)

        if not page_dates or len(seen_dates) >= max_rows:
            break

        oldest = min(page_dates)
        next_date = (
            datetime.strptime(oldest, "%Y%m%d") - timedelta(days=1)
        ).strftime("%Y%m%d")

        if next_date >= cursor_date:
            break

        cursor_date = next_date
        time.sleep(0.1)

    if not collected:
        return pd.DataFrame(columns=empty_cols)

    return (
        pd.DataFrame(collected)
        .drop_duplicates(subset=["date"], keep="last")
        .sort_values("date", ascending=False)
        .head(max_rows)
        .reset_index(drop=True)
    )


# ============================================================
# 지수 설정
# ============================================================

JISU_TARGETS = (
    "코스피", "코스닥", "나스닥", "다우", "닛케이",
    "미국반도체", "미국바이오", "미국에너지",
    "한국반도체", "한국바이오", "한국에너지",
)

FOREIGN_FDR_MAP = {
    "나스닥": ("나스닥", "IXIC"),
    "IXIC": ("나스닥", "IXIC"),
    "^IXIC": ("나스닥", "IXIC"),

    "다우": ("다우", "DJI"),
    "DJI": ("다우", "DJI"),
    "^DJI": ("다우", "DJI"),

    "닛케이": ("닛케이", "N225"),
    "N225": ("닛케이", "N225"),
    "^N225": ("닛케이", "N225"),

    "미국반도체": ("미국반도체", "SOXX"),
    "SOXX": ("미국반도체", "SOXX"),

    "미국바이오": ("미국바이오", "IBB"),
    "IBB": ("미국바이오", "IBB"),
    "XBI": ("미국바이오", "XBI"),

    "미국에너지": ("미국에너지", "XLE"),
    "XLE": ("미국에너지", "XLE"),
}

KIS_JISU_MAP = {
    "0001": ("코스피", "0001"),
    "코스피": ("코스피", "0001"),

    "1001": ("코스닥", "1001"),
    "코스닥": ("코스닥", "1001"),

    "한국반도체": ("한국반도체", "0027"),
    "한국바이오": ("한국바이오", "0026"),
    "한국에너지": ("한국에너지", "0021"),
}

# ============================================================
# 지수 수집
# ============================================================

def get_jisu(code="all", days=None, market_div="U", save_db=False):
    raw = str(code or "all").strip()

    req_days = resolve_days(days)

    if raw.lower() in {"all", "전체", "지수전체"}:

        frames = []

        for target in JISU_TARGETS:

            df_one = get_jisu(code=target, days=req_days, market_div=market_div, save_db=save_db)

            if df_one is not None and not df_one.empty:
                frames.append(df_one)

        return (
            pd.concat(frames, ignore_index=True)
            if frames
            else pd.DataFrame(columns=JISU_COLS)
        )

    key = raw.upper()

    if key in FOREIGN_FDR_MAP:

        save_code, fdr_symbol = FOREIGN_FDR_MAP[key]

        start_dt = (
            datetime.now()
            - timedelta(days=max(req_days * 2 + 200, 400))
        ).strftime("%Y-%m-%d")

        import FinanceDataReader as fdr

        hist = fdr.DataReader(fdr_symbol, start_dt)

        if hist is None or hist.empty:
            return pd.DataFrame(columns=JISU_COLS)

        hist = hist.reset_index()

        dt_col = (
            "Date"
            if "Date" in hist.columns
            else hist.columns[0]
        )

        df = pd.DataFrame({
            "code": save_code,
            "date": pd.to_datetime(hist[dt_col]).dt.strftime("%Y-%m-%d"),

            "open": to_num(hist["Open"]),
            "high": to_num(hist["High"]),
            "low": to_num(hist["Low"]),
            "close": to_num(hist["Close"]),

            "volume": to_num(
                hist.get(
                    "Volume",
                    pd.Series(dtype="float64"),
                )
            ),
        })

        df = (
            df.dropna(subset=["date", "close"])
            .drop_duplicates(subset=["date"])
            .sort_values("date")
            .reset_index(drop=True)
        )

    else:

        save_code, api_code = KIS_JISU_MAP.get(
            raw,
            (raw, raw),
        )

        get_token()

        print(f"[지수 일봉] {save_code}: {req_days}일(+지표 계산 여유분) API 조회 시작", flush=True)
        raw_df = fetch_jisu_api(code=api_code, days=req_days, market_div=market_div)
        print(f"[지수 일봉] {save_code}: API 조회 완료 {len(raw_df)}건", flush=True)

        if raw_df.empty:
            return pd.DataFrame(columns=JISU_COLS)

        base = raw_df.drop_duplicates(
            subset=["stck_bsop_date"]
        ).copy()

        df = pd.DataFrame({
            "code": save_code,

            "date": base["stck_bsop_date"].map(fmt_date),

            "open": to_num(
                base.get(
                    "bstp_nmix_oprc",
                    base.get(
                        "stck_oprc",
                        pd.Series(dtype="object"),
                    ),
                )
            ),

            "high": to_num(
                base.get(
                    "bstp_nmix_hgpr",
                    base.get(
                        "stck_hgpr",
                        pd.Series(dtype="object"),
                    ),
                )
            ),

            "low": to_num(
                base.get(
                    "bstp_nmix_lwpr",
                    base.get(
                        "stck_lwpr",
                        pd.Series(dtype="object"),
                    ),
                )
            ),

            "close": to_num(
                base.get(
                    "bstp_nmix_prpr",
                    base.get(
                        "stck_clpr",
                        pd.Series(dtype="object"),
                    ),
                )
            ),

            "volume": to_num(
                base.get(
                    "acml_vol",
                    pd.Series(dtype="object"),
                )
            ),
        }).sort_values("date").reset_index(drop=True)

        # 국내 5개 지수/업종에 시장별 투자자 수급을 날짜 기준으로 병합합니다.
        # HTML에서 전달된 req_days를 그대로 사용해 가격과 수급의 조회 일수를 맞춥니다.
        # API에서 제공하지 않는 날짜는 NULL로 유지합니다.
        if save_code in {"코스피", "코스닥", "한국반도체", "한국바이오", "한국에너지"}:
            print(f"[지수 수급] {save_code}: 투자자 수급 조회 시작 ({req_days}일)", flush=True)
            investor_df = get_market_investor(
                days=req_days,
                date=base["stck_bsop_date"].max(),
                code=save_code,
            )
            print(f"[지수 수급] {save_code}: 투자자 수급 조회 완료 {len(investor_df)}건", flush=True)
            if not investor_df.empty:
                df = df.merge(investor_df, on="date", how="left")

        # 프로그램매매는 수집하지 않습니다.

    investor_cols = ["개인", "외국인", "기관", "연기금", "사모펀드"]
    for col in investor_cols + ["프로그램"]:
        if col not in df.columns:
            df[col] = None

    print(
        f"[지수 수급] {save_code}: "
        f"외국인 등 {int(df['외국인'].notna().sum())}/{len(df)}건"
    )

    calc_rows = get_ilbong_rsi(
        df.to_dict("records"),
        tail_n=req_days,
    )

    out = pd.DataFrame(calc_rows)

    for col in JISU_COLS:
        if col not in out.columns:
            out[col] = None

    out = out[JISU_COLS].reset_index(drop=True)

    create_jisu_fn = getattr(db_mod, "create_tb_jisu", None)
    insert_jisu_fn = getattr(db_mod, "insert_tb_jisu", None)

    # 1단계: 지수 일봉과 투자자 수급을 먼저 DB에 저장합니다.
    # 프로그램매매 API가 지연되거나 실패해도 핵심 지수 데이터는 보존됩니다.
    if save_db and callable(insert_jisu_fn):
        if callable(create_jisu_fn):
            create_jisu_fn(verbose=False)
        ok = insert_jisu_fn(out, verbose=False)
        print(f"[DB] {save_code} 일봉/수급 선저장: {ok} ({len(out)}행)")


    return out

# ============================================================
# 일봉 + 투자자 + 프로그램 + 공매도 병합
# ============================================================

def merge_by_date(ilbong, investor=None, program=None, short=None, code=None, days=None):
    c = str(code or CODE).zfill(6)

    req_days = resolve_days(days)

    base = ilbong.copy()

    base["date"] = base["stck_bsop_date"].map(fmt_date)

    base = base.drop_duplicates(subset=["date"])

    df = pd.DataFrame({
        "code": c,
        "date": base["date"],

        "open": to_num(
            base.get(
                "stck_oprc",
                pd.Series(dtype="object"),
            )
        ),

        "high": to_num(
            base.get(
                "stck_hgpr",
                pd.Series(dtype="object"),
            )
        ),

        "low": to_num(
            base.get(
                "stck_lwpr",
                pd.Series(dtype="object"),
            )
        ),

        "close": to_num(
            base.get(
                "stck_clpr",
                pd.Series(dtype="object"),
            )
        ),

        "volume": to_num(
            base.get(
                "acml_vol",
                pd.Series(dtype="object"),
            )
        ),
    })

    for name, other in [
        ("investor", investor),
        ("program", program),
        ("short", short),
    ]:

        normalized = normalize_date(other, name)

        if not normalized.empty:
            df = df.merge(normalized, on="date", how="left")

    for col in TB_ILBONG_COLS:
        if col not in df.columns:
            df[col] = None

    df = (
        df[TB_ILBONG_COLS]
        .sort_values("date")
        .reset_index(drop=True)
    )

    rows = get_ilbong_rsi(
        df.to_dict("records"),
        tail_n=req_days,
    )

    return pd.DataFrame(rows)[TB_ILBONG_COLS]

def restore_investor_from_db(df, code):
    investor_cols = ["개인", "외국인", "기관", "연기금", "사모펀드"]
    if df.empty:
        return df

    select_fn = getattr(db_mod, "select_tb_ilbong", None)
    if not callable(select_fn):
        for col in investor_cols:
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)
        return df

    try:
        rows = select_fn(str(code).zfill(6), start_date=df["date"].min(), end_date=df["date"].max())
    except Exception:
        rows = []

    if rows:
        old = pd.DataFrame(rows)
        if "date" in old.columns:
            old["date"] = old["date"].map(fmt_date)
            old = old.drop_duplicates(subset=["date"], keep="last")
            keep_cols = ["date"] + [c for c in investor_cols if c in old.columns]
            old = old[keep_cols]
            df = df.merge(old, on="date", how="left", suffixes=("", "_old"))

            for col in investor_cols:
                old_col = f"{col}_old"
                if old_col in df.columns:
                    df[col] = df[col].where(df[col].notna(), df[old_col])
                    df.drop(columns=[old_col], inplace=True)

    for col in investor_cols:
        df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)

    return df


# ============================================================
# 종목 일봉 저장
# ============================================================

def set_ilbong(code=None, name="", days=None, save_db=True):
    global INVESTOR_API_DISABLED

    c = str(code or CODE).zfill(6)
    req_days = resolve_days(days)
    ilbong = fetch_ilbong_api(c, days=req_days)

    if ilbong.empty:
        return pd.DataFrame(columns=TB_ILBONG_COLS), "일봉 0건 (일봉오류)"

    investor = pd.DataFrame()
    program = pd.DataFrame()
    short = pd.DataFrame()
    errs = []

    with ThreadPoolExecutor(max_workers=2) as ex:
        futures = {}
        if not INVESTOR_API_DISABLED:
            futures["investor"] = ex.submit(get_investor, c, req_days)
        futures["program"] = ex.submit(get_program, c, req_days)

        for key, fut in futures.items():
            try:
                val = fut.result()
                if key == "investor":
                    investor = val
                else:
                    program = val
                if getattr(val, "attrs", {}).get("had_error"):
                    errs.append(f"{key}오류")
            except Exception as e:
                errs.append(f"{key}오류")
                if key == "investor" and "OPSQ2001" in str(e):
                    INVESTOR_API_DISABLED = True

    result = merge_by_date(ilbong, investor, program, short, code=c, days=req_days)

    if INVESTOR_API_DISABLED or any(x.startswith("investor") for x in errs):
        result = restore_investor_from_db(result, c)

    if not result.empty and save_db:
        insert_tb_ilbong(result, verbose=False)

    msg = f"{len(result)}행" + (f" ({', '.join(errs)})" if errs else "")
    return result, msg

# ============================================================
# DB 조회 또는 수집
# ============================================================

def get_ilbong(code=None, days=None, refresh=False, save_db=True):
    c = str(code or CODE).zfill(6)

    req_days = resolve_days(days)

    if save_db:
        create_tb_ilbong(verbose=False)

    select_fn = getattr(db_mod, "select_tb_ilbong", None)

    if not refresh and callable(select_fn):

        try:
            rows = select_fn(c, limit=req_days)

            if rows:

                df = pd.DataFrame(rows)

                for col in TB_ILBONG_COLS:
                    if col not in df.columns:
                        df[col] = None

                return (
                    df[TB_ILBONG_COLS]
                    .sort_values("date")
                    .tail(req_days)
                    .reset_index(drop=True)
                )

        except Exception:
            pass

    result, _ = set_ilbong(c, days=req_days, save_db=save_db)

    return result

# ============================================================
# 전체 수집 대상 조회
# ============================================================

def get_target_codes():
    """
    tb_kospi에 저장된 전체 종목 코드와 종목명을 반환합니다.

    종목 수 제한을 두지 않습니다.
    tb_kospi의 데이터가 수집 대상의 기준입니다.
    """

    rows = select_tb_kospi_name()

    return [
        (str(row[0]).zfill(6), row[1])
        for row in rows
    ]

# ============================================================
# 전체 일봉 수집
# ============================================================

def main(codes=None, save_db=True, save_csv=True, days=None, start_index=1, progress_callback=None):
    global INVESTOR_API_DISABLED
    INVESTOR_API_DISABLED = False

    """
    전체 일봉 수집.

    start_index:
        1부터 시작하는 종목 순번

    progress_callback:
        종목 처리 후 진행상황 전달
    """

    t0 = time.time()

    req_days = resolve_days(days)

    try:
        start_index = int(start_index)

    except (TypeError, ValueError):
        raise ValueError("시작 순번은 정수여야 합니다.")

    if start_index < 1:
        raise ValueError("시작 순번은 1 이상이어야 합니다.")

    if save_db:
        create_tb_ilbong(verbose=False)

    if codes is None:
        codes = get_target_codes()

    else:
        codes = list(codes)

    total = len(codes)

    if total == 0:
        raise RuntimeError("tb_kospi에 수집할 종목이 없습니다.")

    if start_index > total + 1:
        raise ValueError(f"시작 순번은 1~{total + 1} 범위여야 합니다.")

    get_token()

    dfs = []

    for i in range(start_index, total + 1):

        item = codes[i - 1]

        code, name = (
            item
            if isinstance(item, (tuple, list))
            else (item, "")
        )

        c = str(code).zfill(6)

        print(f"[{i}/{total}] [{c}] {name} ({req_days}일)", flush=True)

        try:
            df, msg = set_ilbong(c, name=name, days=req_days, save_db=save_db)
        except Exception:
            print(f"\\n[일봉 수집 오류] 종목: {c} {name}", flush=True)
            traceback.print_exc()
            raise

        if not df.empty:
            dfs.append(df)

        if progress_callback is not None:

            progress_callback({
                "current_index": i,
                "total": total,
                "code": c,
                "name": name,
                "days": req_days,
                "count": len(df),
                "message": msg,
                "processed": True,
            })

    result = (
        pd.concat(dfs, ignore_index=True)
        if dfs
        else pd.DataFrame(columns=TB_ILBONG_COLS)
    )

    if save_csv:

        result.to_csv("ilbong_300.csv", index=False, encoding="utf-8-sig")

    print(
        f"완료 ({time.time() - t0:.1f}초) | 총 {len(result)}행",
        flush=True,
    )

    return result

# ============================================================
# 직접 실행
# ============================================================

if __name__ == "__main__":

    # jisu_df = get_jisu("all", days=DAYS, save_db=True)
    # print(f"코스피 지수: {len(jisu_df)}행")

    main(days=DAYS)
