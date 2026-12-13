import json
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from pathlib import Path
import pandas as pd
import requests
from key import CONFIG

MODE = "paper"
BASE_URL = CONFIG[MODE]["URL"]
APP_KEY = CONFIG[MODE]["APP_KEY"]
APP_SECRET = CONFIG[MODE]["APP_SECRET"]
TARGET_ROWS = 500
TOKEN_FILE = Path(f"token_{MODE}.json")
TOKEN = None

KOSPI_300 = [
    ("005930", "삼성전자"),
]

API_DAILY = "/uapi/domestic-stock/v1/quotations/inquire-daily-itemchartprice"
TR_DAILY = "FHKST03010100"
API_INVESTOR = "/uapi/domestic-stock/v1/quotations/investor-trade-by-stock-daily"
TR_INVESTOR = "FHPTJ04160001"
API_PROGRAM = "/uapi/domestic-stock/v1/quotations/program-trade-by-stock-daily"
TR_PROGRAM = "FHPPG04650201"
API_SHORT = "/uapi/domestic-stock/v1/quotations/daily-short-sale"
TR_SHORT = "FHPST04830000"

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


def get_token(force_refresh=False):
    global TOKEN
    if not force_refresh and TOKEN:
        return TOKEN
    if not force_refresh and TOKEN_FILE.exists():
        saved = json.loads(TOKEN_FILE.read_text(encoding="utf-8"))
        if saved.get("access_token") and time.time() < saved.get("expires_at", 0) - 60:
            TOKEN = saved["access_token"]
            return TOKEN
    r = requests.post(BASE_URL + "/oauth2/tokenP", json={"grant_type": "client_credentials", "appkey": APP_KEY, "appsecret": APP_SECRET}, timeout=30)
    if not r.ok:
        r.raise_for_status()
    data = r.json()
    expires_in = int(data.get("expires_in", 86400))
    TOKEN = data["access_token"]
    TOKEN_FILE.write_text(json.dumps({"access_token": TOKEN, "expires_at": time.time() + expires_in}), encoding="utf-8")
    return TOKEN


def kis_get(path, tr_id, params, tr_cont=""):
    token = get_token()
    headers = {"content-type": "application/json", "authorization": f"Bearer {token}", "appkey": APP_KEY, "appsecret": APP_SECRET, "tr_id": tr_id, "tr_cont": tr_cont, "custtype": "P"}
    r = requests.get(BASE_URL + path, headers=headers, params=params, timeout=30)
    r.raise_for_status()
    data = r.json()
    if data.get("rt_cd") != "0":
        raise RuntimeError(f"{tr_id}: {data.get('msg_cd')} {data.get('msg1')}")
    return data, r.headers


def _prev_ymd(ymd):
    return (datetime.strptime(str(ymd)[:8], "%Y%m%d") - timedelta(days=1)).strftime("%Y%m%d")


def _to_date_str(val):
    s = str(val).replace("-", "")[:8]
    return f"{s[:4]}-{s[4:6]}-{s[6:8]}" if len(s) == 8 and s.isdigit() else str(val)


def _to_num(series):
    return pd.to_numeric(series.astype(str).str.replace(",", "").str.strip(), errors="coerce")


def _paged_collect(path, tr_id, out_key, base_params, date_key, target_rows=TARGET_ROWS, sleep_sec=0.08):
    rows, seen, cur_date = [], set(), datetime.now().strftime("%Y%m%d")
    while len(rows) < target_rows:
        params = dict(base_params, **{date_key: cur_date})
        try:
            data, _ = kis_get(path, tr_id, params)
        except Exception:
            if tr_id == TR_SHORT and rows:
                break
            raise
        items = data.get(out_key, [])
        if not items:
            break
        added = 0
        for it in items:
            d = str(it.get("stck_bsop_date", ""))
            if d and d not in seen:
                seen.add(d)
                rows.append(it)
                added += 1
                if len(rows) >= target_rows:
                    break
        if added == 0:
            break
        nxt = _prev_ymd(rows[-1]["stck_bsop_date"])
        if nxt >= cur_date:
            break
        cur_date = nxt
        time.sleep(sleep_sec)
    df = pd.DataFrame(rows)
    if not df.empty and "stck_bsop_date" in df.columns:
        df = df.drop_duplicates(subset=["stck_bsop_date"]).sort_values("stck_bsop_date", ascending=False).head(target_rows).reset_index(drop=True)
    return df


def get_ilbong(code):
    return _paged_collect(API_DAILY, TR_DAILY, "output2", {"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": code, "FID_INPUT_DATE_1": "19900101", "FID_PERIOD_DIV_CODE": "D", "FID_ORG_ADJ_PRC": "0"}, "FID_INPUT_DATE_2")


def get_investor(code):
    return _paged_collect(API_INVESTOR, TR_INVESTOR, "output2", {"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": code, "FID_ORG_ADJ_PRC": "", "FID_ETC_CLS_CODE": ""}, "FID_INPUT_DATE_1")


def get_program(code):
    return _paged_collect(API_PROGRAM, TR_PROGRAM, "output", {"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": code}, "FID_INPUT_DATE_1")


def get_short(code, start_date):
    return _paged_collect(API_SHORT, TR_SHORT, "output2", {"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": code, "FID_INPUT_DATE_1": start_date}, "FID_INPUT_DATE_2")


def normalize_date(df, name):
    if df is None or df.empty:
        return pd.DataFrame(columns=["date"])
    date_col = next((c for c in ("stck_bsop_date", "bsop_date", "trd_date", "date") if c in df.columns), None)
    if date_col is None:
        return pd.DataFrame(columns=["date"])
    out = df.copy()
    out["date"] = out[date_col].map(_to_date_str)
    out = out.drop_duplicates(subset=["date"])

    if name == "investor":
        mapping = {"개인": "prsn_ntby_qty", "외국인": "frgn_ntby_qty", "기관": "orgn_ntby_qty", "연기금": "fund_ntby_qty", "사모펀드": "pe_fund_ntby_vol"}
    elif name == "program":
        pgm_src = next((c for c in ("whol_smtn_ntby_qty", "prgm_trd_ntby_qty", "ntby_qty") if c in out.columns), None)
        mapping = {"프로그램": pgm_src} if pgm_src else {}
    elif name == "short":
        mapping = {"공매도수량": "ssts_cntg_qty", "공매도대금": "ssts_tr_pbmn"}
    else:
        return pd.DataFrame(columns=["date"])

    res = pd.DataFrame({"date": out["date"]})
    for target_col, src_col in mapping.items():
        res[target_col] = _to_num(out[src_col]) if src_col in out.columns else None
    return res


def merge_by_date(code, daily, investor=None, program=None, short=None):
    base = daily.copy()
    base["date"] = base["stck_bsop_date"].map(_to_date_str)
    base = base.drop_duplicates(subset=["date"])

    df = pd.DataFrame({
        "code": str(code).zfill(6),
        "date": base["date"],
        "open": _to_num(base.get("stck_oprc", pd.Series(dtype="object"))),
        "high": _to_num(base.get("stck_hgpr", pd.Series(dtype="object"))),
        "low": _to_num(base.get("stck_lwpr", pd.Series(dtype="object"))),
        "close": _to_num(base.get("stck_clpr", pd.Series(dtype="object"))),
        "volume": _to_num(base.get("acml_vol", pd.Series(dtype="object"))),
    })

    for name, other in [("investor", investor), ("program", program), ("short", short)]:
        norm = normalize_date(other, name)
        if not norm.empty:
            df = df.merge(norm, on="date", how="left")

    for col in TB_ILBONG_COLS:
        if col not in df.columns:
            df[col] = None

    return df[TB_ILBONG_COLS].sort_values("date").reset_index(drop=True)


def collect_one(code):
    c = str(code).zfill(6)
    ilbong = get_ilbong(c)
    if ilbong.empty:
        return pd.DataFrame(columns=TB_ILBONG_COLS), "일봉 0건"
    start_date = ilbong.iloc[-1]["stck_bsop_date"]
    investor = program = short = pd.DataFrame()
    errs = []
    with ThreadPoolExecutor(max_workers=3) as ex:
        f_inv = ex.submit(get_investor, c)
        f_pgm = ex.submit(get_program, c)
        f_sht = ex.submit(get_short, c, start_date)
        for label, fut, target in [("투자자", f_inv, "inv"), ("프로그램", f_pgm, "pgm"), ("공매도", f_sht, "sht")]:
            try:
                res = fut.result()
                if target == "inv": investor = res
                elif target == "pgm": program = res
                else: short = res
            except Exception as e:
                if target != "sht":
                    errs.append(f"{label}오류:{e}")
    merged = merge_by_date(c, ilbong, investor, program, short)
    status = f"{len(merged)}행" + (f" ({','.join(errs)})" if errs else "")
    return merged, status


def main(codes=KOSPI_300):
    t0 = time.time()
    get_token()
    total = len(codes)
    frames = []
    for idx, item in enumerate(codes, start=1):
        code, name = (item if isinstance(item, (tuple, list)) else (item, ""))
        c = str(code).zfill(6)
        df, status = collect_one(c)
        if not df.empty:
            frames.append(df)
        print(f"{idx}/{total} [{c}] {name} -> {status}")
    result = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=TB_ILBONG_COLS)
    result.to_csv("ilbong_300.csv", index=False, encoding="utf-8-sig")
    print(f"완료 ({time.time() - t0:.1f}초) | 총 {len(result)}행")


if __name__ == "__main__":
    main()
