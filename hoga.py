from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
import json
from pathlib import Path
import time
from typing import Iterable, Optional
import requests
from sqlalchemy import text
from key import CONFIG
import db

# ============================================================
# 수집 및 테스트 기본 파라미터 (300종목 단일 배치 기준)
# ============================================================
REFRESH_HOGA = True          # True면 run_test() 시 300종목 수집 실행
BATCH_SIZE = 300             # 한 번에 수집할 종목 수
BATCH_COUNT = 1              # 반복 횟수 (300 * 1 = 300종목)
MAX_WORKERS = 6              # 동시 요청 워커 수
MAX_RETRIES = 5              # 배치당 최대 시도 횟수
RETRY_DELAY = 1.5            # 재시도 전 대기 시간(초)
REQUEST_TIMEOUT = 10.0

MODE_FILTER = "buy"          # "buy" | "sell" | "other"
MIN_REM = 100                # 기준 잔량
RATIO_1 = 3.0                # 1차 잔량 비율
RATIO_2 = 2.0                # 2차 잔량 비율
SHOW_RAW_SAMPLE = False
TOP_N = 20

# ============================================================
# KIS API 연결 설정 (ilbong.py와 동일한 key.CONFIG 구조)
# ============================================================
KIS_MODE = "paper"
BASE_URL = CONFIG[KIS_MODE]["URL"].rstrip("/")
APP_KEY = CONFIG[KIS_MODE]["APP_KEY"]
APP_SECRET = CONFIG[KIS_MODE]["APP_SECRET"]
TOKEN_FILE = Path(f"token_{KIS_MODE}.json")
TOKEN = None

HOGA_PATH = "/uapi/domestic-stock/v1/quotations/inquire-asking-price-exp-ccn"
TR_ID = "FHKST01010200"


def now_str() -> str:
    return datetime.now().strftime("%H:%M:%S.%f")[:-3]


def _to_int(val, default: int = 0) -> int:
    if val is None or val == "":
        return default
    try:
        return int(str(val).replace(",", "").strip())
    except (ValueError, TypeError):
        return default


def get_token() -> str:
    global TOKEN
    if TOKEN:
        return TOKEN
    if TOKEN_FILE.exists():
        saved = json.loads(TOKEN_FILE.read_text(encoding="utf-8"))
        if saved.get("access_token") and time.time() < saved.get("expires_at", 0) - 60:
            TOKEN = saved["access_token"]
            return TOKEN
    r = requests.post(
        BASE_URL + "/oauth2/tokenP",
        json={"grant_type": "client_credentials", "appkey": APP_KEY, "appsecret": APP_SECRET},
        timeout=30,
    )
    r.raise_for_status()
    data = r.json()
    expires_in = int(data.get("expires_in", 86400))
    TOKEN = data["access_token"]
    TOKEN_FILE.write_text(
        json.dumps({"access_token": TOKEN, "expires_at": time.time() + expires_in}),
        encoding="utf-8",
    )
    print("토큰 발급 완료")
    return TOKEN


def fetch_single_hoga(code: str, token: str) -> dict:
    """단일 종목 10호가 조회 및 파싱"""
    url = f"{BASE_URL}{HOGA_PATH}"
    headers = {
        "content-type": "application/json; charset=utf-8",
        "authorization": f"Bearer {token}",
        "appkey": APP_KEY,
        "appsecret": APP_SECRET,
        "tr_id": TR_ID,
        "custtype": "P",
    }
    params = {
        "FID_COND_MRKT_DIV_CODE": "J",
        "FID_INPUT_ISCD": code,
    }

    resp = requests.get(url, headers=headers, params=params, timeout=REQUEST_TIMEOUT)
    resp.raise_for_status()

    payload = resp.json()
    if payload.get("rt_cd") not in (None, "0"):
        raise RuntimeError(f"KIS API 오류 [{code}]: {payload.get('msg1', 'unknown error')}")

    out1 = payload.get("output1") or {}
    if not out1:
        raise ValueError(f"빈 output1 응답 [{code}]")

    record = {
        "code": code,
        "updated_at": datetime.now(),
    }
    for i in range(1, 11):
        record[f"offer{i}"] = _to_int(out1.get(f"askp{i}"))
        record[f"bid{i}"] = _to_int(out1.get(f"bidp{i}"))
        record[f"offer_rem{i}"] = _to_int(out1.get(f"askp_rsqn{i}"))
        record[f"bid_rem{i}"] = _to_int(out1.get(f"bidp_rsqn{i}"))
    return record


def save_hoga_records(records: list[dict]) -> int:
    """차수별 성공 건을 tb_hoga에 즉시 Upsert 저장"""
    if not records:
        return 0

    cols = ["code"]
    for i in range(1, 11):
        cols.extend([f"offer{i}", f"bid{i}", f"offer_rem{i}", f"bid_rem{i}"])
    cols.append("updated_at")

    col_list_sql = ", ".join(cols)
    param_list_sql = ", ".join(f":{c}" for c in cols)
    update_cols = [c for c in cols if c != "code"]
    update_sql = ", ".join(f"{c} = EXCLUDED.{c}" for c in update_cols)

    sql = text(f"""
        INSERT INTO tb_hoga ({col_list_sql})
        VALUES ({param_list_sql})
        ON CONFLICT (code) DO UPDATE SET
            {update_sql}
    """)

    with db.engine.begin() as conn:
        conn.execute(sql, records)

    return len(records)


def get_kospi_codes(limit: int = BATCH_SIZE) -> list[str]:
    sql = text("""
        SELECT "코드" AS code
        FROM tb_kospi
        WHERE "코드" IS NOT NULL
        ORDER BY "코드"
        LIMIT :lim
    """)
    with db.engine.connect() as conn:
        rows = conn.execute(sql, {"lim": limit}).scalars().all()
    return [str(c).strip() for c in rows if c]


def set_hoga(
    codes: Optional[Iterable[str]] = None,
    max_workers: int = MAX_WORKERS,
    max_retries: int = MAX_RETRIES,
    retry_delay: float = RETRY_DELAY,
) -> dict:
    """
    대상 종목(기본 300개)의 10호가를 조회하고,
    1차 시도부터 매 차수 성공 건을 즉시 DB에 저장하면서 실패 건을 재시도합니다.
    """
    target_codes = (
        [str(c).strip() for c in codes if c and str(c).strip()]
        if codes is not None
        else get_kospi_codes(BATCH_SIZE)
    )
    if not target_codes:
        print(f"[{now_str()}] ⚠️ 수집할 대상 종목이 없습니다.")
        return {"total": 0, "saved": 0, "failed": []}

    token = get_token()
    pending = list(dict.fromkeys(target_codes))
    total_count = len(pending)
    total_saved = 0
    attempt = 0

    while pending and attempt < max_retries:
        attempt += 1
        print(f"\n🚀 [{attempt}차 시도] 대상 종목: {len(pending)}개")

        succeeded: list[dict] = []
        failed: list[str] = []

        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            future_to_code = {
                executor.submit(fetch_single_hoga, code, token): code
                for code in pending
            }

            idx = 0
            for future in as_completed(future_to_code):
                idx += 1
                code = future_to_code[future]
                try:
                    rec = future.result()
                    succeeded.append(rec)
                    print(f"  [{idx}/{len(pending)}] ✅ 수신 성공: {code}")
                except Exception as exc:
                    failed.append(code)
                    print(f"호가 조회 실패 [{code}]: {exc}")
                    print(f"  [{idx}/{len(pending)}] ❌ 수신 실패: {code}")

        if succeeded:
            print(f"\n💾 [{attempt}차] 성공 {len(succeeded)}건 DB 저장 중...")
            saved_cnt = save_hoga_records(succeeded)
            total_saved += saved_cnt
            print("🎉 저장 완료!")

        pending = failed
        if pending and attempt < max_retries:
            print(f"  ⚠️ {len(pending)}개 종목 재시도 대기 중...")
            time.sleep(retry_delay)

    if pending:
        print(f"\n⚠️ 최대 재시도({max_retries}차) 종료 후 미수신 {len(pending)}개 종목: {pending}")
    else:
        print("\n🎉 전체 호가 수집 및 저장 완료!")

    return {
        "total": total_count,
        "saved": total_saved,
        "failed": pending,
    }


def collect_batches(
    batch_size: int = BATCH_SIZE,
    batch_count: int = BATCH_COUNT,
    max_workers: int = MAX_WORKERS,
    max_retries: int = MAX_RETRIES,
    retry_delay: float = RETRY_DELAY,
):
    total_target = batch_size * batch_count
    all_codes = get_kospi_codes(total_target)
    print(
        f"[{now_str()}] 🔄 {batch_size}개씩 {batch_count}회 연속 수집 시작 "
        f"(목표 {len(all_codes)}종목, workers={max_workers}, delay={retry_delay}s)"
    )

    for idx in range(batch_count):
        start = idx * batch_size
        end = start + batch_size
        chunk = all_codes[start:end]
        if not chunk:
            print(f"[{now_str()}] ⏹ 대상 종목 소진으로 {idx}회차에서 중단")
            break

        t_batch = time.perf_counter()
        print(f"[{now_str()}] ▶ [{idx + 1}/{batch_count}] {len(chunk)}종목 수집 ({chunk[0]} ~ {chunk[-1]})")
        set_hoga(
            codes=chunk,
            max_workers=max_workers,
            max_retries=max_retries,
            retry_delay=retry_delay,
        )
        print(f"[{now_str()}] ✅ [{idx + 1}/{batch_count}] 완료 ({time.perf_counter() - t_batch:.2f}초)")


def print_raw_sample(conn, limit=15):
    sql = text("""
        SELECT
            a.code,
            b."종목명" AS name,
            a.offer1,
            a.bid1,
            a.offer_rem1,
            a.bid_rem1,
            a.bid_rem2,
            (COALESCE(a.offer_rem1, 0) + COALESCE(a.offer_rem2, 0) + COALESCE(a.offer_rem3, 0) + COALESCE(a.offer_rem4, 0) + COALESCE(a.offer_rem5, 0)) AS ask_rem_1_5,
            (COALESCE(a.bid_rem1, 0) + COALESCE(a.bid_rem2, 0) + COALESCE(a.bid_rem3, 0) + COALESCE(a.bid_rem4, 0) + COALESCE(a.bid_rem5, 0)) AS bid_rem_1_5,
            TO_CHAR(a.updated_at, 'HH24:MI:SS') AS updated_at
        FROM tb_hoga a
        LEFT JOIN tb_kospi b ON a.code = b."코드"
        ORDER BY a.bid_rem1 DESC NULLS LAST, a.code
        LIMIT :lim
    """)
    rows = conn.execute(sql, {"lim": limit}).mappings().all()
    print(f"[{now_str()}] 📋 현재 tb_hoga 저장 샘플 ({len(rows)}건)")
    print("-" * 102)
    print(f"{'코드':<8} {'종목명':<16} {'매도1호가':>10} {'매수1호가':>10} {'매수잔량1':>11} {'매수잔량2':>11} {'매도잔량1':>11} {'매수1~5':>11} {'갱신시각':<10}")
    print("-" * 102)
    for r in rows:
        code = str(r["code"])
        name = str(r["name"] or "-")[:14]
        offer1 = int(r["offer1"] or 0)
        bid1 = int(r["bid1"] or 0)
        bid_rem1 = int(r["bid_rem1"] or 0)
        bid_rem2 = int(r["bid_rem2"] or 0)
        offer_rem1 = int(r["offer_rem1"] or 0)
        bid_1_5 = int(r["bid_rem_1_5"] or 0)
        upd = str(r["updated_at"] or "-")
        print(f"{code:<8} {name:<16} {offer1:>10,} {bid1:>10,} {bid_rem1:>11,} {bid_rem2:>11,} {offer_rem1:>11,} {bid_1_5:>11,} {upd:<10}")
    print("-" * 102)


def build_filter_sql(mode: str, min_rem: int, ratio_1: float, ratio_2: float):
    buy_cond = """
        a.bid_rem1 > :min_rem AND
        (a.bid_rem1 / :ratio_1) > a.offer_rem1 AND
        (a.bid_rem1 / :ratio_1) > a.offer_rem2 AND
        (a.bid_rem1 / :ratio_1) > a.offer_rem3 AND
        (a.bid_rem1 / :ratio_1) > a.offer_rem4 AND
        (a.bid_rem1 / :ratio_1) > a.offer_rem5 AND
        (a.bid_rem2 / :ratio_2) > a.offer_rem1 AND
        (a.bid_rem2 / :ratio_2) > a.offer_rem2 AND
        (a.bid_rem2 / :ratio_2) > a.offer_rem3 AND
        (a.bid_rem2 / :ratio_2) > a.offer_rem4 AND
        (a.bid_rem2 / :ratio_2) > a.offer_rem5
    """

    sell_cond = """
        a.offer_rem1 > :min_rem AND
        (a.offer_rem1 / :ratio_1) > a.bid_rem1 AND
        (a.offer_rem1 / :ratio_1) > a.bid_rem2 AND
        (a.offer_rem1 / :ratio_1) > a.bid_rem3 AND
        (a.offer_rem1 / :ratio_1) > a.bid_rem4 AND
        (a.offer_rem1 / :ratio_1) > a.bid_rem5 AND
        (a.offer_rem2 / :ratio_2) > a.bid_rem1 AND
        (a.offer_rem2 / :ratio_2) > a.bid_rem2 AND
        (a.offer_rem2 / :ratio_2) > a.bid_rem3 AND
        (a.offer_rem2 / :ratio_2) > a.bid_rem4 AND
        (a.offer_rem2 / :ratio_2) > a.bid_rem5
    """

    if mode == "buy":
        where_clause = f"WHERE ({buy_cond})"
    elif mode == "sell":
        where_clause = f"WHERE ({sell_cond})"
    else:
        where_clause = f"WHERE NOT ({buy_cond}) AND NOT ({sell_cond})"

    all_rem_cols = [f"a.offer_rem{i}" for i in range(1, 11)] + [f"a.bid_rem{i}" for i in range(1, 11)]
    offer_rem_1_5 = " + ".join([f"COALESCE(a.offer_rem{i}, 0)" for i in range(1, 6)])
    bid_rem_1_5 = " + ".join([f"COALESCE(a.bid_rem{i}, 0)" for i in range(1, 6)])

    return f"""
        SELECT
            a.code,
            b."종목명" AS name,
            a.offer1,
            a.bid1,
            a.offer_rem1,
            a.bid_rem1,
            a.bid_rem2,
            ({offer_rem_1_5}) AS ask_rem_1_5,
            ({bid_rem_1_5}) AS bid_rem_1_5,
            GREATEST({', '.join(all_rem_cols)}) AS max_rem,
            TO_CHAR(a.updated_at, 'HH24:MI:SS') AS updated_at
        FROM tb_hoga a
        LEFT JOIN tb_kospi b ON a.code = b."코드"
        {where_clause}
        ORDER BY a.bid_rem1 DESC NULLS LAST, a.code
    """


def run_test(
    mode=MODE_FILTER,
    min_rem=MIN_REM,
    ratio_1=RATIO_1,
    ratio_2=RATIO_2,
    refresh_hoga=REFRESH_HOGA,
    batch_size=BATCH_SIZE,
    batch_count=BATCH_COUNT,
    max_workers=MAX_WORKERS,
    max_retries=MAX_RETRIES,
    retry_delay=RETRY_DELAY,
    show_raw_sample=SHOW_RAW_SAMPLE,
    top_n=TOP_N,
):
    t_start = time.perf_counter()
    print(f"[{now_str()}] ▶ 테스트 시작 | mode={mode}, min_rem>{min_rem}, ratio1={ratio_1}, ratio2={ratio_2}")

    if refresh_hoga:
        t_fetch = time.perf_counter()
        collect_batches(
            batch_size=batch_size,
            batch_count=batch_count,
            max_workers=max_workers,
            max_retries=max_retries,
            retry_delay=retry_delay,
        )
        print(f"[{now_str()}] ✅ 전체 연속 수집 완료 ({time.perf_counter() - t_fetch:.2f}초)")

    t_query = time.perf_counter()
    sql = text(build_filter_sql(mode, min_rem, ratio_1, ratio_2))
    params = {
        "min_rem": min_rem,
        "ratio_1": ratio_1,
        "ratio_2": ratio_2,
    }

    with db.engine.connect() as conn:
        total_hoga = conn.execute(text("SELECT COUNT(*) FROM tb_hoga")).scalar() or 0
        if show_raw_sample:
            print_raw_sample(conn, limit=min(total_hoga or 15, 15))
        rows = conn.execute(sql, params).mappings().all()

    q_elapsed = time.perf_counter() - t_query
    total_elapsed = time.perf_counter() - t_start

    print(f"[{now_str()}] 📊 필터 결과: {len(rows)} / {total_hoga} 종목 매칭 | 쿼리 {q_elapsed:.3f}초 | 총 {total_elapsed:.3f}초")
    print("-" * 92)
    print(f"{'코드':<8} {'종목명':<16} {'매도1호가':>10} {'매수1호가':>10} {'매수잔량1':>11} {'매도잔량1':>11} {'매수1~5':>11} {'갱신시각':<10}")
    print("-" * 92)

    for r in rows[:top_n]:
        code = str(r["code"])
        name = str(r["name"] or "-")[:14]
        offer1 = int(r["offer1"] or 0)
        bid1 = int(r["bid1"] or 0)
        bid_rem1 = int(r["bid_rem1"] or 0)
        offer_rem1 = int(r["offer_rem1"] or 0)
        bid_1_5 = int(r["bid_rem_1_5"] or 0)
        upd = str(r["updated_at"] or "-")
        print(f"{code:<8} {name:<16} {offer1:>10,} {bid1:>10,} {bid_rem1:>11,} {offer_rem1:>11,} {bid_1_5:>11,} {upd:<10}")

    if not rows:
        print("조건에 맞는 종목이 없습니다. MIN_REM이나 RATIO 값을 더 조정해 보세요.")
    print("-" * 92)


if __name__ == "__main__":
    run_test()
