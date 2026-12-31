from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
import json
from pathlib import Path
import time
from typing import Iterable, Optional
import threading

import requests
from sqlalchemy import text

from key import CONFIG
import db


# ============================================================
# 호가 수집 설정
# ============================================================
ACCOUNT_IDS = ("hantu001", "hantu002")
MAX_WORKERS = 3
MAX_RETRIES = 5
RETRY_DELAY = 1.5
REQUEST_TIMEOUT = 10.0

# 최초 1회 배분 결과를 영구 보관하는 테이블
ASSIGNMENT_TABLE = "tb_hoga_account_map"

REFRESH_HOGA = True
BATCH_SIZE = 300
BATCH_COUNT = 1

MODE_FILTER = "buy"
MIN_REM = 100
RATIO_1 = 3.0
RATIO_2 = 2.0
SHOW_RAW_SAMPLE = False
TOP_N = 20

HOGA_PATH = "/uapi/domestic-stock/v1/quotations/inquire-asking-price-exp-ccn"
TR_ID = "FHKST01010200"

_TOKEN_CACHE = {}

# 웹 호가 화면 접속자 기준 반복 수집 제어 (현재 Render 단일 인스턴스 기준)
_HOGA_SESSION_LOCK = threading.RLock()
_HOGA_CLIENTS = {}  # client_id -> 마지막 heartbeat 시각
_HOGA_STOP_EVENT = None
_HOGA_WORKER_THREAD = None
_HOGA_WATCHDOG_THREAD = None
_HOGA_CLIENT_TIMEOUT = 1800.0
_HOGA_EMPTY_SINCE = None
_HOGA_INITIAL_DONE = set()
_HOGA_INITIAL_COMPLETE = False
_HOGA_FIRST_DB_SAVED = False


def now_str() -> str:
    return datetime.now().strftime("%H:%M:%S.%f")[:-3]


def _to_int(val, default: int = 0) -> int:
    if val is None or val == "":
        return default
    try:
        return int(str(val).replace(",", "").strip())
    except (ValueError, TypeError):
        return default


def get_account_config(account_id: str) -> dict:
    if account_id not in CONFIG:
        raise KeyError(f"key.CONFIG에 계좌 설정이 없습니다: {account_id}")
    return CONFIG[account_id]


def _get_jwt_exp(token: str) -> Optional[float]:
    """JWT payload의 exp(Unix timestamp)를 읽는다. 서명 검증 용도가 아니다."""
    try:
        import base64

        payload_part = token.split(".")[1]
        payload_part += "=" * (-len(payload_part) % 4)
        payload = json.loads(base64.urlsafe_b64decode(payload_part).decode("utf-8"))
        exp = payload.get("exp")
        return float(exp) if exp is not None else None
    except (IndexError, ValueError, TypeError, UnicodeDecodeError, json.JSONDecodeError):
        return None


def get_token(account_id: str, stop_event=None) -> str:
    now = time.time()

    # 메모리 캐시도 JWT 내부 만료 시각을 기준으로 검사한다.
    cached = _TOKEN_CACHE.get(account_id)
    if cached:
        cached_exp = _get_jwt_exp(cached)
        if cached_exp is not None and now < cached_exp - 60:
            return cached
        _TOKEN_CACHE.pop(account_id, None)

    config = get_account_config(account_id)
    token_file = Path(f"token_{account_id}.json")
    if token_file.exists():
        try:
            saved = json.loads(token_file.read_text(encoding="utf-8"))
            saved_token = saved.get("access_token")
            jwt_exp = _get_jwt_exp(saved_token) if saved_token else None
            if saved_token and jwt_exp is not None and now < jwt_exp - 60:
                _TOKEN_CACHE[account_id] = saved_token
                return saved_token
        except (OSError, ValueError, TypeError):
            pass

    while True:
        if stop_event is not None and stop_event.is_set():
            raise RuntimeError(f"{account_id} 토큰 발급 재시도 중지 요청")
        try:
            response = requests.post(
                config["URL"].rstrip("/") + "/oauth2/tokenP",
                json={
                    "grant_type": "client_credentials",
                    "appkey": config["APP_KEY"],
                    "appsecret": config["APP_SECRET"],
                },
                timeout=30,
            )
            response.raise_for_status()
            break
        except requests.exceptions.HTTPError as exc:
            status_code = exc.response.status_code if exc.response is not None else None
            if status_code != 403:
                raise
            print(f"[{now_str()}] [{account_id}] 토큰 발급 403 오류: 10초 후 재시도", flush=True)
            if stop_event is not None:
                if stop_event.wait(10):
                    raise RuntimeError(f"{account_id} 토큰 발급 재시도 중지 요청")
            else:
                time.sleep(10)

    data = response.json()
    token = data["access_token"]
    jwt_exp = _get_jwt_exp(token)
    if jwt_exp is None:
        raise RuntimeError(f"{account_id} 발급 토큰의 JWT 만료 시각(exp)을 확인할 수 없습니다.")

    token_file.write_text(
        json.dumps(
            {"access_token": token, "expires_at": jwt_exp},
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    _TOKEN_CACHE[account_id] = token
    print(f"[{account_id}] 토큰 발급 완료")
    return token


def fetch_single_hoga(code: str, token: str, account_id: str) -> dict:
    """계좌별 인증정보로 단일 종목 10호가 조회"""
    config = get_account_config(account_id)
    url = config["URL"].rstrip("/") + HOGA_PATH
    headers = {
        "content-type": "application/json; charset=utf-8",
        "authorization": f"Bearer {token}",
        "appkey": config["APP_KEY"],
        "appsecret": config["APP_SECRET"],
        "tr_id": TR_ID,
        "custtype": "P",
    }
    params = {
        "FID_COND_MRKT_DIV_CODE": "J",
        "FID_INPUT_ISCD": code,
    }

    response = requests.get(url, headers=headers, params=params, timeout=REQUEST_TIMEOUT)
    response.raise_for_status()
    payload = response.json()

    if payload.get("rt_cd") not in (None, "0"):
        raise RuntimeError(
            f"KIS API 오류 [{code}]: {payload.get('msg1', 'unknown error')}"
        )

    output = payload.get("output1") or {}
    if not output:
        raise ValueError(f"빈 output1 응답 [{code}]")

    record = {"code": code, "updated_at": datetime.now()}
    for level in range(1, 11):
        record[f"offer{level}"] = _to_int(output.get(f"askp{level}"))
        record[f"bid{level}"] = _to_int(output.get(f"bidp{level}"))
        record[f"offer_rem{level}"] = _to_int(output.get(f"askp_rsqn{level}"))
        record[f"bid_rem{level}"] = _to_int(output.get(f"bidp_rsqn{level}"))
    return record


def save_hoga_records(records: list[dict]) -> int:
    """각 차수의 성공 건을 tb_hoga에 즉시 Upsert 저장"""
    if not records:
        return 0

    cols = ["code"]
    for level in range(1, 11):
        cols.extend([
            f"offer{level}", f"bid{level}",
            f"offer_rem{level}", f"bid_rem{level}",
        ])
    cols.append("updated_at")

    col_list_sql = ", ".join(cols)
    param_list_sql = ", ".join(f":{col}" for col in cols)
    update_sql = ", ".join(
        f"{col} = EXCLUDED.{col}" for col in cols if col != "code"
    )

    sql = text(f"""
        INSERT INTO tb_hoga ({col_list_sql})
        VALUES ({param_list_sql})
        ON CONFLICT (code) DO UPDATE SET
            {update_sql}
    """)
    with db.engine.begin() as conn:
        conn.execute(sql, records)
    return len(records)


def get_all_kospi_codes() -> list[str]:
    """tb_kospi의 전체 종목코드를 중복 없이 조회(LIMIT 없음)"""
    sql = text("""
        SELECT DISTINCT BTRIM("코드"::text) AS code
        FROM tb_kospi
        WHERE "코드" IS NOT NULL
          AND BTRIM("코드"::text) <> ''
        ORDER BY code
    """)
    with db.engine.connect() as conn:
        rows = conn.execute(sql).scalars().all()
    return [str(code).strip() for code in rows if code]


def initialize_account_assignments() -> dict[str, list[str]]:
    """
    최초 실행 시 전체 종목을 두 계좌에 절반씩 배정한다.
    배정 테이블에 데이터가 생긴 뒤에는 tb_kospi를 다시 분할하지 않는다.
    """
    with db.engine.begin() as conn:
        conn.execute(text(f"""
            CREATE TABLE IF NOT EXISTS {ASSIGNMENT_TABLE} (
                code VARCHAR(20) PRIMARY KEY,
                account_id VARCHAR(32) NOT NULL,
                assigned_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
        """))

        existing = conn.execute(
            text(f"SELECT COUNT(*) FROM {ASSIGNMENT_TABLE}")
        ).scalar() or 0

        if existing == 0:
            codes = get_all_kospi_codes()
            account_count = len(ACCOUNT_IDS)
            assignments = []
            for index, code in enumerate(codes):
                account_id = ACCOUNT_IDS[min(index * account_count // max(len(codes), 1), account_count - 1)]
                assignments.append({"code": code, "account_id": account_id})

            if assignments:
                conn.execute(
                    text(f"""
                        INSERT INTO {ASSIGNMENT_TABLE} (code, account_id)
                        VALUES (:code, :account_id)
                        ON CONFLICT (code) DO NOTHING
                    """),
                    assignments,
                )
            print(
                f"[{now_str()}] 최초 종목 배분 완료: "
                f"{len(codes)}종목"
            )

        # 현재 설정된 계좌 수에 맞춰 기존 배분도 다시 균등하게 나눈다.
        # 이전에 한 계좌로 통합했더라도 두 계좌를 다시 사용하면 양쪽에 재배분한다.
        assigned_codes = conn.execute(
            text(f"SELECT code FROM {ASSIGNMENT_TABLE} ORDER BY code")
        ).scalars().all()
        if assigned_codes:
            account_count = len(ACCOUNT_IDS)
            reassigned = []
            total_codes = len(assigned_codes)
            for index, code in enumerate(assigned_codes):
                account_index = min(index * account_count // total_codes, account_count - 1)
                reassigned.append({"code": code, "account_id": ACCOUNT_IDS[account_index]})
            conn.execute(
                text(f"UPDATE {ASSIGNMENT_TABLE} SET account_id = :account_id WHERE code = :code"),
                reassigned,
            )

    result = {}
    with db.engine.connect() as conn:
        for account_id in ACCOUNT_IDS:
            rows = conn.execute(
                text(f"""
                    SELECT code
                    FROM {ASSIGNMENT_TABLE}
                    WHERE account_id = :account_id
                    ORDER BY code
                """),
                {"account_id": account_id},
            ).scalars().all()
            result[account_id] = [str(code).strip() for code in rows]

    return result


def set_hoga(
    codes: Optional[Iterable[str]] = None,
    account_id: str = "hantu001",
    max_workers: int = MAX_WORKERS,
    max_retries: int = MAX_RETRIES,
    retry_delay: float = RETRY_DELAY,
    stop_event=None,
) -> dict:
    """담당 종목 조회. 성공 건은 매 차수 즉시 저장하고 실패 건만 재시도."""
    target_codes = (
        [str(code).strip() for code in codes if code and str(code).strip()]
        if codes is not None
        else get_all_kospi_codes()
    )
    target_codes = list(dict.fromkeys(target_codes))
    if not target_codes:
        print(f"[{now_str()}] [{account_id}] 담당 종목 없음")
        return {"total": 0, "saved": 0, "failed": []}

    token = get_token(account_id, stop_event=stop_event)
    pending = list(target_codes)
    total_saved = 0

    for attempt in range(1, max_retries + 1):
        if stop_event is not None and stop_event.is_set():
            break
        if not pending:
            break

        print(
            f"[{now_str()}] [{account_id}] [{attempt}차] "
            f"대상 {len(pending)}종목, workers={max_workers}"
        )
        succeeded = []
        failed = []

        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            future_to_code = {
                executor.submit(fetch_single_hoga, code, token, account_id): code
                for code in pending
            }
            completed = 0
            for future in as_completed(future_to_code):
                if stop_event is not None and stop_event.is_set():
                    for pending_future in future_to_code:
                        pending_future.cancel()
                    break
                completed += 1
                code = future_to_code[future]
                try:
                    succeeded.append(future.result())
                except Exception as exc:
                    failed.append(code)
                    print(f"[{account_id}] 조회 실패 [{code}]: {exc}")

                if completed % 25 == 0 or completed == len(future_to_code):
                    print(
                        f"[{account_id}] 진행 {completed}/{len(future_to_code)} "
                        f"(성공 {len(succeeded)}, 실패 {len(failed)})"
                    )

        # 해당 차수 성공 건을 먼저 저장하고, 실패 건만 다음 차수로 넘긴다.
        if succeeded:
            saved = save_hoga_records(succeeded)
            total_saved += saved
            if saved > 0:
                global _HOGA_FIRST_DB_SAVED
                with _HOGA_SESSION_LOCK:
                    _HOGA_FIRST_DB_SAVED = True
            print(f"[{account_id}] [{attempt}차] DB 저장 {saved}건", flush=True)

        pending = failed
        if pending and attempt < max_retries:
            if stop_event is not None and stop_event.is_set():
                break
            print(
                f"[{account_id}] 실패 {len(pending)}건만 "
                f"{attempt + 1}차 재시도"
            )
            if stop_event is not None:
                if stop_event.wait(retry_delay):
                    break
            else:
                time.sleep(retry_delay)

    if pending:
        print(
            f"[{account_id}] 최대 재시도 후 미수신 "
            f"{len(pending)}건: {pending}"
        )

    return {
        "total": len(target_codes),
        "saved": total_saved,
        "failed": pending,
    }


def collect_account_forever(account_id: str, codes: list[str], stop_event=None) -> None:
    """고정 배정된 종목만 반복 수집한다."""
    if not codes:
        print(f"[{account_id}] 배정 종목이 없어 작업을 시작하지 않습니다.")
        return

    print(
        f"[{now_str()}] [{account_id}] 반복 수집 시작: "
        f"{len(codes)}종목, workers={MAX_WORKERS}"
    )

    cycle = 0
    while stop_event is None or not stop_event.is_set():
        cycle += 1
        started = time.perf_counter()
        result = set_hoga(
            codes=codes,
            account_id=account_id,
            max_workers=MAX_WORKERS,
            max_retries=MAX_RETRIES,
            retry_delay=RETRY_DELAY,
            stop_event=stop_event,
        )
        elapsed = time.perf_counter() - started
        print(
            f"[{now_str()}] [{account_id}] "
            f"{cycle}회차 완료 | 대상 {result['total']} | "
            f"저장 {result['saved']} | 미수신 {len(result['failed'])} | "
            f"{elapsed:.2f}초"
        )
        if cycle == 1:
            global _HOGA_INITIAL_COMPLETE
            with _HOGA_SESSION_LOCK:
                _HOGA_INITIAL_DONE.add(account_id)
                if all(account in _HOGA_INITIAL_DONE for account in ACCOUNT_IDS):
                    _HOGA_INITIAL_COMPLETE = True
                    print(f"[{now_str()}] [호가] 최초 전체 수집 완료", flush=True)


def run_continuous_hoga(stop_event=None) -> None:
    """최초 1회 배분 후 두 계좌가 각자 담당 종목을 반복 수집."""
    print(f"[{now_str()}] [호가] run_continuous_hoga 진입", flush=True)
    assignments = initialize_account_assignments()

    print("=" * 72)
    print("계좌별 고정 종목 호가 반복 수집")
    for account_id in ACCOUNT_IDS:
        print(f"{account_id}: {len(assignments[account_id])}종목")
    print(f"계좌별 병렬 수: {MAX_WORKERS} / 전체 최대 {MAX_WORKERS * len(ACCOUNT_IDS)}")
    print("=" * 72)

    with ThreadPoolExecutor(max_workers=len(ACCOUNT_IDS)) as executor:
        futures = [
            executor.submit(collect_account_forever, account_id, assignments[account_id], stop_event)
            for account_id in ACCOUNT_IDS
        ]
        for future in as_completed(futures):
            try:
                future.result()
            except Exception as exc:
                print(f"계좌 수집 작업 중단: {exc}")


def _hoga_watchdog() -> None:
    """마지막 접속자 이탈 후 30분 동안 재접속이 없을 때 수집을 중지."""
    global _HOGA_STOP_EVENT, _HOGA_EMPTY_SINCE
    while True:
        time.sleep(5)
        with _HOGA_SESSION_LOCK:
            now = time.monotonic()
            stale = [cid for cid, seen in _HOGA_CLIENTS.items() if now - seen > _HOGA_CLIENT_TIMEOUT]
            for cid in stale:
                _HOGA_CLIENTS.pop(cid, None)
            if _HOGA_CLIENTS:
                _HOGA_EMPTY_SINCE = None
            elif _HOGA_STOP_EVENT is not None:
                if _HOGA_EMPTY_SINCE is None:
                    _HOGA_EMPTY_SINCE = now
                    print("[호가] 접속자 없음: 30분 유예 시작", flush=True)
                elif now - _HOGA_EMPTY_SINCE >= 1800:
                    print("[호가] 30분간 접속자 없음: 반복 수집 중지 요청", flush=True)
                    _HOGA_STOP_EVENT.set()
                    _HOGA_EMPTY_SINCE = None

def _run_hoga_session(event) -> None:
    """이전 수집 스레드가 완전히 끝난 뒤 재접속자가 있으면 새 세션을 시작."""
    global _HOGA_STOP_EVENT, _HOGA_WORKER_THREAD
    print(f"[{now_str()}] [호가] 수집 워커 스레드 진입", flush=True)
    try:
        run_continuous_hoga(event)
    finally:
        with _HOGA_SESSION_LOCK:
            if _HOGA_STOP_EVENT is event:
                _HOGA_STOP_EVENT = None
                _HOGA_WORKER_THREAD = None
                if _HOGA_CLIENTS:
                    next_event = threading.Event()
                    _HOGA_STOP_EVENT = next_event
                    _HOGA_WORKER_THREAD = threading.Thread(
                        target=_run_hoga_session, args=(next_event,), daemon=True, name="hoga-collector"
                    )
                    _HOGA_WORKER_THREAD.start()
                    print("[호가] 재접속자 확인: 반복 수집 재시작")

def start_hoga_client(client_id: str) -> dict:
    """첫 화면 접속이면 호가 데이터 초기화 후 수집 시작. 추가 접속은 유지."""
    global _HOGA_STOP_EVENT, _HOGA_WORKER_THREAD, _HOGA_WATCHDOG_THREAD, _HOGA_EMPTY_SINCE
    global _HOGA_INITIAL_DONE, _HOGA_INITIAL_COMPLETE, _HOGA_FIRST_DB_SAVED
    client_id = str(client_id or "").strip()
    print(f"[{now_str()}] [호가] start_hoga_client 호출 | client_id={client_id!r}", flush=True)
    if not client_id or len(client_id) > 128:
        raise ValueError("유효하지 않은 client_id입니다.")
    with _HOGA_SESSION_LOCK:
        if _HOGA_WATCHDOG_THREAD is None or not _HOGA_WATCHDOG_THREAD.is_alive():
            _HOGA_WATCHDOG_THREAD = threading.Thread(target=_hoga_watchdog, daemon=True, name="hoga-watchdog")
            _HOGA_WATCHDOG_THREAD.start()
        now = time.monotonic()
        _HOGA_CLIENTS[client_id] = now
        _HOGA_EMPTY_SINCE = None
        new_session = False
        if _HOGA_STOP_EVENT is None and (_HOGA_WORKER_THREAD is None or not _HOGA_WORKER_THREAD.is_alive()):
            new_session = True
            _HOGA_INITIAL_DONE = set()
            _HOGA_INITIAL_COMPLETE = False
            _HOGA_FIRST_DB_SAVED = False
            # 새 수집 세션의 첫 접속에서만 tb_hoga 행을 비운다. 배분 테이블은 유지한다.
            db.delete_tb_hoga()
            _HOGA_STOP_EVENT = threading.Event()
            event = _HOGA_STOP_EVENT
            _HOGA_WORKER_THREAD = threading.Thread(
                target=_run_hoga_session, args=(event,), daemon=True, name="hoga-collector"
            )
            _HOGA_WORKER_THREAD.start()
            print("[호가] 첫 접속: DB 초기화 및 반복 수집 시작", flush=True)
        return {"success": True, "clients": len(_HOGA_CLIENTS), "new_session": new_session}

def hoga_session_status() -> dict:
    with _HOGA_SESSION_LOCK:
        return {
            "success": True,
            "clients": len(_HOGA_CLIENTS),
            "initial_complete": _HOGA_INITIAL_COMPLETE,
            "first_db_saved": _HOGA_FIRST_DB_SAVED,
        }

def heartbeat_hoga_client(client_id: str) -> dict:
    client_id = str(client_id or "").strip()
    with _HOGA_SESSION_LOCK:
        if client_id not in _HOGA_CLIENTS:
            return start_hoga_client(client_id)
        _HOGA_CLIENTS[client_id] = time.monotonic()
        return {"success": True, "clients": len(_HOGA_CLIENTS)}

def release_hoga_client(client_id: str) -> dict:
    global _HOGA_EMPTY_SINCE
    client_id = str(client_id or "").strip()
    with _HOGA_SESSION_LOCK:
        _HOGA_CLIENTS.pop(client_id, None)
        if not _HOGA_CLIENTS and _HOGA_STOP_EVENT is not None and _HOGA_EMPTY_SINCE is None:
            _HOGA_EMPTY_SINCE = time.monotonic()
            print("[호가] 마지막 접속자 이탈: 30분 유예 시작", flush=True)
        return {"success": True, "clients": len(_HOGA_CLIENTS), "grace_period_seconds": 1800}


def collect_batches(
    batch_size: int = 300,
    batch_count: int = 1,
    max_workers: int = MAX_WORKERS,
    max_retries: int = MAX_RETRIES,
    retry_delay: float = RETRY_DELAY,
):
    """기존 일회성 테스트용 배치 수집 함수."""
    all_codes = get_all_kospi_codes()[:batch_size * batch_count]
    for idx in range(batch_count):
        chunk = all_codes[idx * batch_size:(idx + 1) * batch_size]
        if not chunk:
            break
        set_hoga(
            codes=chunk,
            account_id="hantu001",
            max_workers=max_workers,
            max_retries=max_retries,
            retry_delay=retry_delay,
        )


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
    run_continuous_hoga()
