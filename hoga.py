from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from zoneinfo import ZoneInfo
import json
import os
from pathlib import Path
import time
from typing import Iterable, Optional
import threading

import requests
from sqlalchemy import text
from fastapi import FastAPI

from key import CONFIG
import db




# ============================================================
# 호가 수집 설정
# ============================================================
ACCOUNT_ID = "hantu001"
SERVER_ID = int(os.getenv("SERVER_ID", "0"))
HOGA_MAIN_SERVER = os.getenv("HOGA_MAIN_SERVER", "false").strip().lower() == "true"
TOTAL_SERVERS = 5
MAX_WORKERS = 20
MAX_RETRIES = 5
RETRY_DELAY = 1.5
REQUEST_TIMEOUT = 10.0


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
_TOKEN_TABLE_READY = False
_TOKEN_TABLE_LOCK = threading.Lock()

# 웹 호가 화면 접속자 기준 전체 Render 수집 서버 제어
_HOGA_SESSION_LOCK = threading.RLock()
_HOGA_CLIENTS = {}  # client_id -> 마지막 heartbeat 시각
_HOGA_STOP_EVENT = None
_HOGA_WORKER_THREAD = None
_HOGA_WATCHDOG_THREAD = None
_HOGA_CLIENT_TIMEOUT = 60.0
_HOGA_EMPTY_SINCE = None
_HOGA_INITIAL_DONE = set()
_HOGA_INITIAL_COMPLETE = False
_HOGA_FIRST_DB_SAVED = False
_HOGA_MAIN_SESSION_ACTIVE = False
_HOGA_MAIN_SESSION_READY = True

# Neon 메인 서버가 보조 Render 계정의 5개 Workspace를 각각 별도 API 키로 제어한다.
RENDER_API_BASE = "https://api.render.com/v1"


def _ensure_hoga_control_table() -> None:
    """메인 서버와 보조 수집 서버가 공유하는 수집 활성 상태 테이블을 보장한다."""
    with db.engine.begin() as conn:
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS tb_hoga_control (
                control_key TEXT PRIMARY KEY,
                enabled BOOLEAN NOT NULL DEFAULT FALSE,
                updated_at TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT NOW()
            )
        """))
        conn.execute(text("""
            INSERT INTO tb_hoga_control (control_key, enabled)
            VALUES ('collector', FALSE)
            ON CONFLICT (control_key) DO NOTHING
        """))


def _set_shared_collection_enabled(enabled: bool) -> None:
    """전체 Render 수집 서버가 참조하는 수집 허용 상태를 변경한다."""
    _ensure_hoga_control_table()
    with db.engine.begin() as conn:
        conn.execute(
            text("""
                UPDATE tb_hoga_control
                SET enabled = :enabled, updated_at = NOW()
                WHERE control_key = 'collector'
            """),
            {"enabled": bool(enabled)},
        )
    print(f"[호가] 공유 수집 상태 변경: {'ON' if enabled else 'OFF'}", flush=True)


def _is_shared_collection_enabled() -> bool:
    """보조 서버 시작 시 메인 서버가 수집을 허용한 상태인지 확인한다."""
    _ensure_hoga_control_table()
    with db.engine.connect() as conn:
        value = conn.execute(
            text("SELECT enabled FROM tb_hoga_control WHERE control_key = 'collector'")
        ).scalar_one_or_none()
    return bool(value)


def _find_render_era_services(headers: dict) -> list[dict]:
    """API 키가 접근 가능한 별도 Render 계정의 모든 Workspace에서 era 서비스를 찾는다."""
    url = f"{RENDER_API_BASE}/services"
    cursor = None
    found = []
    seen_ids = set()

    while True:
        params = {"name": "era", "limit": 100, "includePreviews": "false"}
        if cursor:
            params["cursor"] = cursor

        response = requests.get(url, headers=headers, params=params, timeout=20)
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, list):
            raise ValueError("Render 서비스 목록 응답이 배열 형식이 아닙니다.")

        for item in payload:
            if not isinstance(item, dict):
                continue
            service = item.get("service")
            if not isinstance(service, dict):
                continue
            service_id = service.get("id")
            if str(service.get("name", "")).strip() == "era" and service_id and service_id not in seen_ids:
                found.append(service)
                seen_ids.add(service_id)

        # Render 페이지네이션 cursor는 각 항목의 service 바깥에 있는 형제 필드다.
        next_cursor = payload[-1].get("cursor") if payload else None
        if not next_cursor or not payload:
            break
        cursor = next_cursor

    return found


def _control_render_collectors(action: str) -> bool:
    """Workspace별 API 키로 보조 Render 계정의 era 서비스 5개를 제어한다."""
    if not HOGA_MAIN_SERVER:
        return False
    if action != "resume":
        raise ValueError(f"지원하지 않는 Render 서비스 동작: {action}")

    # 각 API 키는 해당 Workspace의 서비스만 조회·제어할 수 있다.
    workspace_services = []
    all_services_found = True

    for server_id in range(1, TOTAL_SERVERS + 1):
        env_name = f"ERA{server_id:02d}_RENDER_API_KEY"
        api_key = os.getenv(env_name, "").strip()
        if not api_key:
            print(f"[호가] {env_name} 환경변수가 없습니다.", flush=True)
            all_services_found = False
            continue

        headers = {
            "Authorization": f"Bearer {api_key}",
            "Accept": "application/json",
        }
        try:
            services = _find_render_era_services(headers)
        except requests.RequestException as exc:
            print(
                f"[호가] 보조 서버 {server_id} Render 서비스 목록 조회 실패: {exc}",
                flush=True,
            )
            all_services_found = False
            continue
        except (ValueError, TypeError, KeyError) as exc:
            print(
                f"[호가] 보조 서버 {server_id} Render 서비스 목록 응답 오류: {exc}",
                flush=True,
            )
            all_services_found = False
            continue

        if len(services) != 1:
            print(
                f"[호가] 보조 서버 {server_id}: 서비스명 'era'가 "
                f"{len(services)}개 조회됨 (기대값 1개).",
                flush=True,
            )
            all_services_found = False
            continue

        workspace_services.append((server_id, services[0], headers))

    # 재개는 5개 Workspace의 서비스가 모두 확인된 경우에만 실행한다.
    if action == "resume" and not all_services_found:
        return False

    if not workspace_services:
        print("[호가] 제어할 보조 Render 서비스 'era'가 없습니다.", flush=True)
        return False

    all_requests_succeeded = True
    for server_id, service, headers in workspace_services:
        service_id = service["id"]
        owner_id = service.get("ownerId") or service.get("owner_id") or "workspace 미확인"
        try:
            response = requests.post(
                f"{RENDER_API_BASE}/services/{service_id}/{action}",
                headers=headers,
                timeout=20,
            )
            if response.status_code in (200, 202, 409):
                print(
                    f"[호가] 보조 서버 {server_id} 서비스 era "
                    f"(Workspace {owner_id}) {action} 응답 "
                    f"({response.status_code})",
                    flush=True,
                )
            elif (
                action == "resume"
                and response.status_code == 400
                and "only services suspended by a user can be resumed"
                in (response.text or "").lower()
            ):
                # Render의 resume API는 사용자가 직접 suspend한 서비스에만 적용된다.
                # 이미 Live 상태인 서비스는 이 400을 반환하므로 재개 완료 상태로 취급한다.
                print(
                    f"[호가] 보조 서버 {server_id} 서비스 era "
                    f"(Workspace {owner_id}) 이미 실행 가능한 상태: resume 생략",
                    flush=True,
                )
            else:
                all_requests_succeeded = False
                detail = (response.text or "")[:300]
                print(
                    f"[호가] 보조 서버 {server_id} 서비스 era {action} 실패 "
                    f"({response.status_code}): {detail}",
                    flush=True,
                )
        except requests.RequestException as exc:
            all_requests_succeeded = False
            print(
                f"[호가] 보조 서버 {server_id} 서비스 era {action} API 오류: {exc}",
                flush=True,
            )

    return all_services_found and all_requests_succeeded


def _clear_hoga_table_once() -> int:
    """새 메인 화면 세션 시작 시 기존 호가 데이터를 한 번 비운다."""
    with db.engine.begin() as conn:
        result = conn.execute(text("DELETE FROM tb_hoga"))
    deleted = max(0, result.rowcount or 0)
    print(f"[{now_str()}] [호가] 최초 접속: tb_hoga 전체 DELETE 완료 ({deleted}건)", flush=True)
    return deleted


def _start_render_collection_session() -> None:
    """DB 초기화와 토큰 준비가 끝난 뒤에만 보조 서버 수집을 허용한다."""
    global _HOGA_MAIN_SESSION_READY
    try:
        _HOGA_MAIN_SESSION_READY = False
        _set_shared_collection_enabled(False)
        _clear_hoga_table_once()
        get_token(ACCOUNT_ID)
        _set_shared_collection_enabled(True)
        _HOGA_MAIN_SESSION_READY = True
        print("[호가] DB 초기화 완료: 화면 조회 허용 및 공유 수집 상태 ON", flush=True)
    except Exception as exc:
        _set_shared_collection_enabled(False)
        print(f"[호가] Render 수집 시작 준비 실패: {exc}", flush=True)


def _stop_render_collection_session() -> None:
    """공유 수집 상태만 OFF로 바꾸어 보조 서버의 수집 worker를 중지한다.

    Render Web Service 자체는 계속 실행 상태로 유지한다.
    """
    _set_shared_collection_enabled(False)


def _start_render_collectors_control(action: str) -> None:
    """Render API 호출이 웹 요청이나 수집 워커를 막지 않도록 별도 스레드에서 실행."""
    target = _start_render_collection_session if action == "start" else _stop_render_collection_session
    threading.Thread(target=target, daemon=True, name=f"render-collectors-{action}").start()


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


def _ensure_shared_token_table() -> None:
    """모든 Render 수집 서버가 함께 사용하는 토큰 저장 테이블을 보장한다."""
    global _TOKEN_TABLE_READY
    if _TOKEN_TABLE_READY:
        return
    with _TOKEN_TABLE_LOCK:
        if _TOKEN_TABLE_READY:
            return
        with db.engine.begin() as conn:
            conn.execute(text("""
                CREATE TABLE IF NOT EXISTS tb_api_token (
                    account_id TEXT PRIMARY KEY,
                    access_token TEXT NOT NULL,
                    expires_at BIGINT NOT NULL,
                    updated_at TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT NOW()
                )
            """))
        _TOKEN_TABLE_READY = True


def _read_shared_token(account_id: str):
    with db.engine.connect() as conn:
        row = conn.execute(
            text("""
                SELECT access_token, expires_at
                FROM tb_api_token
                WHERE account_id = :account_id
            """),
            {"account_id": account_id},
        ).mappings().first()
    if row and row["access_token"] and time.time() < int(row["expires_at"]) - 120:
        return row["access_token"]
    return None


def get_token(account_id: str, stop_event=None) -> str:
    """Neon 메인 서버가 토큰을 발급하고 Render 보조 서버는 공유 토큰만 사용한다."""
    _ensure_shared_token_table()

    # 매 수집 회차마다 DB를 확인해 1번 서버가 갱신한 토큰을 다른 서버도 반영한다.
    shared_token = _read_shared_token(account_id)
    if shared_token:
        _TOKEN_CACHE[account_id] = shared_token
        return shared_token

    # 보조 서버는 절대로 한국투자증권 토큰 발급 API를 호출하지 않는다.
    if os.getenv("RENDER", "").strip().lower() == "true":
        print(f"[{now_str()}] [{account_id}] 메인 서버의 공유 토큰 대기", flush=True)
        while True:
            if stop_event is not None and stop_event.is_set():
                raise RuntimeError(f"{account_id} 공유 토큰 대기 중지 요청")
            shared_token = _read_shared_token(account_id)
            if shared_token:
                _TOKEN_CACHE[account_id] = shared_token
                return shared_token
            if stop_event is not None:
                if stop_event.wait(3):
                    raise RuntimeError(f"{account_id} 공유 토큰 대기 중지 요청")
            else:
                time.sleep(3)

    config = get_account_config(account_id)
    _ensure_shared_token_table()

    # PostgreSQL advisory lock으로 1번 서버 내 중복 발급도 방지한다.
    with db.engine.begin() as conn:
        conn.execute(
            text("SELECT pg_advisory_xact_lock(hashtext(:lock_key))"),
            {"lock_key": f"kis_access_token:{account_id}"},
        )
        row = conn.execute(
            text("""
                SELECT access_token, expires_at
                FROM tb_api_token
                WHERE account_id = :account_id
            """),
            {"account_id": account_id},
        ).mappings().first()
        if row and row["access_token"] and time.time() < int(row["expires_at"]) - 120:
            token = row["access_token"]
        else:
            while True:
                if stop_event is not None and stop_event.is_set():
                    raise RuntimeError(f"{account_id} 토큰 발급 중지 요청")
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
            expires_at = int(time.time()) + int(data.get("expires_in", 86400))
            conn.execute(
                text("""
                    INSERT INTO tb_api_token (account_id, access_token, expires_at, updated_at)
                    VALUES (:account_id, :access_token, :expires_at, NOW())
                    ON CONFLICT (account_id) DO UPDATE SET
                        access_token = EXCLUDED.access_token,
                        expires_at = EXCLUDED.expires_at,
                        updated_at = NOW()
                """),
                {
                    "account_id": account_id,
                    "access_token": token,
                    "expires_at": expires_at,
                },
            )
            print(f"[{now_str()}] [{account_id}] 공유 토큰 발급 및 PostgreSQL 저장 완료", flush=True)

    _TOKEN_CACHE[account_id] = token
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

    record = {"code": code, "updated_at": datetime.now(ZoneInfo("Asia/Seoul")).replace(tzinfo=None)}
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


def initialize_account_assignments() -> list[str]:
    """PC는 전체 종목, Render는 SERVER_ID에 해당하는 종목 구간을 반환한다."""
    all_codes = get_all_kospi_codes()

    # Render 환경에서만 서버별로 분할한다. 로컬 PC는 항상 전체 종목을 수집한다.
    is_render = os.getenv("RENDER", "").strip().lower() == "true"
    if not is_render:
        print(
            f"[호가] 실행 환경: PC | 전체 {len(all_codes)}종목 수집",
            flush=True,
        )
        return all_codes

    if not 1 <= SERVER_ID <= TOTAL_SERVERS:
        raise ValueError(
            f"SERVER_ID는 1~{TOTAL_SERVERS} 범위여야 합니다: {SERVER_ID}"
        )

    # 정렬된 종목 목록을 서버별로 균등한 연속 구간으로 분할한다.
    base_size, remainder = divmod(len(all_codes), TOTAL_SERVERS)
    start = (SERVER_ID - 1) * base_size + min(SERVER_ID - 1, remainder)
    size = base_size + (1 if SERVER_ID <= remainder else 0)
    assigned_codes = all_codes[start:start + size]

    print(
        f"[호가] 실행 환경: Render | 서버 {SERVER_ID}/{TOTAL_SERVERS} 담당 종목 "
        f"{len(assigned_codes)}개 (전체 {len(all_codes)}개, "
        f"목록 순번 {start + 1}~{start + len(assigned_codes)})",
        flush=True,
    )
    return assigned_codes


def set_hoga(
    codes: Optional[Iterable[str]] = None,
    account_id: str = ACCOUNT_ID,
    max_workers: int = MAX_WORKERS,
    max_retries: int = MAX_RETRIES,
    retry_delay: float = RETRY_DELAY,
    stop_event=None,
    progress_start: int = 1,
    global_total: Optional[int] = None,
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
                    assigned_end = progress_start + len(target_codes) - 1
                    global_range = (
                        f"전체 순번 {progress_start}~{assigned_end}/{global_total}"
                        if global_total is not None
                        else f"전체 순번 {progress_start}~{assigned_end}"
                    )
                    print(
                        f"[{account_id}] 진행 {completed}/{len(future_to_code)} "
                        f"({global_range}, 성공 {len(succeeded)}, 실패 {len(failed)})",
                        flush=True,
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

    all_codes = get_all_kospi_codes()
    global_total = len(all_codes)
    try:
        progress_start = all_codes.index(codes[0]) + 1
    except ValueError:
        progress_start = 1
    assigned_end = progress_start + len(codes) - 1
    print(
        f"[{account_id}] 담당 구간: 전체 순번 {progress_start}~{assigned_end}/{global_total}",
        flush=True,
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
            progress_start=progress_start,
            global_total=global_total,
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
                _HOGA_INITIAL_COMPLETE = True
                print(f"[{now_str()}] [호가] 최초 전체 수집 완료", flush=True)


def run_continuous_hoga(stop_event=None) -> None:
    """한투1 단일 계좌로 서버별 담당 종목을 10개 병렬 수집한다."""
    print(f"[{now_str()}] [호가] run_continuous_hoga 진입", flush=True)
    codes = initialize_account_assignments()

    print("=" * 72)
    print("한투1 단일 계좌 호가 반복 수집")
    if os.getenv("RENDER", "").strip().lower() == "true":
        print(f"실행 환경: Render | 서버: {SERVER_ID}/{TOTAL_SERVERS}")
    else:
        print("실행 환경: PC | 전체 종목 수집")
    print(f"{ACCOUNT_ID}: 담당 {len(codes)}종목")
    print(f"병렬 수: {MAX_WORKERS} / 서버 최대 {MAX_WORKERS}")
    print("=" * 72)

    collect_account_forever(ACCOUNT_ID, codes, stop_event)


def _hoga_watchdog() -> None:
    """heartbeat가 끊긴 접속자를 정리하고 마지막 접속자가 없으면 즉시 수집을 중지한다."""
    global _HOGA_STOP_EVENT, _HOGA_EMPTY_SINCE, _HOGA_MAIN_SESSION_ACTIVE
    while True:
        time.sleep(2)
        with _HOGA_SESSION_LOCK:
            now = time.monotonic()
            stale = [cid for cid, seen in _HOGA_CLIENTS.items() if now - seen > _HOGA_CLIENT_TIMEOUT]
            for cid in stale:
                _HOGA_CLIENTS.pop(cid, None)
                print(f"[호가] heartbeat 만료 접속자 정리: {cid}", flush=True)
            if not _HOGA_CLIENTS and HOGA_MAIN_SERVER and _HOGA_MAIN_SESSION_ACTIVE:
                _HOGA_MAIN_SESSION_ACTIVE = False
                _start_render_collectors_control("stop")
                _HOGA_EMPTY_SINCE = None
            elif not _HOGA_CLIENTS and _HOGA_STOP_EVENT is not None:
                if not _HOGA_STOP_EVENT.is_set():
                    print("[호가] heartbeat 접속자 없음: 즉시 반복 수집 중지 요청", flush=True)
                    _set_shared_collection_enabled(False)
                    _HOGA_STOP_EVENT.set()
                _HOGA_EMPTY_SINCE = None
            elif _HOGA_CLIENTS:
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
                    # 이전 수집이 종료되는 사이 재접속한 경우 공유 ON 및 보조 서버도 다시 재개한다.
                    _set_shared_collection_enabled(True)
                    _start_render_collectors_control("resume")
                    next_event = threading.Event()
                    _HOGA_STOP_EVENT = next_event
                    _HOGA_WORKER_THREAD = threading.Thread(
                        target=_run_hoga_session, args=(next_event,), daemon=True, name="hoga-collector"
                    )
                    _HOGA_WORKER_THREAD.start()
                    print("[호가] 재접속자 확인: 전체 반복 수집 재시작", flush=True)
                elif event.is_set():
                    # 마지막 사용자 이탈 후 공유 OFF 상태로 보조 수집 worker만 중지한다.
                    print("[호가] 보조 서버 서비스는 유지하고 수집 worker만 중지", flush=True)

def start_hoga_client(client_id: str) -> dict:
    """첫 화면 접속이면 호가 데이터 초기화 후 수집 시작. 추가 접속은 유지."""
    global _HOGA_STOP_EVENT, _HOGA_WORKER_THREAD, _HOGA_WATCHDOG_THREAD, _HOGA_EMPTY_SINCE
    global _HOGA_INITIAL_DONE, _HOGA_INITIAL_COMPLETE, _HOGA_FIRST_DB_SAVED, _HOGA_MAIN_SESSION_ACTIVE
    client_id = str(client_id or "").strip()
    print(f"[{now_str()}] [호가] start_hoga_client 호출 | client_id={client_id!r}", flush=True)
    if not client_id or len(client_id) > 128:
        raise ValueError("유효하지 않은 client_id입니다.")
    with _HOGA_SESSION_LOCK:
        # Neon 메인 서버만 공유 수집 상태와 Render 서비스들을 제어한다.
        if _HOGA_WATCHDOG_THREAD is None or not _HOGA_WATCHDOG_THREAD.is_alive():
            _HOGA_WATCHDOG_THREAD = threading.Thread(target=_hoga_watchdog, daemon=True, name="hoga-watchdog")
            _HOGA_WATCHDOG_THREAD.start()
        now = time.monotonic()
        _HOGA_CLIENTS[client_id] = now
        _HOGA_EMPTY_SINCE = None
        new_session = False
        if HOGA_MAIN_SERVER:
            if not _HOGA_MAIN_SESSION_ACTIVE:
                new_session = True
                _HOGA_MAIN_SESSION_ACTIVE = True
                _HOGA_MAIN_SESSION_READY = False
                _start_render_collectors_control("start")
        elif _HOGA_STOP_EVENT is None and (_HOGA_WORKER_THREAD is None or not _HOGA_WORKER_THREAD.is_alive()):
            new_session = True
            _HOGA_INITIAL_DONE = set()
            _HOGA_INITIAL_COMPLETE = False
            _HOGA_FIRST_DB_SAVED = False
            # 여러 Render 서비스가 tb_hoga를 공유하므로 시작 시 전체 행을 삭제하지 않는다.
            _HOGA_STOP_EVENT = threading.Event()
            event = _HOGA_STOP_EVENT
            _HOGA_WORKER_THREAD = threading.Thread(
                target=_run_hoga_session, args=(event,), daemon=True, name="hoga-collector"
            )
            _HOGA_WORKER_THREAD.start()
            print("[호가] 첫 접속: DB 초기화 및 반복 수집 시작", flush=True)
            # Render 보조 서버는 메인 서버가 별도 API 키로 재개한다.
            _start_render_collectors_control("resume")
        return {"success": True, "clients": len(_HOGA_CLIENTS), "new_session": new_session}

def hoga_session_status() -> dict:
    with _HOGA_SESSION_LOCK:
        return {
            "success": True,
            "clients": len(_HOGA_CLIENTS),
            "initial_complete": _HOGA_INITIAL_COMPLETE,
            "first_db_saved": _HOGA_FIRST_DB_SAVED,
            "session_ready": (not HOGA_MAIN_SERVER) or _HOGA_MAIN_SESSION_READY,
        }

def heartbeat_hoga_client(client_id: str) -> dict:
    client_id = str(client_id or "").strip()
    with _HOGA_SESSION_LOCK:
        if client_id not in _HOGA_CLIENTS:
            return start_hoga_client(client_id)
        _HOGA_CLIENTS[client_id] = time.monotonic()
        return {"success": True, "clients": len(_HOGA_CLIENTS)}

def release_hoga_client(client_id: str) -> dict:
    """페이지 이탈 접속자를 해제하고 마지막 접속자라면 즉시 전체 수집을 중지한다."""
    global _HOGA_EMPTY_SINCE
    client_id = str(client_id or "").strip()
    if not client_id or len(client_id) > 128:
        raise ValueError("유효하지 않은 client_id입니다.")

    with _HOGA_SESSION_LOCK:
        existed = client_id in _HOGA_CLIENTS
        clients_before = len(_HOGA_CLIENTS)
        _HOGA_CLIENTS.pop(client_id, None)
        clients_after = len(_HOGA_CLIENTS)
        print(
            f"[호가] 세션 해제 처리 | client_id={client_id!r} "
            f"| registered={existed} | clients_before={clients_before} "
            f"| clients_after={clients_after}",
            flush=True,
        )
        if not _HOGA_CLIENTS and HOGA_MAIN_SERVER:
            if _HOGA_MAIN_SESSION_ACTIVE:
                _HOGA_MAIN_SESSION_ACTIVE = False
                _start_render_collectors_control("stop")
            _HOGA_EMPTY_SINCE = None
        elif not _HOGA_CLIENTS and _HOGA_STOP_EVENT is not None:
            if not _HOGA_STOP_EVENT.is_set():
                # DB 플래그를 먼저 OFF로 바꿔, 이후 재개되는 보조 서버도 수집하지 않게 한다.
                _set_shared_collection_enabled(False)
                _HOGA_STOP_EVENT.set()
                print("[호가] 마지막 접속자 이탈: 전체 수집 즉시 중지 요청", flush=True)
            _HOGA_EMPTY_SINCE = None
        elif not _HOGA_CLIENTS:
            _set_shared_collection_enabled(False)
            print("[호가] 세션 해제 완료: 실행 중인 세션 수집 워커 없음", flush=True)
        return {"success": True, "clients": clients_after, "stop_requested": clients_after == 0}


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
            account_id=ACCOUNT_ID,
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


# Render Web Service는 HTTP 포트를 열어야 하므로, 자동매매 사이트 대신
# 호가 수집 상태만 확인할 수 있는 최소 상태 확인용 앱을 제공한다.
app = FastAPI(title="Hoga Collector", docs_url=None, redoc_url=None)
_HOGA_STANDALONE_THREAD = None
_HOGA_STANDALONE_ERROR = None
_HOGA_STANDALONE_STOP_EVENT = None
_HOGA_STANDALONE_MONITOR_THREAD = None


def _standalone_collection_supervisor() -> None:
    """보조 서버는 서비스 시작만으로 수집하지 않고 공유 ON/OFF 상태를 감시한다."""
    global _HOGA_STANDALONE_THREAD, _HOGA_STANDALONE_STOP_EVENT

    while True:
        try:
            enabled = _is_shared_collection_enabled()
            worker_alive = bool(_HOGA_STANDALONE_THREAD and _HOGA_STANDALONE_THREAD.is_alive())

            if enabled and not worker_alive:
                _HOGA_STANDALONE_STOP_EVENT = threading.Event()
                _HOGA_STANDALONE_THREAD = threading.Thread(
                    target=run_continuous_hoga,
                    args=(_HOGA_STANDALONE_STOP_EVENT,),
                    name=f"hoga-collector-{SERVER_ID}",
                    daemon=True,
                )
                _HOGA_STANDALONE_THREAD.start()
                print(
                    f"[호가] Render {SERVER_ID}번 서버: 공유 ON 확인, 담당 종목 수집 시작",
                    flush=True,
                )
            elif not enabled and worker_alive:
                if _HOGA_STANDALONE_STOP_EVENT is not None:
                    _HOGA_STANDALONE_STOP_EVENT.set()
                    print(
                        f"[호가] Render {SERVER_ID}번 서버: 공유 OFF 확인, 수집 중지 요청",
                        flush=True,
                    )
        except Exception as exc:
            print(f"[호가] Render {SERVER_ID}번 서버 제어 상태 확인 오류: {exc}", flush=True)

        time.sleep(2)


@app.on_event("startup")
def _on_standalone_startup():
    """보조 서버는 시작 시 수집하지 않고, 공유 제어 상태 감시만 시작한다."""
    global _HOGA_STANDALONE_MONITOR_THREAD
    if os.getenv("RENDER", "").strip().lower() == "true":
        if _HOGA_STANDALONE_MONITOR_THREAD is None or not _HOGA_STANDALONE_MONITOR_THREAD.is_alive():
            _HOGA_STANDALONE_MONITOR_THREAD = threading.Thread(
                target=_standalone_collection_supervisor,
                name=f"hoga-control-supervisor-{SERVER_ID}",
                daemon=True,
            )
            _HOGA_STANDALONE_MONITOR_THREAD.start()
            print(
                f"[호가] Render {SERVER_ID}번 서버 시작: 수집하지 않고 공유 제어 상태 대기",
                flush=True,
            )


@app.get("/")
def hoga_worker_status():
    """자동매매 화면이 아닌 호가 수집 서비스 상태만 반환한다."""
    thread = _HOGA_STANDALONE_THREAD
    return {
        "service": "hoga-collector",
        "environment": "Render" if os.getenv("RENDER", "").strip().lower() == "true" else "PC",
        "collector_thread_alive": bool(thread and thread.is_alive()),
        "server_id": SERVER_ID if os.getenv("RENDER", "").strip().lower() == "true" else None,
    }


if __name__ == "__main__":
    if os.getenv("RENDER", "").strip().lower() == "true":
        import uvicorn
        uvicorn.run(app, host="0.0.0.0", port=int(os.getenv("PORT", "10000")))
    else:
        run_continuous_hoga()
