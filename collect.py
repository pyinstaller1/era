
import asyncio
import io
import queue
import threading
from contextlib import redirect_stdout, redirect_stderr

import db
import ilbong, naver_fin, macro


# ============================================================
# 일봉 작업 상태
# ============================================================

_lock = threading.RLock()

_job = {
    "running": False,
    "status": "idle",
    "days": 1,
    "total": 0,
    "completed": 0,
    "current_index": 0,
    "current_code": None,
    "current_name": None,
    "error": None,
}

_stop_event = threading.Event()
_worker = None

_pending_start = None
_subscribers = set()


# ============================================================
# 일봉 화면 출력 전달
# ============================================================

def emit(message):
    """현재 접속 중인 일봉 화면에 로그 전달."""

    message = str(message)

    with _lock:
        subscribers = list(_subscribers)

    for q in subscribers:
        try:
            q.put_nowait(message)

        except queue.Full:
            try:
                q.get_nowait()
                q.put_nowait(message)
            except queue.Empty:
                pass


async def subscribe():
    """SSE 화면 연결을 비동기로 관리."""

    q = queue.Queue(maxsize=100)

    with _lock:
        _subscribers.add(q)

    try:
        while True:
            try:
                message = await asyncio.to_thread(
                    q.get,
                    True,
                    1
                )
                yield message

            except queue.Empty:
                yield None

    finally:
        with _lock:
            _subscribers.discard(q)


# ============================================================
# 일봉 현재 작업 상태 조회
# ============================================================

def get_status():
    with _lock:
        return dict(_job)


# ============================================================
# 일봉 작업 초기화
# ============================================================

def _reset_job(days, start_index=1):
    _job.update({
        "running": True,
        "status": "starting",
        "days": days,
        "total": 0,
        "completed": start_index - 1,
        "current_index": start_index - 1,
        "current_code": None,
        "current_name": None,
        "error": None,
    })


# ============================================================
# 일봉 수집 작업 실행
# ============================================================

def _run_collection(days, start_index):
    global _worker
    global _pending_start

    try:
        days = int(days)

        if not 1 <= days <= 500:
            raise ValueError("수집 일수는 1~500일이어야 합니다.")

        rows = db.select_tb_kospi_name()

        codes = [
            (str(row[0]).zfill(6), row[1])
            for row in rows
        ]

        total = len(codes)

        if total == 0:
            raise RuntimeError(
                "tb_kospi에 수집할 종목이 없습니다."
            )

        if start_index < 1 or start_index > total + 1:
            raise ValueError("잘못된 시작 순번입니다.")

        with _lock:
            _job.update({
                "running": True,
                "status": "running",
                "days": days,
                "total": total,
                "current_index": start_index - 1,
                "current_code": None,
                "current_name": None,
                "error": None,
            })

        emit(f"일봉 수집 시작 ({days}일)")
        emit(f"수집 대상: {total}개 종목")
        emit(f"시작 순번: {start_index}")

        if _stop_event.is_set():
            return

        ilbong.get_token()

        if _stop_event.is_set():
            return

        ilbong.create_tb_ilbong(verbose=False)

        for i in range(start_index, total + 1):

            if _stop_event.is_set():
                break

            code, name = codes[i - 1]
            code = str(code).zfill(6)

            with _lock:
                _job.update({
                    "current_index": i,
                    "current_code": code,
                    "current_name": name,
                })

            emit(f"[{i}/{total}] [{code}] {name} ({days}일)")

            # API 데이터 수집
            df, message = ilbong.set_ilbong(
                code=code,
                name=name,
                days=days,
                save_db=False,
            )

            # API 응답 후 중단 여부 확인
            # 중단 요청이 있으면 DB 저장하지 않음
            if _stop_event.is_set():
                break

            if df is None or df.empty:
                raise RuntimeError(
                    f"{code} {name}: 일봉 데이터가 없습니다. {message}"
                )

            # DB 저장
            saved = db.insert_tb_ilbong(
                df,
                verbose=False,
            )

            if not saved:
                raise RuntimeError(
                    f"{code} {name}: DB 저장 실패"
                )

            with _lock:
                _job["completed"] = i

        with _lock:
            if _stop_event.is_set():
                _job["status"] = "stopped"
            else:
                _job["status"] = "completed"

        if _stop_event.is_set():
            emit("기존 수집 작업 중단")
        else:
            emit("일봉 수집 완료")

    except Exception as e:

        with _lock:
            _job["status"] = "error"
            _job["error"] = str(e)

        emit(f"수집 오류: {e}")

    finally:

        with _lock:

            next_start = _pending_start

            if next_start is not None:

                _pending_start = None
                next_days, next_index = next_start
                _stop_event.clear()

                _reset_job(next_days, next_index)

                _worker = threading.Thread(
                    target=_run_collection,
                    args=(next_days, next_index),
                    daemon=True,
                    name="ilbong-collector",
                )

                _worker.start()

            else:
                _job["running"] = False
                _stop_event.clear()


# ============================================================
# 일봉 수집 시작 및 재시작
# ============================================================

def start_collection(days=1, start_index=1):
    """새 수집 시작 또는 지정 순번부터 기존 작업 재시작."""

    global _worker
    global _pending_start

    try:
        days = int(days)

    except (TypeError, ValueError):
        return {
            "success": False,
            "message": "수집 일수는 숫자로 입력하세요.",
        }

    if not 1 <= days <= 500:
        return {
            "success": False,
            "message": "수집 일수는 1~500 사이여야 합니다.",
        }

    try:
        start_index = int(start_index)
    except (TypeError, ValueError):
        return {"success": False, "message": "시작 순번은 정수여야 합니다."}

    rows = db.select_tb_kospi_name()
    total = len(rows)
    if total == 0:
        return {"success": False, "message": "tb_kospi에 수집할 종목이 없습니다."}
    if not 1 <= start_index <= total:
        return {
            "success": False,
            "message": f"시작 순번은 1~{total} 사이여야 합니다.",
        }

    with _lock:

        if _job["running"]:

            _pending_start = (days, start_index)
            _stop_event.set()
            _job["status"] = "restarting"

            emit(
                f"재시작 요청 접수: 기존 작업을 중단하고 {start_index}번 종목부터 시작합니다."
            )

            return {
                "success": True,
                "queued": True,
                "message": "",
            }

        _stop_event.clear()
        _pending_start = None

        _reset_job(days, start_index)

        _worker = threading.Thread(
            target=_run_collection,
            args=(days, start_index),
            daemon=True,
            name="ilbong-collector",
        )

        _worker.start()

    return {
        "success": True,
        "queued": False,
        "message": "일봉 수집을 시작했습니다.",
    }


# ============================================================
# 일봉 수집 중단
# ============================================================

def stop_collection():

    global _pending_start

    with _lock:

        if not _job["running"]:
            return {
                "success": False,
                "message": "실행 중인 작업이 없습니다.",
            }

        _pending_start = None

        _stop_event.set()
        _job["status"] = "stopping"

    return {
        "success": True,
        "message": "수집 중단을 요청했습니다.",
    }


# ============================================================
# 일봉 중단 작업 재개
# ============================================================

def resume_collection():
    """마지막 DB 저장 성공 종목의 다음 종목부터 재개."""

    global _worker
    global _pending_start

    with _lock:

        if _job["running"]:
            return {
                "success": False,
                "message": "이미 작업이 실행 중입니다.",
            }

        if _job["status"] != "stopped":
            return {
                "success": False,
                "message": "중단된 작업이 없습니다.",
            }

        days = _job["days"]
        start_index = _job["completed"] + 1

        _stop_event.clear()
        _pending_start = None

        _job.update({
            "running": True,
            "status": "starting",
            "error": None,
        })

        _worker = threading.Thread(
            target=_run_collection,
            args=(days, start_index),
            daemon=True,
            name="ilbong-collector",
        )

        _worker.start()

    return {
        "success": True,
        "message": f"{start_index}번째 종목부터 재개합니다.",
    }


# ============================================================
# 재무 수집 작업 상태 (일봉과 완전히 독립)
# ============================================================

_fin_lock = threading.RLock()

_fin_job = {
    "running": False,
    "status": "idle",
    "total": 0,
    "completed": 0,
    "success": 0,
    "failed": 0,
    "current_index": 0,
    "current_code": None,
    "current_name": None,
    "error": None,
}

_fin_worker = None
_fin_subscribers = set()


# ============================================================
# 재무 화면 출력 전달
# ============================================================

def emit_fin(message):
    """재무 수집 화면에만 로그를 전달한다."""

    message = str(message)

    with _fin_lock:
        subscribers = list(_fin_subscribers)

    for q in subscribers:
        try:
            q.put_nowait(message)

        except queue.Full:
            try:
                q.get_nowait()
                q.put_nowait(message)
            except queue.Empty:
                pass


async def subscribe_fin():
    """재무 수집 SSE 연결. 연결 종료 시 구독자만 제거한다."""

    q = queue.Queue(maxsize=100)

    with _fin_lock:
        _fin_subscribers.add(q)

    try:
        while True:
            try:
                message = await asyncio.to_thread(
                    q.get,
                    True,
                    1
                )
                yield message

            except queue.Empty:
                yield None

    finally:
        with _fin_lock:
            _fin_subscribers.discard(q)


# ============================================================
# 재무 작업 상태 조회
# ============================================================

def get_fin_status():
    with _fin_lock:
        return dict(_fin_job)


# ============================================================
# 재무 수집 작업 실행
# ============================================================

def _run_fin_collection():
    global _fin_worker

    try:
        rows = db.select_tb_kospi_name()

        codes = [
            (str(row[0]).zfill(6), row[1])
            for row in rows
        ]

        total = len(codes)

        if total == 0:
            raise RuntimeError(
                "tb_kospi에 수집할 종목이 없습니다."
            )

        with _fin_lock:
            _fin_job.update({
                "running": True,
                "status": "running",
                "total": total,
                "completed": 0,
                "success": 0,
                "failed": 0,
                "current_index": 0,
                "current_code": None,
                "current_name": None,
                "error": None,
            })

        emit_fin(f"수집 대상: {total}개 종목")

        for i, (code, name) in enumerate(codes, start=1):

            with _fin_lock:
                _fin_job.update({
                    "current_index": i,
                    "current_code": code,
                    "current_name": name,
                })

            emit_fin(f"[{i}/{total}] [{code}] {name}")

            try:
                saved = naver_fin.set_naver_fin(code)

                with _fin_lock:
                    if saved:
                        _fin_job["success"] += 1
                    else:
                        _fin_job["failed"] += 1
                    _fin_job["completed"] = i

                if not saved:
                    emit_fin(f"[{i}/{total}] [{code}] {name} 재무정보 저장 실패")

            except Exception as e:

                with _fin_lock:
                    _fin_job["failed"] += 1
                    _fin_job["completed"] = i

                emit_fin(f"종목 처리 오류: {e}")

        with _fin_lock:
            _fin_job["status"] = "completed"
            success = _fin_job["success"]
            failed = _fin_job["failed"]

        emit_fin(
            "재무정보 수집 완료 "
            f"(성공: {success}개, 실패: {failed}개)"
        )

    except Exception as e:

        with _fin_lock:
            _fin_job["status"] = "error"
            _fin_job["error"] = str(e)

        emit_fin(f"재무정보 수집 오류: {e}")

    finally:

        with _fin_lock:
            _fin_job["running"] = False
            _fin_worker = None


# ============================================================
# 재무 수집 시작
# ============================================================

def start_fin_collection():
    """일봉 수집과 별도로 재무정보 수집을 시작한다."""

    global _fin_worker

    with _fin_lock:

        if _fin_job["running"]:
            return {
                "success": False,
                "message": "재무정보 수집이 이미 실행 중입니다.",
            }

        _fin_job.update({
            "running": True,
            "status": "starting",
            "total": 0,
            "completed": 0,
            "success": 0,
            "failed": 0,
            "current_index": 0,
            "current_code": None,
            "current_name": None,
            "error": None,
        })

        _fin_worker = threading.Thread(
            target=_run_fin_collection,
            daemon=True,
            name="fin-collector",
        )

        _fin_worker.start()

    return {
        "success": True,
        "message": "재무정보 수집을 시작했습니다.",
    }


# ============================================================
# 지수 수집 작업 (일봉 / 재무정보와 완전히 독립)
# ============================================================

_jisu_lock = threading.RLock()
_jisu_job = {
    "running": False,
    "status": "idle",
    "days": 500,
    "total": 0,
    "completed": 0,
    "success": 0,
    "failed": 0,
    "current_index": 0,
    "current_name": None,
    "error": None,
}
_jisu_worker = None
_jisu_subscribers = set()


def emit_jisu(message):
    message = str(message)
    with _jisu_lock:
        subscribers = list(_jisu_subscribers)
    for q in subscribers:
        try:
            q.put_nowait(message)
        except queue.Full:
            try:
                q.get_nowait()
                q.put_nowait(message)
            except queue.Empty:
                pass


async def subscribe_jisu():
    q = queue.Queue(maxsize=100)
    with _jisu_lock:
        _jisu_subscribers.add(q)
    try:
        while True:
            try:
                yield await asyncio.to_thread(q.get, True, 1)
            except queue.Empty:
                yield None
    finally:
        with _jisu_lock:
            _jisu_subscribers.discard(q)


def get_jisu_status():
    with _jisu_lock:
        return dict(_jisu_job)


class _JisuLogStream:
    """지수 수집 중 ilbong.py의 print 로그를 SSE 화면으로 전달합니다."""
    def __init__(self):
        self._buffer = ""

    def write(self, value):
        if not value:
            return 0
        self._buffer += str(value)
        while "\n" in self._buffer:
            line, self._buffer = self._buffer.split("\n", 1)
            line = line.strip()
            if line:
                emit_jisu(line)
        return len(value)

    def flush(self):
        line = self._buffer.strip()
        if line:
            emit_jisu(line)
        self._buffer = ""


def _run_jisu_collection(days):
    global _jisu_worker
    try:
        targets = list(ilbong.JISU_TARGETS)
        total = len(targets)
        if not total:
            raise RuntimeError("지수 수집 대상이 없습니다.")

        with _jisu_lock:
            _jisu_job.update({
                "status": "running", "total": total, "completed": 0,
                "success": 0, "failed": 0, "current_index": 0,
                "current_name": None, "error": None,
            })

        db.create_tb_jisu(verbose=False)

        for i, target in enumerate(targets, start=1):
            with _jisu_lock:
                _jisu_job.update({"current_index": i, "current_name": target})
            emit_jisu(f"[{i}/{total}] {target} 수집 ({days}일)")
            try:
                # ilbong.py 내부의 상세 테스트/디버그 출력은 화면에 표시하지 않습니다.
                # 지수 수집 화면에는 위의 [현재순번/전체] 진행 로그만 표시합니다.
                with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
                    df = ilbong.get_jisu(
                        code=target, days=days, save_db=True
                    )
                if df is None or df.empty:
                    raise RuntimeError("수집된 데이터가 없습니다.")
                with _jisu_lock:
                    _jisu_job["success"] += 1
                    _jisu_job["completed"] = i
            except Exception as e:
                with _jisu_lock:
                    _jisu_job["failed"] += 1
                    _jisu_job["completed"] = i
                # 지수별 로그는 한 줄만 유지하고, 실패 원인은 상태에 기록
                with _jisu_lock:
                    _jisu_job["error"] = f"{target}: {e}"

        with _jisu_lock:
            _jisu_job["status"] = "completed"
            success = _jisu_job["success"]
            failed = _jisu_job["failed"]

    except Exception as e:
        with _jisu_lock:
            _jisu_job.update({"status": "error", "error": str(e)})
        emit_jisu(f"지수 수집 오류: {e}")
    finally:
        with _jisu_lock:
            _jisu_job["running"] = False
            _jisu_worker = None


def start_jisu_collection(days=500):
    global _jisu_worker
    try:
        days = int(days)
    except (TypeError, ValueError):
        return {"success": False, "message": "수집 일수는 숫자로 입력하세요."}
    if not 1 <= days <= 500:
        return {"success": False, "message": "수집 일수는 1~500 사이여야 합니다."}
    with _jisu_lock:
        if _jisu_job["running"]:
            return {"success": False, "message": "지수 수집이 이미 실행 중입니다."}
        _jisu_job.update({
            "running": True, "status": "starting", "days": days,
            "total": len(ilbong.JISU_TARGETS), "completed": 0,
            "success": 0, "failed": 0, "current_index": 0,
            "current_name": None, "error": None,
        })
        _jisu_worker = threading.Thread(
            target=_run_jisu_collection, args=(days,), daemon=True,
            name="jisu-collector"
        )
        _jisu_worker.start()
    return {"success": True, "message": "지수 수집을 시작했습니다."}


# ============================================================
# 지표 수집 작업 (일봉 / 재무정보 / 지수와 완전히 독립)
# ============================================================
_macro_lock = threading.RLock()
_macro_job = {
    "running": False, "status": "idle", "days": 500,
    "total": 0, "completed": 0, "error": None,
}
_macro_worker = None
_macro_subscribers = set()


def emit_macro(message):
    message = str(message)
    with _macro_lock:
        subscribers = list(_macro_subscribers)
    for q in subscribers:
        try:
            q.put_nowait(message)
        except queue.Full:
            try:
                q.get_nowait()
                q.put_nowait(message)
            except queue.Empty:
                pass


async def subscribe_macro():
    q = queue.Queue(maxsize=100)
    with _macro_lock:
        _macro_subscribers.add(q)
    try:
        while True:
            try:
                yield await asyncio.to_thread(q.get, True, 1)
            except queue.Empty:
                yield None
    finally:
        with _macro_lock:
            _macro_subscribers.discard(q)


def get_macro_status():
    with _macro_lock:
        return dict(_macro_job)


def _run_macro_collection(days):
    global _macro_worker
    try:
        total = len(macro.FDR_TARGETS) + len(macro.BIS_RATE_CODES) + 6
        with _macro_lock:
            _macro_job.update({"status": "running", "days": days, "total": total, "completed": 0, "error": None})

        def report_item(index, item_total, name):
            with _macro_lock:
                _macro_job.update({"total": item_total, "completed": index - 1, "current_index": index, "current_name": name})
            emit_macro(f"[{index}/{item_total}] {name} 수집 ({days}일)")

        df = macro.collect_macro(days=days, save_db=True, progress_callback=report_item)
        if df is None or df.empty:
            raise RuntimeError("수집된 지표 데이터가 없습니다.")
        codes = sorted(df["code"].dropna().astype(str).unique().tolist())
        with _macro_lock:
            _macro_job.update({"status": "completed", "total": total, "completed": total})
        emit_macro(f"진행률: 100% - {len(codes)}개 지표, {len(df)}행 저장")
        emit_macro(f"지표 수집 완료 ({len(codes)}개 지표 / {len(df)}행)")
    except Exception as e:
        with _macro_lock:
            _macro_job.update({"status": "error", "error": str(e)})
        emit_macro(f"지표 수집 오류: {e}")
    finally:
        with _macro_lock:
            _macro_job["running"] = False
            _macro_worker = None


def start_macro_collection(days=500):
    global _macro_worker
    try:
        days = int(days)
    except (TypeError, ValueError):
        return {"success": False, "message": "수집 일수는 숫자로 입력하세요."}
    if not 1 <= days <= 5000:
        return {"success": False, "message": "수집 일수는 1~5000 사이여야 합니다."}
    with _macro_lock:
        if _macro_job["running"]:
            return {"success": False, "message": "지표 수집이 이미 실행 중입니다."}
        _macro_job.update({"running": True, "status": "starting", "days": days, "total": 0, "completed": 0, "error": None})
        _macro_worker = threading.Thread(target=_run_macro_collection, args=(days,), daemon=True, name="macro-collector")
        _macro_worker.start()
    return {"success": True, "message": ""}
