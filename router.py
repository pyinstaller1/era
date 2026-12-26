
from fastapi import APIRouter, HTTPException, Request, Body, Query
from fastapi.responses import HTMLResponse, JSONResponse, Response, StreamingResponse
from fastapi.templating import Jinja2Templates
from sqlalchemy import text
import sys
import math
import json
import time
import threading
import db, db_back
import back
import gwansim
import hoga
import ilbong
# collect 모듈 이름 충돌 및 이전 모듈 캐시 방지
import importlib.util
from pathlib import Path

_collect_path = Path(__file__).resolve().with_name("collect.py")
_collect_spec = importlib.util.spec_from_file_location(
    "_ls_project_collect",
    _collect_path,
)
if _collect_spec is None or _collect_spec.loader is None:
    raise ImportError(f"collect.py를 찾을 수 없습니다: {_collect_path}")

collect = importlib.util.module_from_spec(_collect_spec)
sys.modules["_ls_project_collect"] = collect
_collect_spec.loader.exec_module(collect)

if not hasattr(collect, "start_fin_collection") or not hasattr(collect, "subscribe_fin"):
    raise ImportError(
        f"잘못된 collect.py가 로드되었습니다: {_collect_path}"
    )
import naver_fin
import start_kospi
import theme
import macro as macro_module
import account





router = APIRouter()
templates = Jinja2Templates(directory="templates")


@router.api_route("/wake", methods=["GET", "HEAD"])
def wake_page():
    return HTMLResponse(
        content="<!doctype html><html><body>OK</body></html>"
    )


async def _read_payload(request: Request) -> dict:
    content_type = request.headers.get("content-type", "")
    if "application/json" in content_type:
        return await request.json()
    form = await request.form()
    return dict(form)


def _clean_records(records: list[dict]) -> list[dict]:
    cleaned_list = []
    for row in records:
        cleaned_row = {}
        for k, v in row.items():
            if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
                cleaned_row[k] = None
            else:
                cleaned_row[k] = v
        cleaned_list.append(cleaned_row)
    return cleaned_list


# ============================================================
# HTML 페이지 라우트
# ============================================================
@router.get("/", response_class=HTMLResponse)
@router.get("/index", response_class=HTMLResponse)
def page_index(request: Request, code: str = "005930", name: str = "삼성전자"):
    return templates.TemplateResponse(
        request=request,
        name="index.html",
        context={
            "groups": gwansim.get_gwansim_groups_data(),
            "kospi": gwansim.get_kospi_stocks(),
            "init_code": code,
            "init_name": name,
        },
    )


@router.get("/gwansim", response_class=HTMLResponse)
def page_gwansim(request: Request):
    return templates.TemplateResponse(
        request=request,
        name="gwansim.html",
        context={
            "groups": gwansim.get_gwansim_groups_data(),
            "list_kospi": gwansim.get_kospi_stocks(),
        },
    )


@router.get("/account", response_class=HTMLResponse)
def page_account(request: Request):
    return templates.TemplateResponse(
        request=request,
        name="account.html",
        context={
            "accounts": account.get_account_list(),
        },
    )


# ============================================================
# 계좌 잔고 API
# ============================================================
@router.get("/api/account/list")
def api_get_account_list():
    return {
        "success": True,
        "accounts": account.get_account_list(),
    }


@router.get("/api/account/balance")
def api_get_account_balance(account_id: str = Query(...)):
    result = account.get_account_balance(account_id)

    if not result.get("success"):
        raise HTTPException(
            status_code=502,
            detail=result.get("error") or "계좌 잔고 조회에 실패했습니다.",
        )

    return result


# ============================================================
# 1. 관심종목 API (/gwansim/...)
# ============================================================
@router.get("/gwansim/groups")
def api_get_groups(with_stocks: bool = True):
    if with_stocks:
        return {"groups": gwansim.get_gwansim_groups_data()}
    return {"groups": gwansim.get_gwansim_groups()}


@router.get("/gwansim/groups/{group_id}/stocks")
def api_get_group_stocks(group_id: int):
    return {"group_id": group_id, "stocks": gwansim.get_gwansim_stocks(group_id)}


@router.post("/gwansim/groups")
async def api_create_group(request: Request):
    payload = await _read_payload(request)
    group_name = str(payload.get("group_name") or "").strip()
    codes = payload.get("codes")
    if not group_name:
        raise HTTPException(status_code=400, detail="그룹명을 입력하세요.")
    gid = gwansim.add_gwansim_group(group_name, codes=codes)
    if not gid:
        raise HTTPException(status_code=500, detail="그룹 생성에 실패했습니다.")
    return {"success": True, "group_id": gid}


@router.delete("/gwansim/groups/{group_id}")
def api_delete_group(group_id: int):
    if not gwansim.delete_gwansim_group(group_id):
        raise HTTPException(status_code=500, detail="그룹 삭제 중 DB 오류가 발생했습니다.")
    return {"success": True}


@router.post("/gwansim/groups/order")
async def api_update_group_order(request: Request):
    payload = await _read_payload(request)
    if not gwansim.update_gwansim_group_order(payload.get("group_ids")):
        raise HTTPException(status_code=400, detail="데이터가 없습니다.")
    return {"success": True}


@router.post("/gwansim/stocks")
async def api_add_stock(request: Request):
    payload = await _read_payload(request)
    group_id = payload.get("group_id")
    code = payload.get("code") or payload.get("shcode")
    if group_id is None or not code:
        raise HTTPException(status_code=400, detail="group_id와 code가 필요합니다.")
    if not gwansim.add_gwansim_stock(int(group_id), str(code)):
        return {"success": False, "message": "이미 등록된 종목이거나 오류가 발생했습니다."}
    return {"success": True}


@router.delete("/gwansim/groups/{group_id}/stocks/{shcode}")
def api_delete_stock(group_id: int, shcode: str):
    if not gwansim.delete_gwansim_stock(group_id, shcode):
        raise HTTPException(status_code=500, detail="관심종목 삭제 중 오류가 발생했습니다.")
    return {"success": True}


@router.post("/gwansim/stocks/order")
async def api_update_stock_order(request: Request):
    payload = await _read_payload(request)
    group_id = payload.get("group_id")
    shcodes = payload.get("shcodes")
    if group_id is None or not gwansim.update_gwansim_stock_order(int(group_id), shcodes):
        raise HTTPException(status_code=400, detail="데이터가 부족합니다.")
    return {"success": True}


# ============================================================
# 2. 일봉 / 재무 API
# ============================================================
@router.get("/ilbong")
def api_get_ilbong(code: str, days: int = 150, refresh: bool = False):
    c = str(code).zfill(6)

    df = ilbong.get_ilbong(
        code=c,
        days=days,
        refresh=refresh,
        save_db=False
    )

    records = _clean_records(df.to_dict("records")) if not df.empty else []

    return {"code": c, "list_ilbong": records}


@router.post("/ilbong/refresh")
async def api_refresh_ilbong(request: Request):
    payload = await _read_payload(request)
    code = str(payload.get("code") or ilbong.CODE).zfill(6)
    days = payload.get("days")
    df, msg = ilbong.set_ilbong(code=code, days=days, save_db=True)
    return {"success": not df.empty, "code": code, "message": msg, "count": len(df)}


# ============================================================
# 일봉 수집 페이지 및 실시간 수집 API
# ============================================================

@router.get("/collect", response_class=HTMLResponse)
def page_collect_ilbong(request: Request):
    return templates.TemplateResponse(
        request=request,
        name="collect.html",
        context={},
    )


@router.post("/api/collect/ilbong/start")
async def api_collect_ilbong_start(request: Request):
    payload = await _read_payload(request)
    days_raw = payload.get("days", 1)

    try:
        days = int(days_raw)
    except (TypeError, ValueError):
        raise HTTPException(
            status_code=400,
            detail="수집 일수는 정수여야 합니다.",
        )

    if not 1 <= days <= 500:
        raise HTTPException(
            status_code=400,
            detail="수집 일수는 1~500 사이여야 합니다.",
        )

    result = collect.start_collection(days=days)

    if not result.get("success"):
        raise HTTPException(
            status_code=409,
            detail=result.get(
                "message",
                "일봉 수집을 시작하지 못했습니다.",
            ),
        )

    return result





@router.get("/api/collect/ilbong/stream")
async def api_collect_ilbong_stream():

    async def event_stream():
        async for message in collect.subscribe():
            if message is None:
                yield ": keep-alive\n\n"
            else:
                yield (
                    f"data: {json.dumps(message, ensure_ascii=False)}\n\n"
                )

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        },
    )

@router.get("/api/collect/ilbong/db-status")
def api_collect_ilbong_db_status():
    rows = db.select_tb_ilbong_date()

    result = []

    weekday_map = {
        "Mon": "월",
        "Tue": "화",
        "Wed": "수",
        "Thu": "목",
        "Fri": "금",
        "Sat": "토",
        "Sun": "일",
    }

    for row in rows:
        last_date_value = row["last_date"]

        if last_date_value:
            date_text = last_date_value.strftime("%m-%d")
            weekday = last_date_value.strftime("%a")
            last_date = f"{date_text}({weekday_map[weekday]})"
        else:
            last_date = "데이터 없음"

        result.append({
            "sort_order": row["sort_order"],
            "code": str(row["code"]).zfill(6),
            "name": row["name"],
            "row_count": int(row["row_count"]),
            "last_date": last_date,
        })

    return {"data": result}







@router.post("/api/collect/fin/start")
def api_collect_fin_start():
    result = collect.start_fin_collection()

    if not result.get("success"):
        raise HTTPException(
            status_code=409,
            detail=result.get("message", "재무 수집을 시작하지 못했습니다."),
        )

    return result


@router.get("/api/collect/fin/stream")
async def api_collect_fin_stream():

    async def event_stream():
        async for message in collect.subscribe_fin():
            if message is None:
                yield ": keep-alive\n\n"
            else:
                yield (
                    f"data: {json.dumps(message, ensure_ascii=False)}\n\n"
                )

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
        },
    )


@router.get("/api/collect/fin/db-status")
def api_collect_fin_db_status():
    rows = db.select_tb_kospi_name()
    result = []

    for row in rows:
        code = str(row[0]).zfill(6)
        name = row[1]
        df = db.select_naver_fin(code)

        updated_at = None

        if df is not None and not df.empty and "updated_at" in df.columns:
            values = df["updated_at"].dropna()

            if not values.empty:
                updated_at = str(values.max())

        result.append({
            "code": code,
            "name": name,
            "updated_at": updated_at or "데이터 없음",
        })

    return {"data": result}





























































@router.get("/fin")
def api_get_fin(code: str):
    c = str(code).zfill(6)

    select_fn = getattr(db, "select_naver_fin", None)
    if not callable(select_fn):
        raise HTTPException(
            status_code=501,
            detail="select_naver_fin 함수가 준비되지 않았습니다."
        )

    df = select_fn(c)

    records = (
        _clean_records(df.to_dict("records"))
        if df is not None and not df.empty else []
    )

    return {"code": c, "data": records}


@router.post("/fin/refresh")
async def api_refresh_fin(request: Request):
    payload = await _read_payload(request)
    code = str(payload.get("code") or "").strip()
    if code:
        naver_fin.set_naver_fin(code.zfill(6))
        return {"success": True, "code": code.zfill(6)}
    naver_fin.total_fin()
    return {"success": True, "scope": "all"}


# ============================================================
# 3. 호가 / 종목 / 테마 API
# ============================================================
@router.get("/hoga/filter")
def api_filter_hoga(
    mode: str = hoga.MODE_FILTER,
    min_rem: int = hoga.MIN_REM,
    ratio_1: float = hoga.RATIO_1,
    ratio_2: float = hoga.RATIO_2,
    limit: int = hoga.TOP_N,
):
    sql = text(hoga.build_filter_sql(mode, min_rem, ratio_1, ratio_2))
    params = {"min_rem": min_rem, "ratio_1": ratio_1, "ratio_2": ratio_2}
    with db.engine.connect() as conn:
        rows = [dict(r) for r in conn.execute(sql, params).mappings().all()]
    return {"mode": mode, "count": len(rows), "items": rows[:limit]}


@router.post("/hoga/collect")
async def api_collect_hoga(request: Request):
    payload = await _read_payload(request)
    codes = payload.get("codes")
    result = hoga.set_hoga(codes=codes)
    return {"success": True, **result}


@router.post("/kospi/collect")
def api_collect_kospi():
    names = start_kospi.set_kospi()
    return {"success": True, "count": len(names)}


@router.post("/theme/collect")
def api_collect_theme():
    theme.get_theme()
    return {"success": True}








# ============================================================
# 4. 차트 체크박스 설정 API
# ============================================================
@router.get("/api/checkbox/")
def api_get_checkbox():
    select_fn = getattr(db, "select_tb_checkbox", None)
    if not callable(select_fn):
        raise HTTPException(status_code=501, detail="select_tb_checkbox 함수가 준비되지 않았습니다.")
    return {"checkboxes": select_fn()}


@router.post("/api/checkbox/")
async def api_save_checkbox(request: Request):
    update_fn = getattr(db, "update_tb_checkbox", None)
    select_fn = getattr(db, "select_tb_checkbox", None)
    if not callable(update_fn) or not callable(select_fn):
        raise HTTPException(status_code=501, detail="체크박스 DB 함수가 준비되지 않았습니다.")

    payload = await _read_payload(request)
    updated = False

    if "checkbox_id" in payload and "checked" in payload:
        checked_val = payload.get("checked")
        if isinstance(checked_val, str):
            checked_val = checked_val.lower() in ("true", "1", "on", "yes")
        updated = bool(update_fn(str(payload.get("checkbox_id")), bool(checked_val)))

    elif isinstance(payload.get("settings"), dict):
        for cid, val in payload["settings"].items():
            checked_val = val.lower() in ("true", "1", "on", "yes") if isinstance(val, str) else bool(val)
            if update_fn(str(cid), checked_val):
                updated = True

    else:
        for cid, val in payload.items():
            if isinstance(val, bool):
                if update_fn(str(cid), val):
                    updated = True

    return {"success": updated, "checkboxes": select_fn()}




# ============================================================
# 지표 수집 전용 API
# ============================================================
@router.post("/api/collect/macro/start")
async def api_collect_macro_start(request: Request):
    payload = await _read_payload(request)
    result = collect.start_macro_collection(payload.get("days", 500))
    if not result.get("success"):
        raise HTTPException(status_code=409, detail=result.get("message", "지표 수집 시작 실패"))
    return result


@router.get("/api/collect/macro/stream")
async def api_collect_macro_stream():
    async def event_stream():
        async for message in collect.subscribe_macro():
            if message is None:
                yield ": keep-alive\n\n"
            else:
                yield f"data: {json.dumps(message, ensure_ascii=False)}\n\n"
    return StreamingResponse(
        event_stream(), media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@router.get("/api/collect/macro/db-status")
def api_collect_macro_db_status():
    rows = db.select_tb_macro(code=None, start_date=None, end_date=None, limit=None)
    if rows is None:
        rows = []
    records = [dict(row) if not isinstance(row, dict) else row for row in rows]
    codes = {str(row.get("code") or "").strip() for row in records if row.get("code")}
    dates = [row.get("date") for row in records if row.get("date") is not None]
    latest = max(dates) if dates else None
    return {"count": len(codes), "latest_date": str(latest)[:10] if latest else None}


# ============================================================
# 5. 글로벌 매크로 페이지 & API (/macro, /api/macro/...)
# ============================================================
@router.get("/macro", response_class=HTMLResponse)
def page_macro(request: Request):
    return templates.TemplateResponse(
        request=request,
        name="macro.html",
        context={},
    )


@router.get("/api/macro")
def api_get_macro(
    code: str | None = Query(default=None),
    start_date: str | None = Query(default=None),
    end_date: str | None = Query(default=None),
    days: int | None = Query(default=500, ge=1, le=5000),
    limit: int | None = Query(default=None, ge=1),
):
    select_fn = getattr(db, "select_tb_macro", None)
    if not callable(select_fn):
        raise HTTPException(status_code=501, detail="select_tb_macro 함수가 준비되지 않았습니다.")

    rows = select_fn(code=code, start_date=start_date, end_date=end_date, limit=None)
    records = _clean_records([dict(r) for r in rows]) if rows else []

    for r in records:
        if r.get("date") is not None:
            r["date"] = str(r["date"])[:10]

    # 코드별 최근 days일 슬라이싱 (db.select_tb_macro의 전체 행 limit 함정 회피)
    if days is not None and not start_date and not end_date:
        grouped: dict[str, list[dict]] = {}
        for r in records:
            c = str(r.get("code") or "").strip()
            if not c:
                continue
            grouped.setdefault(c, []).append(r)
        sliced = []
        for items in grouped.values():
            items.sort(key=lambda x: str(x.get("date") or ""))
            sliced.extend(items[-days:])
        sliced.sort(key=lambda x: (str(x.get("code") or ""), str(x.get("date") or "")))
        records = sliced

    if limit is not None:
        records = records[-limit:]

    series: dict[str, list[dict]] = {}
    for r in records:
        c = str(r.get("code") or "").strip()
        if not c:
            continue
        series.setdefault(c, []).append({
            "date": str(r.get("date") or ""),
            "close": r.get("close"),
        })

    return {
        "code": code,
        "count": len(records),
        "series": series,
        "data": records,
    }


@router.post("/api/macro/refresh")
async def api_refresh_macro(request: Request):
    payload = await _read_payload(request)
    days_raw = payload.get("days", 500)
    try:
        days = max(1, int(days_raw))
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="days는 정수여야 합니다.")

    try:
        df = macro_module.collect_macro(days=days, save_db=True)
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"매크로 갱신 실패: {e}")

    codes = sorted(df["code"].unique().tolist()) if df is not None and not df.empty else []
    return {
        "success": df is not None and not df.empty,
        "days": days,
        "count": 0 if df is None else len(df),
        "codes": codes,
    }






# ============================================================
# 6. 지수 API (/jisu/...)
# ============================================================
@router.get("/jisu")
def api_get_jisu(
    request: Request,
    code: str | None = Query(default=None),
    start_date: str | None = Query(default=None),
    end_date: str | None = Query(default=None),
    limit: int | None = Query(default=150),
    format: str | None = Query(default=None),
):
    accept = request.headers.get("accept", "")
    wants_json = format == "json" or (
        "application/json" in accept and "text/html" not in accept
    )

    if not wants_json:
        return templates.TemplateResponse(
            request=request,
            name="jisu.html",
            context={"init_code": code or "코스피"},
        )

    select_fn = getattr(db, "select_tb_jisu", None)
    if not callable(select_fn):
        raise HTTPException(status_code=501, detail="select_tb_jisu 함수가 준비되지 않았습니다.")

    rows = select_fn(code=code, start_date=start_date, end_date=end_date, limit=limit)
    records = _clean_records([dict(r) for r in rows]) if rows else []
    return {
        "code": code,
        "count": len(records),
        "data": records,
    }


@router.post("/jisu/refresh")
async def api_refresh_jisu(request: Request):
    payload = await _read_payload(request)
    code = str(payload.get("code") or "all").strip()
    market_div = str(payload.get("market_div") or "U").strip()
    days_raw = payload.get("days", ilbong.DAYS)
    try:
        days = max(1, int(days_raw))
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="days는 정수여야 합니다.")

    df = ilbong.get_jisu(code=code, days=days, market_div=market_div, save_db=True)
    codes = sorted(df["code"].dropna().unique().tolist()) if df is not None and not df.empty else []
    return {
        "success": df is not None and not df.empty,
        "code": code,
        "days": days,
        "count": 0 if df is None else len(df),
        "codes": codes,
    }






























@router.get("/fin/page", response_class=HTMLResponse)
def page_fin(request: Request, code: str = "005930", name: str = "삼성전자"):
    return templates.TemplateResponse(
        request=request,
        name="fin.html",
        context={
            "groups": gwansim.get_gwansim_groups_data(),
            "kospi": gwansim.get_kospi_stocks(),
            "init_code": str(code).zfill(6),
            "init_name": name,
        },
    )






@router.get("/fin/view", response_class=HTMLResponse)
def page_fin(request: Request, code: str = "005930", name: str = "삼성전자"):
    return templates.TemplateResponse(
        request=request,
        name="fin.html",
        context={
            "groups": gwansim.get_gwansim_groups_data(),
            "kospi": gwansim.get_kospi_stocks(),
            "init_code": str(code).zfill(6),
            "init_name": name,
        },
    )








@router.get("/golden", response_class=HTMLResponse)
def page_golden(request: Request):
    return templates.TemplateResponse(
        request=request,
        name="golden.html",
        context={},
    )


# Golden 실행 중인 PostgreSQL 백엔드 PID 관리
_golden_lock = threading.Lock()
_golden_running: dict[str, int] = {}
_golden_cancel_pending: set[str] = set()


@router.get("/golden_schema")
def golden_schema():
    """현재 접속 계정이 접근 가능한 테이블과 컬럼 목록."""
    sql = text("""
        SELECT table_name, column_name
        FROM information_schema.columns
        WHERE table_schema = ANY(current_schemas(false))
        ORDER BY table_name, ordinal_position
    """)
    try:
        with db.engine.connect() as conn:
            rows = conn.execute(sql).fetchall()
        tables = {}
        for table_name, column_name in rows:
            tables.setdefault(table_name, []).append(column_name)
        return {"tables": tables}
    except Exception as e:
        return JSONResponse({"error": str(e)}, status_code=500)


@router.post("/golden_api/cancel")
def cancel_golden_sql(payload: dict = Body(...)):
    request_id = str((payload or {}).get("request_id", "")).strip()
    if not request_id:
        return JSONResponse({"error": "request_id가 필요합니다."}, status_code=400)

    with _golden_lock:
        pid = _golden_running.get(request_id)
        if pid is None:
            # 실행 요청이 DB 연결을 확보하기 직전에 취소가 들어온 경우를 처리
            _golden_cancel_pending.add(request_id)
            return {"success": True, "pending": True}

    try:
        with db.engine.connect() as cancel_conn:
            cancelled = cancel_conn.execute(
                text("SELECT pg_cancel_backend(:pid)"),
                {"pid": pid},
            ).scalar()
        return {"success": bool(cancelled), "cancelled": bool(cancelled)}
    except Exception as e:
        return JSONResponse({"error": str(e)}, status_code=500)


@router.post("/golden_api")
def run_golden_sql(payload: dict = Body(...)):
    sql_text = str((payload or {}).get("sql", "")).strip()
    request_id = str((payload or {}).get("request_id", "")).strip()

    if not sql_text:
        return JSONResponse({"error": "SQL을 입력해 주세요."})
    if not request_id:
        return JSONResponse({"error": "request_id가 필요합니다."}, status_code=400)

    started = time.perf_counter()
    pid = None

    try:
        with db.engine.connect() as conn:
            pid = conn.execute(text("SELECT pg_backend_pid()")).scalar()

            with _golden_lock:
                _golden_running[request_id] = int(pid)
                cancel_before_execute = request_id in _golden_cancel_pending
                _golden_cancel_pending.discard(request_id)

            if cancel_before_execute:
                return JSONResponse({
                    "error": "쿼리 실행이 취소되었습니다.",
                    "cancelled": True,
                    "elapsed_ms": round((time.perf_counter() - started) * 1000, 2),
                })

            execute_started = time.perf_counter()
            result = conn.execute(text(sql_text))
            columns = []
            rows = []

            if result.returns_rows:
                columns = list(result.keys())
                for row in result.fetchall():
                    cleaned_row = []
                    for value in row:
                        if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
                            cleaned_row.append(None)
                        else:
                            cleaned_row.append(value)
                    rows.append(cleaned_row)
            else:
                columns = ["status"]
                rows = [["OK"]]

            elapsed_ms = round((time.perf_counter() - execute_started) * 1000, 2)

        body = {
            "columns": columns,
            "rows": rows,
            "elapsed_ms": elapsed_ms,
            "total_ms": round((time.perf_counter() - started) * 1000, 2),
        }
        return Response(
            content=json.dumps(body, ensure_ascii=False, default=str, allow_nan=False),
            media_type="application/json",
        )

    except Exception as e:
        message = str(e)
        cancelled = (
            "canceling statement due to user request" in message.lower()
            or "query canceled" in message.lower()
        )
        return JSONResponse({
            "error": "쿼리 실행이 취소되었습니다." if cancelled else message,
            "cancelled": cancelled,
            "elapsed_ms": round((time.perf_counter() - started) * 1000, 2),
        })
    finally:
        with _golden_lock:
            _golden_running.pop(request_id, None)
            _golden_cancel_pending.discard(request_id)




@router.get("/strategy", response_class=HTMLResponse)
def page_strategy(request: Request):
    return templates.TemplateResponse(
        request=request,
        name="strategy/strategy.html",
        context={},
    )











@router.get("/st_macd", response_class=HTMLResponse)
def page_st_macd(request: Request, mode: str = "buy"):
    return templates.TemplateResponse(
        request=request,
        name="strategy/st_macd.html",
        context={
            "strategy_title": "MACD 전략",
            "mode": mode,
        },
    )


@router.get("/st_macd_data")
def api_st_macd_data(mode: str = "buy", codes: str | None = Query(default=None)):
    if codes:
        code_list = [c.strip() for c in codes.split(",") if c.strip()]
        return db.select_macd_series_by_codes(code_list, limit_days=150)

    list_data = db.select_macd_strategy_stocks(mode=mode)
    return {
        "list_data": list_data,
        "json_ilbong": {},
    }

@router.get("/st_macd", response_class=HTMLResponse)
def page_st_macd(request: Request, mode: str = "buy"):
    return templates.TemplateResponse(
        request=request,
        name="strategy/st_macd.html",
        context={
            "strategy_title": "MACD 전략",
            "mode": mode,
        },
    )











@router.get("/st_hoga", response_class=HTMLResponse)
def page_st_hoga(request: Request, mode: str = "buy"):
    return templates.TemplateResponse(
        request=request,
        name="strategy/st_hoga.html",
        context={
            "strategy_title": "호가틱 전략",
            "st_id": "st_hoga",
            "mode": mode,
        },
    )


@router.get("/st_hoga_data")
def api_st_hoga_data(mode: str = "buy"):
    list_data = db.select_hoga_strategy_stocks(mode=mode)
    return {"list_data": list_data}









@router.get("/st_rsi", response_class=HTMLResponse)
def page_st_rsi(request: Request, mode: str = "buy"):
    return templates.TemplateResponse(
        request=request,
        name="strategy/st_rsi.html",
        context={
            "strategy_title": "RSI 전략",
            "st_id": "st_rsi",
            "mode": mode,
            "kospi": gwansim.get_kospi_stocks(),  # 추가
        },
    )


@router.get("/st_rsi_data")
def api_st_rsi_data(mode: str = "buy", codes: str | None = Query(default=None)):
    if codes:
        code_list = [c.strip() for c in codes.split(",") if c.strip()]
        return db.select_rsi_series_by_codes(code_list, limit_days=150)

    list_data = db.select_rsi_strategy_stocks(mode=mode)
    return {
        "list_data": list_data,
        "json_ilbong": {},
    }












@router.get("/st_bol", response_class=HTMLResponse)
def page_st_bol(request: Request, mode: str = "buy"):
    return templates.TemplateResponse(
        request=request,
        name="strategy/st_bol.html",
        context={
            "strategy_title": "볼린저밴드 전략",
            "st_id": "st_bol",
            "mode": mode,
        },
    )


@router.get("/st_bol_data")
def api_st_bol_data(mode: str = "buy", codes: str | None = Query(default=None)):
    if codes:
        code_list = [c.strip() for c in codes.split(",") if c.strip()]
        return db.select_bol_series_by_codes(code_list, limit_days=150)

    list_data = db.select_bol_strategy_stocks(mode=mode)
    return {
        "list_data": list_data,
        "json_ilbong": {},
    }



@router.get("/st_ilmok", response_class=HTMLResponse)
def page_st_ilmok(request: Request, mode: str = "buy"):
    return templates.TemplateResponse(
        request=request,
        name="strategy/st_ilmok.html",
        context={
            "strategy_title": "일목균형표 전략",
            "st_id": "st_ilmok",
            "mode": mode,
        },
    )


@router.get("/st_ilmok_data")
def api_st_ilmok_data(mode: str = "buy", codes: str | None = Query(default=None)):
    if codes:
        code_list = [c.strip() for c in codes.split(",") if c.strip()]
        return db.select_ilmok_series_by_codes(code_list, limit_days=150)

    list_data = db.select_ilmok_strategy_stocks(mode=mode)
    return {
        "list_data": list_data,
        "json_ilbong": {},
    }


@router.get("/st_vol", response_class=HTMLResponse)
def page_st_vol(request: Request, mode: str = "buy"):
    return templates.TemplateResponse(
        request=request,
        name="strategy/st_vol.html",
        context={
            "strategy_title": "거래량 전략",
            "st_id": "st_vol",
            "mode": mode,
        },
    )


@router.get("/st_vol_data")
def api_st_vol_data(mode: str = "buy", codes: str | None = Query(default=None)):
    if codes:
        code_list = [c.strip() for c in codes.split(",") if c.strip()]
        return db.select_vol_series_by_codes(code_list, limit_days=150)

    list_data = db.select_vol_strategy_stocks(mode=mode)
    return {
        "list_data": list_data,
        "json_ilbong": {},
    }



@router.get("/st_ma5", response_class=HTMLResponse)
def page_st_ma5(request: Request, mode: str = "buy"):
    return templates.TemplateResponse(
        request=request,
        name="strategy/st_ma5.html",
        context={
            "strategy_title": "5일선 전략",
            "st_id": "st_ma5",
            "mode": mode,
        },
    )


@router.get("/st_ma5_data")
def api_st_ma5_data(mode: str = "buy", codes: str | None = Query(default=None)):
    if codes:
        code_list = [c.strip() for c in codes.split(",") if c.strip()]
        return db.select_ma5_series_by_codes(code_list, limit_days=150)

    list_data = db.select_ma5_strategy_stocks(mode=mode)
    return {
        "list_data": list_data,
        "json_ilbong": {},
    }






@router.get("/st_ma20", response_class=HTMLResponse)
def page_st_ma20(request: Request, mode: str = "buy"):
    return templates.TemplateResponse(
        request=request,
        name="strategy/st_ma20.html",
        context={
            "strategy_title": "20일선 전략",
            "st_id": "st_ma20",
            "mode": mode,
        },
    )


@router.get("/st_ma20_data")
def api_st_ma20_data(mode: str = "buy", codes: str | None = Query(default=None)):
    if codes:
        code_list = [c.strip() for c in codes.split(",") if c.strip()]
        return db.select_ma20_series_by_codes(code_list, limit_days=150)

    list_data = db.select_ma20_strategy_stocks(mode=mode)
    return {
        "list_data": list_data,
        "json_ilbong": {},
    }




@router.get("/st_sales", response_class=HTMLResponse)
def page_st_sales(request: Request, mode: str = "buy"):
    return templates.TemplateResponse(
        request=request,
        name="strategy/st_sales.html",
        context={
            "strategy_title": "매출 전략",
            "st_id": "st_sales",
            "mode": mode,
        },
    )


@router.get("/st_sales_data")
def api_st_sales_data(mode: str = "buy", codes: str | None = Query(default=None)):
    if codes:
        code_list = [c.strip() for c in codes.split(",") if c.strip()]
        return db.select_sales_series_by_codes(code_list, limit_periods=8)

    list_data = db.select_sales_strategy_stocks(mode=mode)
    return {
        "list_data": list_data,
        "json_ilbong": {},
    }



@router.get("/st_salesqoq", response_class=HTMLResponse)
def page_st_salesqoq(request: Request, mode: str = "buy"):
    return templates.TemplateResponse(
        request=request,
        name="strategy/st_salesqoq.html",
        context={
            "strategy_title": "매출 QoQ 전략",
            "st_id": "st_salesqoq",
            "mode": mode,
        },
    )


@router.get("/st_salesqoq_data")
def api_st_salesqoq_data(mode: str = "buy", codes: str | None = Query(default=None)):
    if codes:
        code_list = [c.strip() for c in codes.split(",") if c.strip()]
        return db.select_salesqoq_series_by_codes(code_list, limit_periods=8)

    list_data = db.select_salesqoq_strategy_stocks(mode=mode)
    return {
        "list_data": list_data,
        "json_ilbong": {},
    }




@router.get("/st_sales_year", response_class=HTMLResponse)
def page_st_sales_year(request: Request, mode: str = "buy"):
    return templates.TemplateResponse(
        request=request,
        name="strategy/st_sales.html",
        context={
            "strategy_title": "매출·영업이익 전략 (연도)",
            "st_id": "st_sales",
            "mode": mode,
        },
    )


@router.get("/st_sales_data_year")
def api_st_sales_data_year(mode: str = "buy", codes: str | None = Query(default=None)):
    if codes:
        code_list = [c.strip() for c in codes.split(",") if c.strip()]
        return db.select_sales_series_by_codes_year(code_list, limit_periods=5)

    list_data = db.select_sales_strategy_stocks_year(mode=mode)
    return {
        "list_data": list_data,
        "json_ilbong": {},
    }







@router.get("/st_asset", response_class=HTMLResponse)
def page_st_asset(request: Request, mode: str = "buy"):
    return templates.TemplateResponse(
        request=request,
        name="strategy/st_asset.html",
        context={
            "strategy_title": "자산 전략",
            "st_id": "st_asset",
            "mode": mode,
        },
    )


@router.get("/st_asset_data")
def api_st_asset_data(mode: str = "buy", codes: str | None = Query(default=None)):
    if codes:
        code_list = [c.strip() for c in codes.split(",") if c.strip()]
        return db.select_asset_series_by_codes(code_list, limit_periods=8)

    list_data = db.select_asset_strategy_stocks(mode=mode)
    return {
        "list_data": list_data,
        "json_ilbong": {},
    }


@router.get("/st_cf", response_class=HTMLResponse)
def page_st_cf(request: Request, mode: str = "buy"):
    return templates.TemplateResponse(
        request=request,
        name="strategy/st_cf.html",
        context={
            "strategy_title": "현금흐름 전략",
            "st_id": "st_cf",
            "mode": mode,
        },
    )


@router.get("/st_cf_data")
def api_st_cf_data(mode: str = "buy", codes: str | None = Query(default=None)):
    if codes:
        code_list = [c.strip() for c in codes.split(",") if c.strip()]
        return db.select_cf_series_by_codes(code_list, limit_periods=8)

    list_data = db.select_cf_strategy_stocks(mode=mode)
    return {
        "list_data": list_data,
        "json_ilbong": {},
    }




@router.get("/st_eps", response_class=HTMLResponse)
def page_st_eps(request: Request, mode: str = "buy"):
    return templates.TemplateResponse(
        request=request,
        name="strategy/st_eps.html",
        context={
            "strategy_title": "EPS 전략",
            "st_id": "st_eps",
            "mode": mode,
        },
    )


@router.get("/st_eps_data")
def api_st_eps_data(mode: str = "buy", codes: str | None = Query(default=None)):
    if codes:
        code_list = [c.strip() for c in codes.split(",") if c.strip()]
        return db.select_eps_series_by_codes(code_list, limit_periods=8)

    list_data = db.select_eps_strategy_stocks(mode=mode)
    return {
        "list_data": list_data,
        "json_ilbong": {},
    }



@router.get("/st_epsqoq", response_class=HTMLResponse)
def page_st_epsqoq(request: Request, mode: str = "buy"):
    return templates.TemplateResponse(
        request=request,
        name="strategy/st_epsqoq.html",
        context={
            "strategy_title": "EPS QoQ 전략",
            "st_id": "st_epsqoq",
            "mode": mode,
        },
    )


@router.get("/st_epsqoq_data")
def api_st_epsqoq_data(mode: str = "buy", codes: str | None = Query(default=None)):
    if codes:
        code_list = [c.strip() for c in codes.split(",") if c.strip()]
        return db.select_epsqoq_series_by_codes(code_list, limit_periods=8)

    list_data = db.select_epsqoq_strategy_stocks(mode=mode)
    return {
        "list_data": list_data,
        "json_ilbong": {},
    }





@router.get("/st_margin", response_class=HTMLResponse)
def page_st_margin(request: Request, mode: str = "buy"):
    return templates.TemplateResponse(
        request=request,
        name="strategy/st_margin.html",
        context={
            "strategy_title": "영업이익률 전략",
            "st_id": "st_margin",
            "mode": mode,
        },
    )


@router.get("/st_margin_data")
def api_st_margin_data(mode: str = "buy", codes: str | None = Query(default=None)):
    if codes:
        code_list = [c.strip() for c in codes.split(",") if c.strip()]
        return db.select_margin_series_by_codes(code_list, limit_periods=8)

    list_data = db.select_margin_strategy_stocks(mode=mode)
    return {
        "list_data": list_data,
        "json_ilbong": {},
    }


@router.get("/st_roe", response_class=HTMLResponse)
def page_st_roe(request: Request, mode: str = "buy"):
    return templates.TemplateResponse(
        request=request,
        name="strategy/st_roe.html",
        context={
            "strategy_title": "ROE 전략",
            "st_id": "st_roe",
            "mode": mode,
        },
    )


@router.get("/st_roe_data")
def api_st_roe_data(mode: str = "buy", codes: str | None = Query(default=None)):
    if codes:
        code_list = [c.strip() for c in codes.split(",") if c.strip()]
        return db.select_roe_series_by_codes(code_list, limit_periods=8)

    list_data = db.select_roe_strategy_stocks(mode=mode)
    return {
        "list_data": list_data,
        "json_ilbong": {},
    }



@router.get("/st_dept", response_class=HTMLResponse)
def page_st_dept(request: Request, mode: str = "buy"):
    return templates.TemplateResponse(
        request=request,
        name="strategy/st_dept.html",
        context={
            "strategy_title": "부채비율 전략",
            "st_id": "st_dept",
            "mode": mode,
        },
    )


@router.get("/st_dept_data")
def api_st_dept_data(mode: str = "buy", codes: str | None = Query(default=None)):
    if codes:
        code_list = [c.strip() for c in codes.split(",") if c.strip()]
        return db.select_dept_series_by_codes(code_list, limit_periods=8)

    list_data = db.select_dept_strategy_stocks(mode=mode)
    return {
        "list_data": list_data,
        "json_ilbong": {},
    }


# ============================================================
# 지수 수집 API
# ============================================================

@router.post("/api/collect/jisu/start")
async def api_collect_jisu_start(request: Request):
    payload = await _read_payload(request)
    try:
        days = int(payload.get("days", 500))
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="수집 일수는 정수여야 합니다.")
    if not 1 <= days <= 500:
        raise HTTPException(status_code=400, detail="수집 일수는 1~500 사이여야 합니다.")
    result = collect.start_jisu_collection(days=days)
    if not result.get("success"):
        raise HTTPException(status_code=409, detail=result.get("message", "지수 수집을 시작하지 못했습니다."))
    return result


@router.get("/api/collect/jisu/stream")
async def api_collect_jisu_stream():
    async def event_stream():
        async for message in collect.subscribe_jisu():
            if message is None:
                yield ": keep-alive\n\n"
            else:
                yield f"data: {json.dumps(message, ensure_ascii=False)}\n\n"
    return StreamingResponse(
        event_stream(), media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@router.get("/api/collect/jisu/db-status")
def api_collect_jisu_db_status():
    rows = db.select_tb_jisu()
    by_code = {}
    for row in rows:
        code = str(row.get("code", ""))
        item = by_code.setdefault(code, {"count": 0, "last_date": None})
        item["count"] += 1
        date_value = row.get("date")
        if date_value is not None and (item["last_date"] is None or str(date_value) > str(item["last_date"])):
            item["last_date"] = date_value
    latest = max((v["last_date"] for v in by_code.values() if v["last_date"] is not None), default=None)
    return {"count": len(by_code), "latest_date": latest.strftime("%m-%d") if hasattr(latest, "strftime") else (str(latest)[5:10] if latest else None)}






# ============================================================
# MACD 백테스트
# ============================================================
# ============================================================
# MACD 백테스트
# ============================================================

@router.get("/back_macd", response_class=HTMLResponse)
def page_back_macd(request: Request):
    return templates.TemplateResponse(
        request=request,
        name="back/back_macd.html",
        context={}
    )


@router.get("/back_macd_data")
def api_back_macd_data(
    base_date: str = Query(...),
    mode: str = Query(default="buy")
):
    if not base_date.isdigit() or len(base_date) != 8:
        raise HTTPException(
            status_code=400,
            detail="기준일은 YYYYMMDD 형식으로 입력하세요."
        )

    if mode not in ("buy", "sell", "etc"):
        raise HTTPException(
            status_code=400,
            detail="잘못된 검색 조건입니다."
        )

    rows = back.back_macd(
        base_date=base_date,
        mode=mode
    )

    return {
        "base_date": base_date,
        "mode": mode,
        "count": len(rows),
        "list_data": _clean_records(rows)
    }


@router.get("/back_macd_detail")
def api_back_macd_detail(
    code: str = Query(...),
    base_date: str = Query(...),
    mode: str = Query(default="buy")
):
    if not base_date.isdigit() or len(base_date) != 8:
        raise HTTPException(
            status_code=400,
            detail="기준일은 YYYYMMDD 형식으로 입력하세요."
        )

    if mode not in ("buy", "sell", "etc"):
        raise HTTPException(
            status_code=400,
            detail="잘못된 검색 조건입니다."
        )

    code = str(code).zfill(6)

    # --------------------------------------------------------
    # 1. 백테스트 결과에서 해당 종목의 매매 정보 조회
    # --------------------------------------------------------
    back_rows = back.back_macd(
        base_date=base_date,
        mode=mode
    )

    trade_info = next(
        (
            row for row in back_rows
            if str(row.get("code", "")).zfill(6) == code
        ),
        None
    )

    entry_date = trade_info.get("entry_date") if trade_info else None
    hit_date = trade_info.get("hit_date") if trade_info else None

    # --------------------------------------------------------
    # 2. 기준일 당시 MACD
    # --------------------------------------------------------
    macd_data = db_back.select_back_macd_series(
        code=code,
        base_date=base_date,
        limit_days=150
    )

    # --------------------------------------------------------
    # 3. 기준일 당시 일봉
    # --------------------------------------------------------
    ilbong_data = db_back.select_back_ilbong_series(
        code=code,
        base_date=base_date,
        limit_days=150
    )

    # --------------------------------------------------------
    # 4. 진입일 이후 일봉 (익절/손절 확인용)
    # --------------------------------------------------------
    forward_ilbong_data = []

    if entry_date:
        forward_ilbong_data = db_back.select_back_forward_ilbong_series(
            code=code,
            entry_date=entry_date
        )

    # --------------------------------------------------------
    # 5. 현재까지 저장된 MACD (참고용)
    # --------------------------------------------------------
    # 진입일/청산일 마커가 현재 MACD 차트 범위 밖으로 빠지지 않도록
    # DB에 저장된 전체 MACD 시계열을 조회한다. 외부 API 호출 없음.
    current_macd = db_back.select_current_back_macd_series(code)

    return {
        "code": code,
        "base_date": base_date,

        "trade_info": _clean_records([trade_info])[0] if trade_info else None,
        "entry_date": str(entry_date) if entry_date else None,
        "hit_date": str(hit_date) if hit_date else None,

        "macd_data": _clean_records(macd_data),
        "ilbong_data": _clean_records(ilbong_data),
        "forward_ilbong_data": _clean_records(forward_ilbong_data),

        "current_macd": _clean_records(current_macd)
    }

