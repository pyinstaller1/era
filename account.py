"""한국투자증권 실전계좌 조회 모듈.

- key.py의 CONFIG 구조를 그대로 사용합니다.
- 실전계좌(hantu001, hantu002)만 조회합니다.
- 계좌 요약과 보유종목을 한 번의 잔고조회 API로 가져옵니다.
- 대주 잔고는 종목명 뒤에 (공매도)를 표시하고, 일반 보유종목은 종목명만 표시합니다.
- 조회 실패 시 이전 데이터나 임의의 정상 데이터를 반환하지 않습니다.
"""

from __future__ import annotations

import json
import queue
import re
import base64
import threading
import time
from datetime import datetime, timedelta
from decimal import Decimal, ROUND_DOWN
from pathlib import Path
from typing import Any

import requests
import websocket

from key import CONFIG


# H0STCNI0 주문·체결 통보 AES-256-CBC 복호화
def _decrypt_fill_notice(cipher_text: str, key: str, iv: str) -> str:
    """KIS 체결통보 Base64/AES-CBC 데이터를 UTF-8 문자열로 복호화합니다."""
    from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
    from cryptography.hazmat.primitives import padding

    encrypted = base64.b64decode(cipher_text)
    decryptor = Cipher(
        algorithms.AES(key.encode("utf-8")),
        modes.CBC(iv.encode("utf-8")),
    ).decryptor()
    padded = decryptor.update(encrypted) + decryptor.finalize()
    unpadder = padding.PKCS7(algorithms.AES.block_size).unpadder()
    plain = unpadder.update(padded) + unpadder.finalize()
    return plain.decode("utf-8")


def _parse_fill_notice(raw: str, key: str, iv: str) -> dict[str, Any] | None:
    """H0STCNI0 복호화 데이터(26개 필드)를 화면용 체결통보로 변환합니다."""
    plain = _decrypt_fill_notice(raw, key, iv)
    fields = plain.split("^")
    if len(fields) < 26:
        return None

    def number(index: int) -> int:
        try:
            return int(float(str(fields[index] or "0").replace(",", "")))
        except (TypeError, ValueError):
            return 0

    side_code = str(fields[4] or "").strip()  # 01=매도, 02=매수
    side_name = {"01": "매도", "02": "매수"}.get(side_code, "")
    fill_flag = str(fields[13] or "").strip()  # 2=체결, 1=접수
    stock_code = str(fields[8] or "").strip().zfill(6)

    return {
        "type": "fill_notice",
        "customer_id": str(fields[0] or "").strip(),
        "account_no": str(fields[1] or "").strip(),
        "order_no": str(fields[2] or "").strip(),
        "order_quantity": number(3),
        "side": side_code,
        "side_name": side_name,
        "order_type": str(fields[6] or "").strip(),
        "stock_code": stock_code,
        "execution_quantity": number(9),
        "execution_price": number(10),
        "execution_time": str(fields[11] or "").strip(),
        "is_rejected": str(fields[12] or "").strip() == "Y",
        "fill_flag": fill_flag,
        "is_fill": fill_flag == "2",
        "accept_flag": str(fields[14] or "").strip(),
        "branch_no": str(fields[15] or "").strip(),
        "credit_type": str(fields[22] or "").strip(),
        "loan_date": str(fields[23] or "").strip(),
        "stock_name": str(fields[24] or "").strip(),
        "order_price": number(25),
    }


# 한국투자증권 국내주식 잔고조회
BALANCE_URL = "/uapi/domestic-stock/v1/trading/inquire-balance"
BALANCE_TR_ID = "TTTC8434R"  # 실전

# 한국투자증권 매수가능금액 조회(주문가능현금)
POSSIBLE_ORDER_URL = "/uapi/domestic-stock/v1/trading/inquire-psbl-order"
POSSIBLE_ORDER_TR_ID = "TTTC8908R"  # 실전
TOKEN_URL = "/oauth2/tokenP"

# 화면의 계좌 콤보박스에 노출할 실전 계좌만 등록
ACCOUNT_IDS = ("hantu001", "hantu002")

_TIMEOUT = (5, 20)
_TOKEN_LOCK = threading.Lock()
_TOKEN_CACHE: dict[str, dict[str, Any]] = {}


def _now() -> datetime:
    return datetime.now()


def _account_config(account_id: str) -> dict[str, Any]:
    if account_id not in ACCOUNT_IDS:
        raise ValueError(f"지원하지 않는 계좌입니다: {account_id}")

    config = CONFIG.get(account_id)
    if not config:
        raise RuntimeError(f"key.py에 계좌 설정이 없습니다: {account_id}")

    if config.get("BROKER") != "kis":
        raise RuntimeError(f"한국투자증권 계좌 설정이 아닙니다: {account_id}")

    required = ("URL", "APP_KEY", "APP_SECRET", "CANO", "ACNT_PRDT_CD")
    missing = [key for key in required if not config.get(key)]

    if missing:
        raise RuntimeError(
            f"{account_id} 계좌 설정에 필수 항목이 없습니다: {', '.join(missing)}"
        )

    return config


def get_account_list() -> list[dict[str, str]]:
    """계좌 콤보박스용 계좌 목록을 반환합니다."""
    result = []

    for account_id in ACCOUNT_IDS:
        config = _account_config(account_id)

        account_number = f"{config['CANO']}-{config['ACNT_PRDT_CD']}"

        result.append({
            "account_id": account_id,
            "account_name": str(config.get("NAME", account_id)),
            "account_number": account_number,
        })

    return result


def _get_token(account_id: str, config: dict[str, Any]) -> str:
    """계좌별 접근토큰을 발급하거나 캐시에서 가져옵니다."""
    with _TOKEN_LOCK:
        cached = _TOKEN_CACHE.get(account_id)

        if cached and cached["expires_at"] > _now() + timedelta(seconds=60):
            return cached["access_token"]

        # 기존 토큰 파일이 유효하면 재사용
        token_file = Path(f"token_{account_id}.json")

        if token_file.exists():
            try:
                saved = json.loads(token_file.read_text(encoding="utf-8"))

                access_token = saved.get("access_token")
                expires_at_text = saved.get("expires_at")

                if access_token and expires_at_text:
                    expires_at = datetime.fromisoformat(expires_at_text)

                    if expires_at > _now() + timedelta(seconds=60):
                        _TOKEN_CACHE[account_id] = {
                            "access_token": access_token,
                            "expires_at": expires_at,
                        }
                        return access_token

            except (OSError, ValueError, TypeError, json.JSONDecodeError):
                pass

        response = requests.post(
            config["URL"].rstrip("/") + TOKEN_URL,
            headers={
                "content-type": "application/json; charset=utf-8"
            },
            json={
                "grant_type": "client_credentials",
                "appkey": config["APP_KEY"],
                "appsecret": config["APP_SECRET"],
            },
            timeout=_TIMEOUT,
        )

        response.raise_for_status()
        body = response.json()

        access_token = body.get("access_token")

        if not access_token:
            raise RuntimeError(
                f"{config.get('NAME', account_id)} 토큰 발급 실패: "
                f"{body.get('msg1', body)}"
            )

        expires_in = int(body.get("expires_in", 86400))
        expires_at = _now() + timedelta(seconds=expires_in)

        _TOKEN_CACHE[account_id] = {
            "access_token": access_token,
            "expires_at": expires_at,
        }

        # 토큰 파일 저장 실패는 API 조회 자체를 실패시키지 않음
        try:
            token_file.write_text(
                json.dumps(
                    {
                        "access_token": access_token,
                        "expires_at": expires_at.isoformat(),
                    },
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )
        except OSError:
            pass

        return access_token


def _to_number(value: Any) -> float:
    """증권사 응답의 숫자 문자열을 숫자로 변환합니다."""
    if value in (None, ""):
        return 0.0

    try:
        return float(str(value).replace(",", "").strip())
    except (TypeError, ValueError):
        return 0.0



def _response_body(response: requests.Response) -> dict[str, Any]:
    try:
        body = response.json()
        return body if isinstance(body, dict) else {"raw": body}
    except ValueError:
        return {"msg1": response.text[:1000]}


def _raise_kis_error(response: requests.Response, body: dict[str, Any], label: str = "KIS API") -> None:
    if response.status_code >= 400 or str(body.get("rt_cd", "0")) != "0":
        raise RuntimeError(
            f"{label} 오류 (HTTP {response.status_code}): "
            f"msg_cd={body.get('msg_cd', '')}, msg1={body.get('msg1', body)}"
        )


def _is_expired_token(response: requests.Response, body: dict[str, Any]) -> bool:
    return str(body.get("msg_cd", "")).strip() == "EGW00123"


def _invalidate_token(account_id: str, used_token: str) -> None:
    """만료 응답을 받은 토큰이 현재 캐시 토큰과 같을 때만 해당 계좌 토큰을 폐기합니다."""
    with _TOKEN_LOCK:
        cached = _TOKEN_CACHE.get(account_id)
        if cached and cached.get("access_token") == used_token:
            _TOKEN_CACHE.pop(account_id, None)
            try:
                Path(f"token_{account_id}.json").unlink(missing_ok=True)
            except OSError:
                pass


def _kis_request(
    account_id: str, method: str, path: str, *,
    params: dict[str, Any] | None = None, body: dict[str, Any] | None = None,
    tr_id: str = "", tr_cont: str = "", retry_expired_read: bool = True,
) -> tuple[dict[str, Any], requests.Response]:
    """계좌별 토큰으로 REST 호출. 조회(GET)만 만료 토큰이면 1회 재발급 후 재시도합니다."""
    config = _account_config(account_id)
    url = config["URL"].rstrip("/") + path
    method = method.upper()

    expired_token_retried = False
    balance_limit_retried = False

    # GET 조회는 토큰 만료 재시도와 잔고조회 초당 호출 제한 재시도를
    # 각각 최대 1회 허용합니다. 주문(POST)은 재전송하지 않습니다.
    for _ in range(3 if method == "GET" and retry_expired_read else 1):
        token = _get_token(account_id, config)
        headers = {
            "content-type": "application/json; charset=utf-8",
            "authorization": f"Bearer {token}",
            "appkey": config["APP_KEY"],
            "appsecret": config["APP_SECRET"],
            "custtype": "P",
        }
        if tr_id:
            headers["tr_id"] = tr_id
        if tr_cont:
            headers["tr_cont"] = tr_cont

        if method == "POST":
            response = requests.post(url, headers=headers, json=body or {}, timeout=_TIMEOUT)
        else:
            response = requests.get(url, headers=headers, params=params or {}, timeout=_TIMEOUT)

        result = _response_body(response)
        if (
            _is_expired_token(response, result)
            and method == "GET"
            and retry_expired_read
            and not expired_token_retried
        ):
            expired_token_retried = True
            _invalidate_token(account_id, token)
            continue

        if (
            method == "GET"
            and path == BALANCE_URL
            and str(result.get("msg_cd", "")).strip() == "EGW00215"
            and not balance_limit_retried
        ):
            balance_limit_retried = True
            time.sleep(1)
            continue

        _raise_kis_error(response, result, path)
        return result, response

    raise RuntimeError("잔고조회 재시도 후에도 응답을 받지 못했습니다.")

def _first_value(data: dict[str, Any], *keys: str) -> float:
    for key in keys:
        if key in data and data[key] not in (None, ""):
            return _to_number(data[key])

    return 0.0


def _normalize_summary(raw: dict[str, Any]) -> dict[str, float]:
    """KIS output2를 화면 공통 계좌 요약 형식으로 변환합니다."""

    total_buy = _first_value(
        raw, "pchs_amt_smtl_amt", "tot_pchs_amt"
    )

    total_eval = _first_value(
        raw, "evlu_amt_smtl_amt", "tot_evlu_amt"
    )

    profit_loss = _first_value(
        raw, "evlu_pfls_smtl_amt", "tot_evlu_pfls_amt"
    )

    deposit = _first_value(raw, "dnca_tot_amt")

    estimated_asset = _first_value(
        raw, "nass_amt", "tot_evlu_amt"
    )

    profit_rate_raw = raw.get("tot_evlu_pfls_rt")

    if profit_rate_raw in (None, ""):
        profit_rate_raw = raw.get("evlu_pfls_rt")

    if profit_rate_raw in (None, ""):
        profit_rate = (
            profit_loss / total_buy * 100
            if total_buy else 0.0
        )
    else:
        profit_rate = _to_number(profit_rate_raw)

    return {
        "total_buy_amount": total_buy,
        "total_eval_amount": total_eval,
        "total_profit_loss": profit_loss,
        "deposit": deposit,
        "estimated_asset": estimated_asset,
        "total_profit_rate": profit_rate,
    }


def _normalize_holding(item: dict[str, Any]) -> dict[str, Any]:
    """KIS output1 보유종목을 화면 공통 형식으로 변환합니다."""

    quantity = _first_value(item, "hldg_qty")
    buy_price = _first_value(item, "pchs_avg_pric")
    current_price = _first_value(item, "prpr")
    buy_amount = _first_value(item, "pchs_amt")
    eval_amount = _first_value(item, "evlu_amt")
    profit_loss = _first_value(item, "evlu_pfls_amt")

    # 거래구분명이 유통대주인 종목만 공매도로 표시
    trade_type = str(item.get("trad_dvsn_name", "")).strip()

    profit_rate_value = item.get("evlu_pfls_rt")

    if trade_type == "유통대주":
        # 대주(공매도)는 매도대금에서 현재가 기준 상환 평가금액을 뺍니다.
        # 주가가 오르면 평가손실(-), 내리면 평가이익(+)이 됩니다.
        if buy_amount or eval_amount:
            profit_loss = buy_amount - eval_amount
        else:
            profit_loss = -profit_loss
        profit_rate = (
            profit_loss / buy_amount * 100
            if buy_amount else 0.0
        )
    elif profit_rate_value in (None, ""):
        profit_rate = (
            profit_loss / buy_amount * 100
            if buy_amount else 0.0
        )
    else:
        profit_rate = _to_number(profit_rate_value)

    stock_name = str(item.get("prdt_name", "")).strip()

    if trade_type == "유통대주":
        stock_name = f"{stock_name}(공매도)"

    return {
        "stock_code": str(item.get("pdno", "")).strip(),
        "stock_name": stock_name,
        "trade_type": trade_type,
        "holding_quantity": quantity,
        "buy_price": buy_price,
        "current_price": current_price,
        "buy_amount": buy_amount,
        "eval_amount": eval_amount,
        "profit_loss": profit_loss,
        "profit_rate": profit_rate,
        "sellable_quantity": _first_value(item, "ord_psbl_qty"),
        # 대주 상환 시 필요한 대출일자
        "loan_date": str(item.get("loan_dt") or item.get("loan_date") or "").strip(),
    }


def _get_orderable_cash(account_id: str, stock_code: str) -> float:
    """매수가능조회 API의 주문가능현금(ord_psbl_cash)을 반환합니다.

    API 필수 종목코드는 해당 계좌의 실제 보유종목 중 첫 번째 종목을 사용합니다.
    시장가 조회이므로 ORD_UNPR은 공란으로 전달합니다.
    """
    if not stock_code:
        raise RuntimeError(
            "주문가능현금 조회에 사용할 보유종목이 없습니다. "
            "inquire-psbl-order API의 PDNO 필수값을 채울 수 없습니다."
        )

    config = _account_config(account_id)
    params = {
        "CANO": config["CANO"],
        "ACNT_PRDT_CD": config["ACNT_PRDT_CD"],
        "PDNO": str(stock_code).strip().zfill(6),
        "ORD_UNPR": "",
        "ORD_DVSN": "01",
        "CMA_EVLU_AMT_ICLD_YN": "N",
        "OVRS_ICLD_YN": "N",
    }
    body, _ = _kis_request(
        account_id, "GET", POSSIBLE_ORDER_URL,
        tr_id=POSSIBLE_ORDER_TR_ID, params=params,
        retry_expired_read=True,
    )
    output = body.get("output") or {}
    if isinstance(output, list):
        output = output[0] if output else {}
    if not isinstance(output, dict) or output.get("ord_psbl_cash") in (None, ""):
        raise RuntimeError("매수가능조회 응답에 ord_psbl_cash 값이 없습니다.")
    return _to_number(output["ord_psbl_cash"])


def get_account_balance(account_id: str) -> dict[str, Any]:
    """선택한 계좌의 요약정보와 보유종목을 조회합니다.

    성공 시 success=True와 account/holdings를 반환합니다.
    실패 시 success=False와 error를 반환하며,
    기존 잔고를 대신 반환하지 않습니다.
    """

    try:
        config = _account_config(account_id)
        params = {
            "CANO": config["CANO"],
            "ACNT_PRDT_CD": config["ACNT_PRDT_CD"],
            "AFHR_FLPR_YN": "N",
            "OFL_YN": "",
            "INQR_DVSN": "02",
            "UNPR_DVSN": "01",
            "FUND_STTL_ICLD_YN": "N",
            "FNCG_AMT_AUTO_RDPT_YN": "N",
            "PRCS_DVSN": "00",
            "CTX_AREA_FK100": "",
            "CTX_AREA_NK100": "",
        }
        body, _ = _kis_request(
            account_id, "GET", BALANCE_URL, tr_id=BALANCE_TR_ID, params=params,
            retry_expired_read=True,
        )

        output1 = body.get("output1") or []
        output2 = body.get("output2") or {}

        if isinstance(output2, list):
            output2 = output2[0] if output2 else {}

        if not isinstance(output2, dict):
            output2 = {}

        holdings = [
            _normalize_holding(item)
            for item in output1
            if isinstance(item, dict)
        ]

        # 보유수량이 0인 종목은 잔고 화면에서 제외합니다.
        # 대주 상환 완료 후 잔량 0으로 남는 종목 행도 함께 제거됩니다.
        holdings = [
            item for item in holdings
            if item["stock_code"] and item["holding_quantity"] > 0
        ]

        # 현금은 매수가능조회 응답의 주문가능현금(ord_psbl_cash)을 그대로 사용합니다.
        # 해당 API의 PDNO 필수값은 계좌의 실제 보유종목을 기준으로 조회합니다.
        orderable_cash = None
        orderable_cash_error = None
        try:
            query_stock_code = holdings[0]["stock_code"] if holdings else ""
            orderable_cash = _get_orderable_cash(account_id, query_stock_code)
        except Exception as cash_exc:
            orderable_cash_error = str(cash_exc)

        account_summary = _normalize_summary(output2)

        # output2의 계좌 합계 손익에도 대주 종목의 손익 방향을 반영합니다.
        # API 합계에서 기존 대주 손익을 빼고, 매도대금-평가금액 기준 손익을 더합니다.
        short_profit_adjustment = 0.0
        for raw_item in output1:
            if not isinstance(raw_item, dict):
                continue
            if str(raw_item.get("trad_dvsn_name", "")).strip() != "유통대주":
                continue

            raw_profit = _first_value(raw_item, "evlu_pfls_amt")
            short_buy_amount = _first_value(raw_item, "pchs_amt")
            short_eval_amount = _first_value(raw_item, "evlu_amt")
            if short_buy_amount or short_eval_amount:
                corrected_profit = short_buy_amount - short_eval_amount
            else:
                corrected_profit = -raw_profit
            short_profit_adjustment += corrected_profit - raw_profit

        if short_profit_adjustment:
            account_summary["total_profit_loss"] += short_profit_adjustment
            account_summary["total_profit_rate"] = (
                account_summary["total_profit_loss"]
                / account_summary["total_buy_amount"] * 100
                if account_summary["total_buy_amount"] else 0.0
            )

        account_summary["cash"] = orderable_cash

        return {
            "success": True,
            "account_id": account_id,
            "account_name": str(config.get("NAME", account_id)),
            "account": account_summary,
            "holdings": holdings,
            "cash_error": orderable_cash_error,
            "last_updated": _now().isoformat(timespec="seconds"),
            "error": None,
        }

    except Exception as exc:
        return {
            "success": False,
            "account_id": account_id,
            "account_name": CONFIG.get(account_id, {}).get(
                "NAME", account_id
            ),
            "account": None,
            "holdings": [],
            "last_updated": None,
            "error": str(exc),
        }


def get_all_accounts_balance() -> list[dict[str, Any]]:
    """등록된 한국투자증권 실전계좌의 잔고를 각각 조회합니다."""
    return [
        get_account_balance(account_id)
        for account_id in ACCOUNT_IDS
    ]


def _kis_rest(
    account_id: str,
    method: str,
    path: str,
    tr_id: str,
    *,
    params: dict[str, Any] | None = None,
    body: dict[str, Any] | None = None,
    tr_cont: str = "",
) -> tuple[dict[str, Any], requests.Response]:
    """계좌별 인증정보로 호출하며 GET 조회만 만료 토큰에 한해 1회 재시도합니다.

    POST 주문/정정/취소는 응답 불명확 시 중복 실행 위험이 있어 자동 재전송하지 않습니다.
    """
    return _kis_request(
        account_id, method, path, params=params, body=body,
        tr_id=tr_id, tr_cont=tr_cont, retry_expired_read=True,
    )


def _normalize_order(item: dict[str, Any]) -> dict[str, Any]:
    """KIS 일별 주문체결조회 output1을 화면 공통 형식으로 변환합니다."""
    qty = _first_value(item, "ord_qty")
    filled_qty = _first_value(item, "tot_ccld_qty", "ccld_qty")
    remain_qty = _first_value(item, "rmn_qty", "nccs_qty")
    if remain_qty <= 0 and qty > filled_qty:
        remain_qty = qty - filled_qty
    side_code = str(item.get("sll_buy_dvsn_cd") or "").strip()
    side_name = str(item.get("sll_buy_dvsn_cd_name") or "").strip()
    if not side_name:
        side_name = "매도" if side_code == "01" else "매수" if side_code == "02" else ""
    original_order_no = str(item.get("orgn_odno") or "").strip()
    credit_type = str(item.get("crdt_type") or item.get("crdt_type_cd") or item.get("crdt_cls") or item.get("credit_type") or "").strip()
    credit_type_name = str(item.get("crdt_type_name") or item.get("crdt_type_nm") or item.get("credit_type_name") or "").strip()
    order_division_name = str(item.get("ord_dvsn_cd_name") or item.get("ord_dvsn_name") or item.get("ord_dvsn_nm") or "").strip()
    trade_division_name = str(item.get("trad_dvsn_name") or item.get("trde_dvsn_name") or "").strip()
    return {
        "order_date": str(item.get("ord_dt") or "").strip(),
        "order_time": str(item.get("ord_tmd") or "").strip(),
        "execution_time": str(item.get("ord_tmd") or "").strip(),
        "stock_code": str(item.get("pdno") or "").strip(),
        "stock_name": str(item.get("prdt_name") or item.get("hts_kor_isnm") or "").strip(),
        "side": side_code, "side_name": side_name,
        "order_price": _first_value(item, "ord_unpr"),
        "order_quantity": qty, "execution_price": _first_value(item, "avg_prvs", "ccld_unpr"),
        "execution_quantity": filled_qty,
        "execution_amount": _first_value(item, "tot_ccld_amt", "ccld_amt"),
        "unfilled_quantity": remain_qty,
        "order_no": str(item.get("odno") or "").strip(),
        # 체결별 식별자(응답 필드명이 다른 경우를 함께 수용)
        "execution_no": str(
            item.get("cntr_no") or item.get("ccld_no") or item.get("ccld_seq") or
            item.get("execution_no") or item.get("exec_no") or item.get("fill_no") or ""
        ).strip(),
        "original_order_no": original_order_no,
        "is_revised": bool(original_order_no and original_order_no.strip("0")),
        "order_branch": str(item.get("ord_gno_brno") or item.get("krx_fwdg_ord_orgno") or "").strip(),
        "order_division": str(item.get("ord_dvsn_cd") or item.get("ord_dvsn") or "00").strip(),
        "order_division_name": order_division_name,
        "exchange_code": str(item.get("excg_id_dvsn_cd") or "SOR").strip(),
        "credit_type": credit_type, "credit_type_name": credit_type_name,
        "trade_type_name": trade_division_name,
        "loan_date": str(item.get("loan_dt") or "").strip(),
        "raw_order_fields": {key: item.get(key) for key in (
            "odno", "orgn_odno", "ord_qty", "tot_ccld_qty", "rmn_qty",
            "sll_buy_dvsn_cd", "sll_buy_dvsn_cd_name", "crdt_type",
            "crdt_type_cd", "crdt_type_name", "ord_dvsn_cd_name",
            "trad_dvsn_name", "loan_dt", "cntr_no", "ccld_no", "ccld_seq",
            "execution_no", "exec_no", "fill_no"
        ) if key in item},
    }


# 국내주식 온라인 매매 비용 계산 기준
# 뱅키스 증권사 수수료 + 유관기관 수수료
KIS_ONLINE_FEE_RATE = Decimal("0.000176923")  # 0.0176923%
# 매도 제세금 합계(증권거래세 + 농어촌특별세 포함)
# 2021~2026년 코스피·코스닥 일반 상장주식은 시장별 세목 구성은 달라도 합계 세율이 동일합니다.
def _transaction_tax_rate(order_date: str) -> Decimal:
    date_text = re.sub(r"[^0-9]", "", str(order_date or ""))
    year = int(date_text[:4]) if len(date_text) >= 4 else 0
    if year >= 2026:
        return Decimal("0.0020")
    if year == 2025:
        return Decimal("0.0015")
    if year == 2024:
        return Decimal("0.0018")
    if year == 2023:
        return Decimal("0.0020")
    if year in (2021, 2022):
        return Decimal("0.0023")
    return Decimal("0")


def _floor_won(value: Decimal) -> int:
    return int(value.quantize(Decimal("1"), rounding=ROUND_DOWN))


def _is_short_open_order(order: dict[str, Any]) -> bool:
    """대주매도(공매도)는 거래구분명의 '유대신규' 접두어로 판별합니다.

    정정 주문인 '유대신규정정*'도 대주매도로 분류합니다.
    side 코드나 신용유형 코드와 조합하지 않습니다.
    """
    side_name = str(
        order.get("side_name")
        or order.get("sll_buy_dvsn_cd_name")
        or ""
    ).strip()
    return side_name.startswith("유대신규")


def _is_short_cover_order(order: dict[str, Any]) -> bool:
    """대주매수(상환)는 거래구분명의 '유대상환' 접두어로 판별합니다.

    정정 주문인 '유대상환정정*'도 대주매수(상환)로 분류합니다.
    side 코드나 신용유형 코드와 조합하지 않습니다.
    """
    side_name = str(
        order.get("side_name")
        or order.get("sll_buy_dvsn_cd_name")
        or ""
    ).strip()
    return side_name.startswith("유대상환")


def get_account_period_profit(
    account_id: str,
    start_date: str,
    end_date: str,
    filled_orders: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """일반 매매와 대주 거래를 각각 FIFO로 대응해 실현손익을 계산합니다.

    체결조회 응답의 sll_buy_dvsn_cd_name(정규화 후 side_name) 접두어를 기준으로
    유대신규 및 유대신규정정은 대주매도, 유대상환 및 유대상환정정은
    대주매수로 분류합니다. 일반 매수·매도는 side 코드로 구분합니다.
    미상환 대주 잔량은 실현손익 오류로 처리하지 않습니다.
    """
    _account_config(account_id)
    datetime.strptime(start_date, "%Y-%m-%d")
    datetime.strptime(end_date, "%Y-%m-%d")

    orders = [
        item for item in (filled_orders or [])
        if isinstance(item, dict)
        and int(_to_number(item.get("execution_quantity"))) > 0
        and str(item.get("side") or "").strip() in ("01", "02")
    ]
    orders.sort(key=lambda item: (
        str(item.get("order_date") or ""),
        str(item.get("execution_time") or item.get("order_time") or ""),
        str(item.get("order_no") or ""),
    ))

    # 조회 시작일 이전 체결은 보유 원가/대주 잔량을 구성하는 데만 사용합니다.
    # 과거 거래의 실현손익은 이번 조회기간 합계에 포함하지 않습니다.
    start_key = start_date.replace("-", "")
    history_orders = [
        item for item in orders
        if str(item.get("order_date") or "").replace("-", "") < start_key
    ]
    orders = [
        item for item in orders
        if start_key <= str(item.get("order_date") or "").replace("-", "") <= end_date.replace("-", "")
    ]

    buy_lots: dict[str, list[dict[str, Any]]] = {}
    short_lots: dict[str, list[dict[str, Any]]] = {}
    total_fee = 0
    total_tax = 0
    realized_gross = Decimal("0")
    realized_buy_cost = Decimal("0")
    unmatched_sell_qty = 0
    unmatched_repay_qty = 0

    # 조회기간 이전의 체결로 현재 남아 있는 일반매수·대주매도 잔량을 복원합니다.
    for order in history_orders:
        code = str(order.get("stock_code") or "").strip()
        qty = int(_to_number(order.get("execution_quantity")))
        if not code or qty <= 0:
            continue

        amount = Decimal(str(order.get("execution_amount") or 0))
        if amount <= 0:
            amount = Decimal(str(order.get("execution_price") or 0)) * qty
        fee = _floor_won(amount * KIS_ONLINE_FEE_RATE)
        side = str(order.get("side") or "").strip()

        if _is_short_open_order(order):
            tax = _floor_won(amount * _transaction_tax_rate(order.get("order_date", "")))
            short_lots.setdefault(code, []).append({
                "quantity": qty,
                "unit_proceeds": amount / Decimal(qty),
                "unit_open_fee": Decimal(fee) / Decimal(qty),
                "unit_open_tax": Decimal(tax) / Decimal(qty),
            })
        elif _is_short_cover_order(order):
            remaining = qty
            lots = short_lots.setdefault(code, [])
            while remaining > 0 and lots:
                lot = lots[0]
                matched_qty = min(remaining, int(lot["quantity"]))
                lot["quantity"] -= matched_qty
                remaining -= matched_qty
                if lot["quantity"] <= 0:
                    lots.pop(0)
        elif side == "02":
            buy_lots.setdefault(code, []).append({
                "quantity": qty,
                "unit_cost": (amount + Decimal(fee)) / Decimal(qty),
            })
        else:
            remaining = qty
            lots = buy_lots.setdefault(code, [])
            while remaining > 0 and lots:
                lot = lots[0]
                matched_qty = min(remaining, int(lot["quantity"]))
                lot["quantity"] -= matched_qty
                remaining -= matched_qty
                if lot["quantity"] <= 0:
                    lots.pop(0)

    for order in orders:
        code = str(order.get("stock_code") or "").strip()
        if not code:
            continue

        qty = int(_to_number(order.get("execution_quantity")))
        if qty <= 0:
            continue

        amount = Decimal(str(order.get("execution_amount") or 0))
        if amount <= 0:
            amount = Decimal(str(order.get("execution_price") or 0)) * qty

        fee = _floor_won(amount * KIS_ONLINE_FEE_RATE)
        side = str(order.get("side") or "").strip()
        # 대주 거래는 거래구분명 접두어로 먼저 판별합니다.
        # 정정 여부와 관계없이 유대신규*는 대주매도,
        # 유대상환*은 대주매수(상환)입니다.
        is_short_open = _is_short_open_order(order)
        is_short_cover = _is_short_cover_order(order)

        # 대주매도(유대신규 및 정정): 일반 FIFO에서 제외하고 별도 보관.
        if is_short_open:
            tax = _floor_won(amount * _transaction_tax_rate(order.get("order_date", "")))
            short_lots.setdefault(code, []).append({
                "quantity": qty,
                "unit_proceeds": amount / Decimal(qty),
                "unit_open_fee": Decimal(fee) / Decimal(qty),
                "unit_open_tax": Decimal(tax) / Decimal(qty),
            })
            continue

        # 대주매수(유대상환 및 정정): 대주매도 잔량과 FIFO 대응되는 수량만 반영.
        if is_short_cover:
            remaining = qty
            lots = short_lots.setdefault(code, [])
            while remaining > 0 and lots:
                lot = lots[0]
                matched_qty = min(remaining, int(lot["quantity"]))
                cover_amount = amount / Decimal(qty) * matched_qty
                cover_fee = _floor_won(Decimal(fee) * matched_qty / Decimal(qty))
                opening_fee = _floor_won(lot["unit_open_fee"] * matched_qty)
                opening_tax = _floor_won(lot["unit_open_tax"] * matched_qty)
                # 현금흐름 부호 기준:
                # 대주매도 대금은 -1을 곱해 음수, 대주상환 대금은 양수로 처리합니다.
                # 두 현금흐름 합계의 반대 부호가 공매도 매매손익입니다.
                short_sell_cashflow = -(lot["unit_proceeds"] * matched_qty)
                cover_buy_cashflow = cover_amount
                realized_gross += -(short_sell_cashflow + cover_buy_cashflow)
                realized_buy_cost += -short_sell_cashflow
                total_fee += cover_fee + opening_fee
                total_tax += opening_tax
                lot["quantity"] -= matched_qty
                remaining -= matched_qty
                if lot["quantity"] <= 0:
                    lots.pop(0)
            if remaining:
                unmatched_repay_qty += remaining
            continue

        # 일반 현금 매매
        total_fee += fee
        if side == "02":
            unit_cost = (amount + Decimal(fee)) / Decimal(qty)
            buy_lots.setdefault(code, []).append({
                "quantity": qty,
                "unit_cost": unit_cost,
            })
            continue

        tax = _floor_won(amount * _transaction_tax_rate(order.get("order_date", "")))
        total_tax += tax
        remaining = qty
        lots = buy_lots.setdefault(code, [])
        while remaining > 0 and lots:
            lot = lots[0]
            matched_qty = min(remaining, int(lot["quantity"]))
            matched_cost = lot["unit_cost"] * matched_qty
            realized_buy_cost += matched_cost
            realized_gross += (
                (amount / Decimal(qty)) * matched_qty
                - lot["unit_cost"] * matched_qty
            )
            lot["quantity"] -= matched_qty
            remaining -= matched_qty
            if lot["quantity"] <= 0:
                lots.pop(0)
        if remaining:
            unmatched_sell_qty += remaining

    errors = []
    if unmatched_sell_qty:
        errors.append(f"조회기간 내 매수 이력이 없는 일반 매도 잔량 {unmatched_sell_qty}주")
    if unmatched_repay_qty:
        errors.append(f"대응하는 대주매도 이력이 없는 대주매수(상환) {unmatched_repay_qty}주")

    if errors:
        return {
            "success": True,
            "realized_profit": None,
            "realized_rate": None,
            "realized_buy_cost": _floor_won(realized_buy_cost),
            "fee": total_fee,
            "tax": total_tax,
            "loan_interest": 0,
            "buy_amount": sum(
                _to_number(x.get("execution_price")) * _to_number(x.get("execution_quantity"))
                for x in orders if str(x.get("side") or "") == "02"
            ),
            "sell_amount": sum(
                _to_number(x.get("execution_price")) * _to_number(x.get("execution_quantity"))
                for x in orders if str(x.get("side") or "") == "01"
            ),
            "detail_count": len(orders),
            "error": "실현손익을 확정할 수 없습니다: " + ", ".join(errors) + ".",
        }

    realized_profit = _floor_won(realized_gross) - total_fee - total_tax
    realized_rate = (
        float(Decimal(realized_profit) / realized_buy_cost * Decimal("100"))
        if realized_buy_cost > 0 else None
    )
    return {
        "success": True,
        "realized_profit": realized_profit,
        "realized_rate": realized_rate,
        "realized_buy_cost": _floor_won(realized_buy_cost),
        "fee": total_fee,
        "tax": total_tax,
        "loan_interest": 0,
        "buy_amount": sum(
            _to_number(x.get("execution_price")) * _to_number(x.get("execution_quantity"))
            for x in orders if str(x.get("side") or "") == "02"
        ),
        "sell_amount": sum(
            _to_number(x.get("execution_price")) * _to_number(x.get("execution_quantity"))
            for x in orders if str(x.get("side") or "") == "01"
        ),
        "detail_count": len(orders),
        "error": None,
    }


def get_account_orders(
    account_id: str,
    start_date: str | None = None,
    end_date: str | None = None,
) -> dict[str, Any]:
    """지정한 기간의 체결·미체결 주문을 조회합니다."""
    try:
        config = _account_config(account_id)
        today = _now().date()
        end = datetime.strptime(end_date, "%Y-%m-%d").date() if end_date else today
        start = datetime.strptime(start_date, "%Y-%m-%d").date() if start_date else end
        if start > end:
            raise ValueError("시작일은 종료일보다 늦을 수 없습니다.")
        if end > today:
            raise ValueError("종료일은 오늘 이후로 지정할 수 없습니다.")
        result_by_status: dict[str, list[dict[str, Any]]] = {"filled": [], "unfilled": []}

        history_start = start - timedelta(days=365)
        for status, ccld_dvsn in (("filled", "01"), ("unfilled", "02")):
            fk100 = nk100 = ""
            tr_cont = ""
            request_start = history_start if status == "filled" else start
            for _ in range(100):
                params = {
                    "CANO": config["CANO"],
                    "ACNT_PRDT_CD": config["ACNT_PRDT_CD"],
                    "INQR_STRT_DT": request_start.strftime("%Y%m%d"),
                    "INQR_END_DT": end.strftime("%Y%m%d"),
                    "SLL_BUY_DVSN_CD": "00",
                    "PDNO": "",
                    "CCLD_DVSN": ccld_dvsn,
                    "INQR_DVSN": "00",
                    "INQR_DVSN_3": "00",
                    "ORD_GNO_BRNO": "",
                    "ODNO": "",
                    "INQR_DVSN_1": "",
                    "CTX_AREA_FK100": fk100,
                    "CTX_AREA_NK100": nk100,
                    "EXCG_ID_DVSN_CD": "ALL",
                }
                data, response = _kis_rest(
                    account_id, "GET",
                    "/uapi/domestic-stock/v1/trading/inquire-daily-ccld",
                    "TTTC0081R", params=params, tr_cont=tr_cont,
                )

                rows = data.get("output1") or []
                normalized_rows = [
                    _normalize_order(row) for row in rows if isinstance(row, dict)
                ]
                result_by_status[status].extend(normalized_rows)
                fk100 = str(data.get("ctx_area_fk100") or "")
                nk100 = str(data.get("ctx_area_nk100") or "")
                response_tr_cont = str(response.headers.get("tr_cont", "")).strip().upper()
                if response_tr_cont not in ("M", "F") or not (fk100 or nk100):
                    break
                # KIS는 응답에서 M/F로 다음 페이지 존재를 알리고,
                # 다음 요청에는 연속조회 요청값 N을 전달해야 합니다.
                tr_cont = "N"

        try:
            profit = get_account_period_profit(
                account_id,
                start.strftime("%Y-%m-%d"),
                end.strftime("%Y-%m-%d"),
                result_by_status["filled"],
            )
        except Exception as profit_exc:
            profit = {
                "success": False,
                "realized_profit": None,
                "fee": None,
                "tax": None,
                "loan_interest": None,
                "error": str(profit_exc),
            }

        # 체결 목록 표시는 사용자가 선택한 기간으로 제한합니다.
        result_by_status["filled"] = [
            item for item in result_by_status["filled"]
            if start.strftime("%Y%m%d") <= str(item.get("order_date") or "").replace("-", "") <= end.strftime("%Y%m%d")
        ]

        return {
            "success": True,
            "account_id": account_id,
            "filled": result_by_status["filled"],
            "unfilled": result_by_status["unfilled"],
            "profit": profit,
            "error": None,
        }
    except Exception as exc:
        return {
            "success": False, "account_id": account_id,
            "filled": [], "unfilled": [], "error": str(exc),
        }


def _get_order_rejection_status(
    account_id: str, order_no: str, stock_code: str, order_date: str | None = None
) -> dict[str, Any] | None:
    """주문번호로 전체 주문(CCLD_DVSN=00)을 조회해 실제 거절 여부를 확인합니다."""
    config = _account_config(account_id)
    query_date = order_date or _now().strftime("%Y%m%d")
    params = {
        "CANO": config["CANO"],
        "ACNT_PRDT_CD": config["ACNT_PRDT_CD"],
        "INQR_STRT_DT": query_date,
        "INQR_END_DT": query_date,
        "SLL_BUY_DVSN_CD": "00",
        "PDNO": stock_code,
        "CCLD_DVSN": "00",
        "INQR_DVSN": "00",
        "INQR_DVSN_3": "00",
        "ORD_GNO_BRNO": "",
        "ODNO": order_no,
        "INQR_DVSN_1": "",
        "CTX_AREA_FK100": "",
        "CTX_AREA_NK100": "",
        "EXCG_ID_DVSN_CD": "ALL",
    }
    data, _ = _kis_rest(
        account_id, "GET",
        "/uapi/domestic-stock/v1/trading/inquire-daily-ccld",
        "TTTC0081R", params=params,
    )
    for row in data.get("output1") or []:
        if not isinstance(row, dict) or str(row.get("odno") or "").strip() != order_no:
            continue
        try:
            rejected_qty = int(float(str(row.get("rjct_qty") or "0")))
        except (TypeError, ValueError):
            rejected_qty = 0
        side_name = str(row.get("sll_buy_dvsn_cd_name") or "").strip()
        if rejected_qty > 0 or "거부" in side_name:
            return {
                "rejected": True,
                "rejected_quantity": rejected_qty,
                "side_name": side_name,
                "raw": row,
            }
        return {"rejected": False, "raw": row}
    return None


def _is_order_session_rejection(error: Exception) -> bool:
    """주문 유형 또는 거래 가능 시간 문제로 명확히 거절된 경우만 재시도를 허용합니다."""
    message = str(error).strip().lower()

    # KIS에서 확인된 장운영시간 거절 문구와 시간 관련 변형 문구
    explicit_time_phrases = (
        "장운영시간이 아닙니다",
        "장 운영 시간이 아닙니다",
        "주문가능시간이 아닙니다",
        "주문 가능 시간이 아닙니다",
        "거래가능시간이 아닙니다",
        "거래 가능 시간이 아닙니다",
        "해당 시간에는 주문",
        "주문 가능한 시간이 아닙니다",
    )
    if any(phrase in message for phrase in explicit_time_phrases):
        return True

    # 시간과 주문/거래가 함께 언급되고 불가·종료·허용 불가가 명시된 경우
    has_time_context = "시간" in message and any(
        word in message for word in ("주문", "거래", "매매", "장운영")
    )
    has_rejection = any(
        word in message for word in (
            "불가", "아닙", "종료", "마감", "허용되지", "가능하지", "지원하지"
        )
    )
    if has_time_context and has_rejection:
        return True

    # 애프터마켓에서 일반 지정가가 허용되지 않는다는 KIS 응답은
    # 주문유형 거절로 분류하여 다음 조합(41/KRX)을 시도합니다.
    if (
        "apbk3013" in message
        or "apbk3061" in message
        or "지정가 및 최유리/최우선지정가 주문만 가능합니다" in message
        or "애프터 지정가/최유리/최우선 지정가 주문만 가능합니다" in message
    ):
        return True

    # 주문구분/주문유형 자체가 해당 시장에서 허용되지 않는다는 명시적 거절
    has_order_type_context = any(word in message for word in ("주문구분", "주문유형"))
    has_order_type_rejection = any(
        word in message for word in (
            "불가", "오류", "지원하지", "허용하지", "사용할 수 없", "유효하지"
        )
    )
    return has_order_type_context and has_order_type_rejection


def _is_uptick_rule_rejection(error: Exception) -> bool:
    """증권사 응답이 공매도 업틱룰 위반을 명시한 경우만 판별합니다."""
    message = str(error).strip().lower()
    return (
        "업틱룰" in message
        or ("공매도" in message and any(term in message for term in ("직전 체결가", "직전가격", "낮은 가격", "상승호가")))
        or ("대주매도" in message and any(term in message for term in ("직전 체결가", "낮은 가격", "업틱")))
    )


UPTICK_RULE_MESSAGE = (
    "최근 체결단가보다 높은 가격으로만 대주매도 가능합니다.\n"
    "보통 매도 1호가 근처 (공매도 업틱룰)"
)


def place_order(
    account_id: str,
    stock_code: str,
    side: str,
    quantity: int,
    price_type: str,
    price: int | None,
    order_type: str,
    loan_date: str = "",
) -> dict[str, Any]:
    """현금 또는 유통대주 주문을 전송하고, 주문유형/거래시간 거절에만 대체 유형을 시도합니다."""
    config = _account_config(account_id)
    code = str(stock_code or "").strip().zfill(6)
    if not re.fullmatch(r"\d{6}", code):
        raise ValueError("종목코드는 숫자 6자리여야 합니다.")
    if side not in ("buy", "sell"):
        raise ValueError("주문 방향이 올바르지 않습니다.")
    if not isinstance(quantity, int) or quantity < 1:
        raise ValueError("주문 수량은 1주 이상 정수여야 합니다.")
    if price_type not in ("limit", "market"):
        raise ValueError("가격유형이 올바르지 않습니다.")
    if price_type == "limit" and (not isinstance(price, int) or price < 1):
        raise ValueError("지정가 가격을 입력해 주세요.")

    initial_order_division = "41" if price_type == "limit" else "01"
    order_price = str(price if price_type == "limit" else 0)

    if order_type == "normal":
        tr_id = "TTTC0012U" if side == "buy" else "TTTC0011U"
        path = "/uapi/domestic-stock/v1/trading/order-cash"
        body = {
            "CANO": config["CANO"],
            "ACNT_PRDT_CD": config["ACNT_PRDT_CD"],
            "PDNO": code,
            "ORD_DVSN": initial_order_division,
            "ORD_QTY": str(quantity),
            "ORD_UNPR": order_price,
            "EXCG_ID_DVSN_CD": "KRX",
            "SLL_TYPE": "",
            "CNDT_PRIC": "",
        }
    elif (side, order_type) == ("sell", "loan"):
        # 유통대주 신규: 매도 종목의 대출일자는 신규 주문일 기준으로 지정
        loan_date = loan_date or _now().strftime("%Y%m%d")
        if not re.fullmatch(r"\d{8}", loan_date):
            raise ValueError("대주 신규 대출일자가 올바르지 않습니다.")
        tr_id = "TTTC0051U"
        path = "/uapi/domestic-stock/v1/trading/order-credit"
        body = {
            "CANO": config["CANO"], "ACNT_PRDT_CD": config["ACNT_PRDT_CD"],
            "PDNO": code, "CRDT_TYPE": "22", "LOAN_DT": loan_date,
            "ORD_DVSN": initial_order_division, "ORD_QTY": str(quantity),
            "ORD_UNPR": order_price, "EXCG_ID_DVSN_CD": "KRX",
        }
    elif (side, order_type) == ("buy", "loan_repay"):
        if not re.fullmatch(r"\d{8}", str(loan_date or "")):
            raise ValueError("대주 상환에 필요한 대출일자를 보유종목에서 확인할 수 없습니다.")
        tr_id = "TTTC0052U"
        path = "/uapi/domestic-stock/v1/trading/order-credit"
        body = {
            "CANO": config["CANO"], "ACNT_PRDT_CD": config["ACNT_PRDT_CD"],
            "PDNO": code, "CRDT_TYPE": "26", "LOAN_DT": loan_date,
            "ORD_DVSN": initial_order_division, "ORD_QTY": str(quantity),
            "ORD_UNPR": order_price, "EXCG_ID_DVSN_CD": "KRX",
        }
    else:
        raise ValueError("주문 유형과 매수·매도 방향이 일치하지 않습니다.")

    # 지정가는 시간대를 프로그램에서 판단하지 않고 아래 조합을 항상 같은 순서로 시도합니다.
    # 41/KRX: KRX 애프터마켓용 지정가 조합(우선 시도)
    # 00/KRX: 기본 지정가(장중)
    # 06/KRX: 장후 시간외종가(당일 종가, 가격 0)
    # 07/KRX: 시간외단일가(가격 0)
    # 27/NXT: NXT 지정가 조합(오전 포함, 증권사 응답으로 가능 여부 판단)
    # 주문이 접수되면 즉시 중단하고, 주문유형/거래시간 거절일 때만 다음 조합으로 넘어갑니다.
    if price_type == "limit":
        attempts = (
            ("41", "KRX"),
            ("00", "KRX"),
            ("06", "KRX"),
            ("07", "KRX"),
            ("27", "NXT"),
        )
    else:
        attempts = (("01", "KRX"), ("44", "KRX"))

    data = None
    used_order_division = initial_order_division
    used_exchange_code = "KRX"
    used_order_price = int(order_price) if order_price.isdigit() else 0
    last_error: RuntimeError | None = None
    attempt_history: list[dict[str, str]] = []

    for index, (attempt_division, attempt_exchange) in enumerate(attempts):
        attempt_body = dict(body)
        attempt_body["ORD_DVSN"] = attempt_division
        # 시간외종가(06)와 시간외단일가(07)는 주문가격을 0으로 전달합니다.
        attempt_body["ORD_UNPR"] = (
            "0" if price_type == "limit" and attempt_division in ("06", "07")
            else order_price
        )
        attempt_body["EXCG_ID_DVSN_CD"] = attempt_exchange

        try:
            data, _ = _kis_rest(
                account_id, "POST", path, tr_id, body=attempt_body
            )
            used_order_division = attempt_division
            used_exchange_code = attempt_exchange
            used_order_price = int(attempt_body["ORD_UNPR"])
            attempt_history.append({
                "order_division": attempt_division,
                "exchange_code": attempt_exchange,
                "result": "accepted",
            })
            break
        except RuntimeError as exc:
            if order_type == "loan" and _is_uptick_rule_rejection(exc):
                raise RuntimeError(UPTICK_RULE_MESSAGE) from exc
            last_error = exc
            attempt_history.append({
                "order_division": attempt_division,
                "exchange_code": attempt_exchange,
                "result": "rejected",
                "error": str(exc),
            })

            # 다음 유형은 주문유형/거래시간 문제로 명확히 거절된 경우에만 시도합니다.
            # 가격·수량·잔고 오류 및 네트워크/타임아웃 등은 이 경로에서 재전송하지 않습니다.
            if index == len(attempts) - 1 or not _is_order_session_rejection(exc):
                raise

    if data is None:
        if last_error:
            raise last_error
        raise RuntimeError("주문 전송 결과를 확인할 수 없습니다.")

    output = data.get("output") or {}
    order_no = str(output.get("ODNO") or output.get("odno") or "")
    # 주문 API의 "전송 완료" 응답만으로 접수 성공을 확정하지 않습니다.
    # 전체 주문 조회에서 거절수량이 확인되면 화면에 거절로 반환합니다.
    rejection_status = None
    if order_no:
        try:
            rejection_status = _get_order_rejection_status(
                account_id, order_no, code
            )
        except Exception:
            # 조회 실패는 주문 거절로 단정하지 않고 조회 확인 대기 상태로 둡니다.
            rejection_status = None
    if rejection_status and rejection_status.get("rejected"):
        if order_type == "loan" and side == "sell":
            rejection_message = UPTICK_RULE_MESSAGE
        else:
            rejection_message = "주문이 증권사에서 거절되었습니다."
        return {
            "success": False,
            "order_status": "rejected",
            "account_id": account_id,
            "stock_code": code,
            "side": side,
            "quantity": quantity,
            "order_no": order_no,
            "rejected_quantity": rejection_status.get("rejected_quantity", 0),
            "rejection_type": rejection_status.get("side_name", ""),
            "message": rejection_message,
        }

    fallback_used = len(attempt_history) > 1
    fallback_from = (
        {
            "price_type": price_type,
            "order_division": initial_order_division,
            "price": price if price_type == "limit" else 0,
        }
        if fallback_used else None
    )
    return {
        "success": True,
        "account_id": account_id,
        "stock_code": code,
        "side": side,
        "quantity": quantity,
        "price": used_order_price,
        "price_type": price_type,
        "order_type": order_type,
        "exchange_code": used_exchange_code,
        "order_division": used_order_division,
        "fallback_used": fallback_used,
        "fallback_from": fallback_from,
        "attempt_history": attempt_history,
        "order_no": order_no,
        "order_status": "accepted" if rejection_status else "pending_verification",
        "order_branch": str(output.get("KRX_FWDG_ORD_ORGNO") or output.get("ord_gno_brno") or ""),
        "order_time": str(output.get("ORD_TMD") or output.get("ord_tmd") or ""),
        "message": (
            f"주문구분 {used_order_division} / 거래소 {used_exchange_code}로 접수되었습니다. "
            f"{data.get('msg1') or '주문이 접수되었습니다.'}"
            if fallback_used
            else data.get("msg1") or "주문이 접수되었습니다."
        ),
        "raw": output,
    }


def revise_cancel_order(
    account_id: str,
    order: dict[str, Any],
    action: str,
    quantity: int,
    price: int | None = None,
) -> dict[str, Any]:
    """미체결 주문의 정정 또는 취소를 1회 요청합니다."""
    config = _account_config(account_id)
    if action not in ("modify", "cancel"):
        raise ValueError("정정·취소 구분이 올바르지 않습니다.")
    order_no = str(order.get("order_no") or "").strip()
    branch = str(order.get("order_branch") or "").strip()
    if not order_no or not branch:
        raise ValueError("원주문번호 또는 주문채번지점번호가 없습니다.")
    remaining = int(_to_number(order.get("unfilled_quantity")))
    if quantity < 1 or quantity > remaining:
        raise ValueError("수량은 미체결 수량 범위에서 입력해야 합니다.")
    if action == "modify" and (not isinstance(price, int) or price < 1):
        raise ValueError("정정 가격을 입력해 주세요.")
    all_remaining = quantity == remaining
    body = {
        "CANO": config["CANO"],
        "ACNT_PRDT_CD": config["ACNT_PRDT_CD"],
        "KRX_FWDG_ORD_ORGNO": branch,
        "ORGN_ODNO": order_no,
        "ORD_DVSN": str(order.get("order_division") or "00"),
        "RVSE_CNCL_DVSN_CD": "01" if action == "modify" else "02",
        "ORD_QTY": "0" if all_remaining else str(quantity),
        "ORD_UNPR": str(price if action == "modify" else 0),
        "QTY_ALL_ORD_YN": "Y" if all_remaining else "N",
        "EXCG_ID_DVSN_CD": str(order.get("exchange_code") or "SOR"),
    }
    try:
        data, _ = _kis_rest(
            account_id, "POST", "/uapi/domestic-stock/v1/trading/order-rvsecncl",
            "TTTC0013U", body=body,
        )
    except RuntimeError as exc:
        if action == "modify" and _is_short_open_order(order) and _is_uptick_rule_rejection(exc):
            raise RuntimeError(UPTICK_RULE_MESSAGE) from exc
        raise
    output = data.get("output") or {}
    return {
        "success": True,
        "message": data.get("msg1") or ("정정이 접수되었습니다." if action == "modify" else "취소가 접수되었습니다."),
        "order_no": str(output.get("ODNO") or output.get("odno") or ""),
        "raw": output,
    }


# 한국투자증권 국내주식 호가 조회
HOGA_URL = "/uapi/domestic-stock/v1/quotations/inquire-asking-price-exp-ccn"
HOGA_TR_ID = "FHKST01010200"  # 실전
STOCK_PRICE_URL = "/uapi/domestic-stock/v1/quotations/inquire-price"
STOCK_PRICE_TR_ID = "FHKST01010100"  # 실전


def get_stock_hoga(account_id: str, stock_code: str) -> dict[str, Any]:
    """선택 계좌로 국내주식 매도·매수 10단계 호가를 조회합니다."""
    config = _account_config(account_id)
    code = str(stock_code or "").strip().zfill(6)
    if not re.fullmatch(r"\d{6}", code):
        raise ValueError(f"잘못된 종목코드입니다: {stock_code}")

    body, _ = _kis_request(
        account_id, "GET", HOGA_URL, tr_id=HOGA_TR_ID,
        params={
            "FID_COND_MRKT_DIV_CODE": "J",
            "FID_INPUT_ISCD": code,
        },
        retry_expired_read=True,
    )

    output = body.get("output1") or {}
    if not output:
        raise RuntimeError(f"{code} 호가 응답(output1)이 비어 있습니다.")

    # 호가 API 응답에도 현재가·전일대비·전일종가가 포함될 수 있으므로
    # 우선 호가 응답에서 확보하고, 누락된 경우에만 현재가 시세 API를 보조 호출합니다.
    # 보조 조회 실패는 호가 화면의 상태 문구로 노출하지 않습니다.
    previous_close = int(_first_value(output, "stck_prdy_clpr"))
    price_current = int(_first_value(output, "stck_prpr"))
    api_change_amount = int(_first_value(output, "prdy_vrss"))
    api_change_rate = _to_number(output.get("prdy_ctrt"))
    change_sign = str(output.get("prdy_vrss_sign") or "").strip()
    if change_sign in ("4", "5"):
        api_change_amount = -abs(api_change_amount)
        api_change_rate = -abs(api_change_rate)
    elif change_sign in ("1", "2"):
        api_change_amount = abs(api_change_amount)
        api_change_rate = abs(api_change_rate)

    if previous_close <= 0 or price_current <= 0:
        try:
            price_body, _ = _kis_request(
                account_id, "GET", STOCK_PRICE_URL, tr_id=STOCK_PRICE_TR_ID,
                params={
                    "FID_COND_MRKT_DIV_CODE": "J",
                    "FID_INPUT_ISCD": code,
                },
                retry_expired_read=True,
            )
            price_output = price_body.get("output") or {}
            price_current = price_current or int(_first_value(price_output, "stck_prpr"))
            previous_close = previous_close or int(_first_value(price_output, "stck_prdy_clpr"))
            if not api_change_amount:
                api_change_amount = int(_first_value(price_output, "prdy_vrss"))
            if not api_change_rate:
                api_change_rate = _to_number(price_output.get("prdy_ctrt"))
            price_sign = str(price_output.get("prdy_vrss_sign") or "").strip()
            if price_sign in ("4", "5"):
                api_change_amount = -abs(api_change_amount)
                api_change_rate = -abs(api_change_rate)
            elif price_sign in ("1", "2"):
                api_change_amount = abs(api_change_amount)
                api_change_rate = abs(api_change_rate)
        except Exception:
            pass

    asks = {}
    bids = {}
    for level in range(1, 11):
        asks[str(level)] = {
            "price": int(_first_value(output, f"askp{level}")),
            "quantity": int(_first_value(output, f"askp_rsqn{level}")),
        }
        bids[str(level)] = {
            "price": int(_first_value(output, f"bidp{level}")),
            "quantity": int(_first_value(output, f"bidp_rsqn{level}")),
        }

    current_price = price_current or int(_first_value(output, "stck_prpr"))
    calculated_change = current_price - previous_close if previous_close > 0 else 0
    calculated_rate = calculated_change / previous_close * 100 if previous_close > 0 else 0.0
    return {
        "success": True,
        "account_id": account_id,
        "stock_code": code,
        "stock_name": str(output.get("hts_kor_isnm") or ""),
        "current_price": current_price,
        "previous_close": previous_close,
        "change_amount": calculated_change if previous_close > 0 else api_change_amount,
        "change_rate": calculated_rate if previous_close > 0 else api_change_rate,
        "previous_close_error": None,
        "ask": asks,
        "bid": bids,
        "total_ask_quantity": int(_first_value(output, "total_askp_rsqn")),
        "total_bid_quantity": int(_first_value(output, "total_bidp_rsqn")),
        "updated_at": _now().isoformat(timespec="seconds"),
    }


# ============================================================
# 한국투자증권 실시간 웹소켓 (호가/체결)
# ============================================================

WS_URL = "ws://ops.koreainvestment.com:21000"


def get_approval_key(account_id: str) -> str:
    config = _account_config(account_id)
    response = requests.post(
        config["URL"].rstrip("/") + "/oauth2/Approval",
        headers={"content-type": "application/json; charset=utf-8"},
        json={
            "grant_type": "client_credentials",
            "appkey": config["APP_KEY"],
            "secretkey": config["APP_SECRET"],
        },
        timeout=(5, 20),
    )
    response.raise_for_status()
    body = response.json()
    key = body.get("approval_key")
    if not key:
        raise RuntimeError(f"웹소켓 접속키 발급 실패: {body.get('msg1', body)}")
    return str(key)


def _subscription(approval_key: str, tr_id: str, code: str) -> dict[str, Any]:
    return {
        "header": {
            "approval_key": approval_key,
            "custtype": "P",
            "tr_type": "1",
            "content-type": "utf-8",
        },
        "body": {"input": {"tr_id": tr_id, "tr_key": code}},
    }


def _parse_hoga(raw: str, code: str) -> dict[str, Any] | None:
    # 실시간 원문: 0|H0STASP0|...|필드들
    parts = raw.split("|")
    if len(parts) < 4 or parts[1] != "H0STASP0":
        return None
    fields = parts[3].split("^")
    if len(fields) < 45:
        return None
    code = str(fields[0] or code).strip().zfill(6)

    def number(index: int) -> int:
        try:
            return int(float(fields[index] or 0))
        except (ValueError, TypeError):
            return 0

    ask, bid = {}, {}
    for level in range(1, 11):
        ask[str(level)] = {
            "price": number(2 + level),
            "quantity": number(22 + level),
        }
        bid[str(level)] = {
            "price": number(12 + level),
            "quantity": number(32 + level),
        }
    return {
        "type": "hoga",
        "stock_code": code,
        "ask": ask,
        "bid": bid,
        "total_ask_quantity": number(43),
        "total_bid_quantity": number(44),
    }


def _parse_trade(raw: str, code: str) -> dict[str, Any] | None:
    """H0STCNT0 실시간 체결 데이터를 화면 공통 형식으로 변환합니다."""
    parts = raw.split("|")
    if len(parts) < 4 or parts[1] != "H0STCNT0":
        return None

    fields = parts[3].split("^")
    code = str(fields[0] or code).strip().zfill(6)
    # 체결량은 H0STCNT0 필드 인덱스 12입니다.
    if len(fields) <= 12:
        return None

    def number(index: int) -> int:
        try:
            return int(float(fields[index] or 0))
        except (ValueError, TypeError):
            return 0

    # H0STCNT0 필드 21: CCLD_DVSN (1=매도, 5=매수)
    if len(fields) <= 21:
        return None

    price = number(2)
    quantity = number(12)
    side_code = str(fields[21] or "").strip()
    side_name = {"1": "매도", "5": "매수"}.get(side_code, "")

    return {
        "type": "trade",
        "stock_code": code,
        "trade_time": fields[1] if len(fields) > 1 else "",
        "current_price": price,
        "execution_price": price,
        "change_rate": _to_number(fields[5]) if len(fields) > 5 else 0.0,
        "execution_quantity": quantity,
        "trade_side": side_code,
        "side_name": side_name,
    }


class KisAccountWebSocket:
    """한 upstream 연결에서 호가·시장체결·내 계좌 주문체결 통보를 함께 구독."""

    def __init__(self, account_id: str):
        self.account_id = account_id
        self.config = _account_config(account_id)
        self.approval_key = get_approval_key(account_id)
        self.ws = websocket.create_connection(WS_URL, timeout=10)
        self.lock = threading.Lock()
        self.current_code: str | None = None
        self.subscribed_codes: set[str] = set()
        self.hts_id = str(self.config.get("HTS_ID") or "").strip()
        self.fill_notice_subscribed = False
        self.aes_key: str | None = None
        self.aes_iv: str | None = None

    def subscribe(self, code: str) -> None:
        code = str(code or "").strip().zfill(6)
        if len(code) != 6 or not code.isdigit():
            raise ValueError(f"잘못된 종목코드입니다: {code}")
        with self.lock:
            if code in self.subscribed_codes:
                self.current_code = code
                return
            # 종목 변경 직후 호가를 먼저 받을 수 있도록 호가를 우선 구독합니다.
            self._send("H0STASP0", code, "1")
            self._send("H0STCNT0", code, "1")
            self.subscribed_codes.add(code)
            self.current_code = code

    def subscribe_fill_notice(self) -> None:
        """HTS ID 기준으로 내 계좌 주문·체결 통보를 구독합니다."""
        if not self.hts_id:
            raise RuntimeError(
                f"{self.account_id} 계좌의 key.py 설정에 HTS_ID가 없습니다."
            )
        with self.lock:
            if self.fill_notice_subscribed:
                return
            self._send("H0STCNI0", self.hts_id, "1")
            self.fill_notice_subscribed = True

    def unsubscribe(self, code: str) -> None:
        code = str(code or "").strip().zfill(6)
        if len(code) != 6 or not code.isdigit():
            return
        with self.lock:
            if code not in self.subscribed_codes:
                return
            self._send("H0STASP0", code, "2")
            self._send("H0STCNT0", code, "2")
            self.subscribed_codes.discard(code)
            if self.current_code == code:
                self.current_code = next(iter(self.subscribed_codes), None)

    def _send(self, tr_id: str, code: str, tr_type: str) -> None:
        message = {
            "header": {
                "approval_key": self.approval_key,
                "custtype": "P",
                "tr_type": tr_type,
                "content-type": "utf-8",
            },
            "body": {"input": {"tr_id": tr_id, "tr_key": code}},
        }
        self.ws.send(json.dumps(message))

    def receive(self, timeout: float = 1.0) -> dict[str, Any] | None:
        self.ws.settimeout(timeout)
        try:
            raw = self.ws.recv()
        except websocket.WebSocketTimeoutException:
            return None
        if not raw:
            return None

        if raw.startswith("{"):
            try:
                message = json.loads(raw)
                header = message.get("header") or {}
                body = message.get("body") or {}
                if header.get("tr_id") == "H0STCNI0" and str(body.get("rt_cd")) == "0":
                    output = body.get("output") or {}
                    self.aes_key = output.get("key")
                    self.aes_iv = output.get("iv")
            except (TypeError, ValueError, json.JSONDecodeError):
                pass
            return {"type": "status", "message": raw}

        parts = raw.split("|", 3)
        if len(parts) < 4:
            return None
        data_type, tr_id, _, payload = parts

        if tr_id == "H0STCNI0" and data_type == "1":
            if not self.aes_key or not self.aes_iv:
                return {"type": "status", "message": "H0STCNI0 암호화 키/IV 수신 대기 중"}
            return _parse_fill_notice(payload, self.aes_key, self.aes_iv)

        if data_type != "0":
            return None
        code = self.current_code or ""
        return _parse_hoga(raw, code) or _parse_trade(raw, code)

    def close(self) -> None:
        """구독 해제를 시도하고 소켓을 닫습니다."""
        try:
            with self.lock:
                if self.fill_notice_subscribed and self.hts_id:
                    try:
                        self._send("H0STCNI0", self.hts_id, "2")
                    except websocket.WebSocketException:
                        pass
                    self.fill_notice_subscribed = False
                for code in list(self.subscribed_codes):
                    try:
                        self._send("H0STASP0", code, "2")
                        self._send("H0STCNT0", code, "2")
                    except websocket.WebSocketException:
                        break
                self.subscribed_codes.clear()
        finally:
            try:
                self.ws.close()
            except Exception:
                pass



class _SharedKisWebSocketHub:
    """계좌별 KIS upstream 하나를 여러 내부 소비자에게 분배합니다."""

    def __init__(self, account_id: str):
        self.account_id = account_id
        self.lock = threading.RLock()
        self.clients: dict[str, queue.Queue] = {}
        self.client_codes: dict[str, set[str]] = {}
        self.fill_clients: set[str] = set()
        self.page_client_id: str | None = None
        self.upstream = None
        self.thread = threading.Thread(target=self._run, name=f"kis-shared-{account_id}", daemon=True)
        self.thread.start()

    def client(self, client_id: str):
        with self.lock:
            self.clients.setdefault(client_id, queue.Queue(maxsize=2000))
            self.client_codes.setdefault(client_id, set())
        return _SharedKisWebSocketClient(self, client_id)

    def _broadcast(self, message):
        with self.lock:
            queues = list(self.clients.values())
        for target in queues:
            try:
                target.put_nowait(message)
            except queue.Full:
                try:
                    target.get_nowait()
                    target.put_nowait(message)
                except queue.Empty:
                    pass

    def claim_page_client(self, client_id: str):
        """새 계좌 화면 연결이 이전 계좌 화면의 구독을 인계받습니다."""
        old_client_id = None
        with self.lock:
            old_client_id = self.page_client_id
            if old_client_id and old_client_id != client_id:
                old_codes = self.client_codes.pop(old_client_id, set())
                self.clients.pop(old_client_id, None)
                self.fill_clients.discard(old_client_id)
                remaining = set().union(*self.client_codes.values()) if self.client_codes else set()
                remove_codes = [code for code in old_codes if code not in remaining]
                upstream = self.upstream
            else:
                remove_codes = []
                upstream = self.upstream
            self.page_client_id = client_id
            self.clients.setdefault(client_id, queue.Queue(maxsize=2000))
            self.client_codes.setdefault(client_id, set())
        if upstream is not None:
            for code in remove_codes:
                try:
                    upstream.unsubscribe(code)
                except Exception:
                    pass
        return _SharedKisWebSocketClient(self, client_id)

    def subscribe(self, client_id: str, code: str):
        code = str(code or '').strip().zfill(6)
        if len(code) != 6 or not code.isdigit():
            raise ValueError(f"잘못된 종목코드입니다: {code}")
        with self.lock:
            self.clients.setdefault(client_id, queue.Queue(maxsize=2000))
            client_codes = self.client_codes.setdefault(client_id, set())
            # 같은 client의 중복 요청은 무시하고, 다른 client가 이미
            # 구독 중인 종목도 upstream에 중복 신청하지 않습니다.
            already_subscribed = code in client_codes
            used_by_other = any(
                code in codes for other_id, codes in self.client_codes.items()
                if other_id != client_id
            )
            client_codes.add(code)
            upstream = self.upstream
        if upstream is not None and not already_subscribed and not used_by_other:
            upstream.subscribe(code)

    def unsubscribe(self, client_id: str, code: str):
        code = str(code or '').strip().zfill(6)
        with self.lock:
            self.client_codes.setdefault(client_id, set()).discard(code)
            still_used = any(code in codes for codes in self.client_codes.values())
            upstream = self.upstream
        if upstream is not None and not still_used:
            upstream.unsubscribe(code)

    def subscribe_fill_notice(self, client_id: str):
        with self.lock:
            already_subscribed = client_id in self.fill_clients
            self.fill_clients.add(client_id)
            upstream = self.upstream
            already_used = len(self.fill_clients) > 1
        if upstream is not None and not already_subscribed and not already_used:
            upstream.subscribe_fill_notice()

    def receive(self, client_id: str, timeout: float = 1.0):
        with self.lock:
            target = self.clients.setdefault(client_id, queue.Queue(maxsize=2000))
        try:
            return target.get(timeout=max(0.0, timeout))
        except queue.Empty:
            return None

    def release(self, client_id: str):
        with self.lock:
            codes = self.client_codes.pop(client_id, set())
            self.clients.pop(client_id, None)
            self.fill_clients.discard(client_id)
            if self.page_client_id == client_id:
                self.page_client_id = None
            upstream = self.upstream
            remaining = set().union(*self.client_codes.values()) if self.client_codes else set()
            remove = [code for code in codes if code not in remaining]
        if upstream is not None:
            for code in remove:
                try:
                    upstream.unsubscribe(code)
                except Exception:
                    pass

    def _run(self):
        delay = 1.0
        while True:
            candidate = None
            try:
                candidate = KisAccountWebSocket(self.account_id)
                with self.lock:
                    self.upstream = candidate
                    codes = set().union(*self.client_codes.values()) if self.client_codes else set()
                    need_fill = bool(self.fill_clients)
                for code in sorted(codes):
                    candidate.subscribe(code)
                if need_fill:
                    candidate.subscribe_fill_notice()
                self._broadcast({"type": "shared_connected", "account_id": self.account_id})
                delay = 1.0
                while True:
                    message = candidate.receive(timeout=1.0)
                    if message:
                        self._broadcast(message)
            except Exception as exc:
                self._broadcast({"type": "shared_reconnecting", "message": str(exc)})
                try:
                    if candidate is not None:
                        candidate.close()
                except Exception:
                    pass
                with self.lock:
                    if self.upstream is candidate:
                        self.upstream = None
                time.sleep(delay)
                delay = min(delay * 2, 15.0)


class _SharedKisWebSocketClient:
    def __init__(self, hub: _SharedKisWebSocketHub, client_id: str):
        self.hub = hub
        self.client_id = client_id
        self.closed = False

    def subscribe(self, code: str):
        self.hub.subscribe(self.client_id, code)

    def unsubscribe(self, code: str):
        self.hub.unsubscribe(self.client_id, code)

    def subscribe_fill_notice(self):
        self.hub.subscribe_fill_notice(self.client_id)

    def receive(self, timeout: float = 1.0):
        if self.closed:
            return None
        return self.hub.receive(self.client_id, timeout)

    def close(self):
        if not self.closed:
            self.closed = True
            self.hub.release(self.client_id)


_SHARED_KIS_HUBS: dict[str, _SharedKisWebSocketHub] = {}
_SHARED_KIS_HUBS_LOCK = threading.Lock()

def get_shared_kis_websocket(account_id: str, client_id: str):
    """계좌별 단일 KIS upstream을 공유하는 소비자 연결을 반환합니다."""
    with _SHARED_KIS_HUBS_LOCK:
        hub = _SHARED_KIS_HUBS.get(account_id)
        if hub is None:
            hub = _SharedKisWebSocketHub(account_id)
            _SHARED_KIS_HUBS[account_id] = hub
    return hub.client(client_id)


def claim_shared_kis_account_page(account_id: str, client_id: str):
    """계좌 화면 구독만 이전 화면에서 새 화면으로 인계합니다."""
    with _SHARED_KIS_HUBS_LOCK:
        hub = _SHARED_KIS_HUBS.get(account_id)
        if hub is None:
            hub = _SharedKisWebSocketHub(account_id)
            _SHARED_KIS_HUBS[account_id] = hub
    return hub.claim_page_client(client_id)
