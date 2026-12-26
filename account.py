"""한국투자증권 실전계좌 조회 모듈.

- key.py의 CONFIG 구조를 그대로 사용합니다.
- 실전계좌(hantu001, hantu002)만 조회합니다.
- 계좌 요약과 보유종목을 한 번의 잔고조회 API로 가져옵니다.
- 대주 종목은 종목명 뒤에 (대주)를 표시합니다.
- 조회 실패 시 이전 데이터나 임의의 정상 데이터를 반환하지 않습니다.
"""

from __future__ import annotations

import json
import threading
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import requests

from key import CONFIG


# 한국투자증권 국내주식 잔고조회
BALANCE_URL = "/uapi/domestic-stock/v1/trading/inquire-balance"
BALANCE_TR_ID = "TTTC8434R"  # 실전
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

    profit_rate_value = item.get("evlu_pfls_rt")

    if profit_rate_value in (None, ""):
        profit_rate = (
            profit_loss / buy_amount * 100
            if buy_amount else 0.0
        )
    else:
        profit_rate = _to_number(profit_rate_value)

    # 거래구분명으로 대주 여부 구분
    trade_type = str(item.get("trad_dvsn_name", "")).strip()

    stock_name = str(item.get("prdt_name", "")).strip()

    if trade_type == "대주":
        stock_name = f"{stock_name} (대주)"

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
    }


def get_account_balance(account_id: str) -> dict[str, Any]:
    """선택한 계좌의 요약정보와 보유종목을 조회합니다.

    성공 시 success=True와 account/holdings를 반환합니다.
    실패 시 success=False와 error를 반환하며,
    기존 잔고를 대신 반환하지 않습니다.
    """

    try:
        config = _account_config(account_id)
        access_token = _get_token(account_id, config)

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

        headers = {
            "authorization": f"Bearer {access_token}",
            "appkey": config["APP_KEY"],
            "appsecret": config["APP_SECRET"],
            "tr_id": BALANCE_TR_ID,
            "custtype": "P",
            "content-type": "application/json; charset=utf-8",
        }

        response = requests.get(
            config["URL"].rstrip("/") + BALANCE_URL,
            headers=headers,
            params=params,
            timeout=_TIMEOUT,
        )

        response.raise_for_status()
        body = response.json()

        if str(body.get("rt_cd", "")) != "0":
            raise RuntimeError(
                body.get("msg1") or "잔고 조회 API 오류"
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

        holdings = [
            item for item in holdings
            if item["stock_code"]
        ]

        return {
            "success": True,
            "account_id": account_id,
            "account_name": str(config.get("NAME", account_id)),
            "account": _normalize_summary(output2),
            "holdings": holdings,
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
