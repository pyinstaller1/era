from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
import json
from pathlib import Path
import time

import requests
from sqlalchemy import text

from key import CONFIG
import db

ACCOUNT_ID = "hantu001"
MAX_WORKERS = 70
REQUEST_TIMEOUT = 10.0
HOGA_PATH = "/uapi/domestic-stock/v1/quotations/inquire-asking-price-exp-ccn"
TR_ID = "FHKST01010200"


def get_all_kospi_codes():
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


def get_account_token(account_id):
    config = CONFIG[account_id]
    token_file = Path(f"token_{account_id}.json")

    if token_file.exists():
        try:
            saved = json.loads(token_file.read_text(encoding="utf-8"))
            if saved.get("access_token") and time.time() < saved.get("expires_at", 0) - 60:
                return saved["access_token"]
        except (OSError, ValueError, TypeError):
            pass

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
    data = response.json()
    token = data["access_token"]
    expires_in = int(data.get("expires_in", 86400))
    token_file.write_text(
        json.dumps({"access_token": token, "expires_at": time.time() + expires_in}, ensure_ascii=False),
        encoding="utf-8",
    )
    return token


def fetch_hoga(account_id, code, token):
    config = CONFIG[account_id]
    headers = {
        "content-type": "application/json; charset=utf-8",
        "authorization": f"Bearer {token}",
        "appkey": config["APP_KEY"],
        "appsecret": config["APP_SECRET"],
        "tr_id": TR_ID,
        "custtype": "P",
    }
    response = requests.get(
        config["URL"].rstrip("/") + HOGA_PATH,
        headers=headers,
        params={"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": code},
        timeout=REQUEST_TIMEOUT,
    )
    response.raise_for_status()
    payload = response.json()
    if payload.get("rt_cd") not in (None, "0"):
        raise RuntimeError(payload.get("msg1", "KIS API error"))

    output = payload.get("output1") or {}
    if not output:
        raise ValueError("빈 output1 응답")
    return code, output


def print_received(code, output):
    print(f"\n[수신 성공] {code}")
    for level in range(1, 11):
        ask = output.get(f"askp{level}", "-")
        bid = output.get(f"bidp{level}", "-")
        ask_qty = output.get(f"askp_rsqn{level}", "-")
        bid_qty = output.get(f"bidp_rsqn{level}", "-")
        print(f"  {level:2}호가 | 매도 {ask:>10} ({ask_qty:>10}) | 매수 {bid:>10} ({bid_qty:>10})")


def main():
    codes = get_all_kospi_codes()
    if not codes:
        print("tb_kospi에 종목코드가 없습니다.")
        return

    print(f"한국투자증권 호가 API 수신 확인 | 계좌: {ACCOUNT_ID} | 대상: {len(codes)}종목")
    token = get_account_token(ACCOUNT_ID)
    success = 0
    failed = 0

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {executor.submit(fetch_hoga, ACCOUNT_ID, code, token): code for code in codes}
        for future in as_completed(futures):
            code = futures[future]
            try:
                received_code, output = future.result()
                success += 1
                print_received(received_code, output)
            except Exception as exc:
                failed += 1
                print(f"[수신 실패] {code} | {exc}")

    print(f"\n확인 완료 | 성공 {success}종목 | 실패 {failed}종목")
    print("※ DB 저장·삭제 없이 API 응답만 출력했습니다.")


if __name__ == "__main__":
    main()
