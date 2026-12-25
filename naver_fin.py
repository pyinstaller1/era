
import math
import re
import time
from datetime import datetime
from io import StringIO

import pandas as pd
import requests
from bs4 import BeautifulSoup

try:
    from api.db import insert_naver_fin, select_tb_kospi
except Exception:
    from db import insert_naver_fin, select_tb_kospi


def _clean_int(val):
    if val is None:
        return None

    if isinstance(val, float) and math.isnan(val):
        return None

    s = str(val).replace(",", "").strip()

    if s in ("", "-", "N/A", "nan", "None"):
        return None

    num = float(s)

    return None if math.isnan(num) else int(round(num))


def _clean_float(val):
    if val is None:
        return None

    if isinstance(val, float) and math.isnan(val):
        return None

    s = str(val).replace(",", "").strip()

    if s in ("", "-", "N/A", "nan", "None"):
        return None

    num = float(s)

    return None if math.isnan(num) else round(num, 2)


def get_sector(code: str, wisereport_html: str = "") -> str:
    """와이즈리포트 HTML에서 WICS 업종명을 추출합니다."""

    if not wisereport_html:
        try:
            resp = requests.get(
                f"https://navercomp.wisereport.co.kr/company/c1010001.aspx?cmp_cd={code}",
                headers={"User-Agent": "Mozilla/5.0"},
                timeout=15,
            )
            resp.raise_for_status()
            wisereport_html = resp.text

        except Exception:
            return ""

    soup = BeautifulSoup(wisereport_html, "html.parser")
    text = soup.get_text(" ", strip=True)

    m = re.search(
        r"WICS\s*:\s*([^\s|]+(?:\s+[^\s|]+)*?)(?=\s+(?:EPS|BPS|PER|PBR|업종PER|\*|$))",
        text,
    )

    if m:
        return m.group(1).strip()

    for el in soup.find_all(["th", "td", "dt", "dd", "span", "div"]):
        t = el.get_text(" ", strip=True)
        m2 = re.search(r"WICS\s*:\s*(.+)", t)

        if m2:
            val = m2.group(1).split("EPS")[0].strip()

            if val:
                return val

    return ""


def _parse_financial_table(
    code: str,
    freq_typ: str,
    headers: dict,
    encparam: str,
    enc_id: str,
) -> dict:

    params = {
        "cmp_cd": code,
        "fin_typ": "0",
        "freq_typ": freq_typ,
        "encparam": encparam,
        "id": enc_id,
    }

    url = "https://navercomp.wisereport.co.kr/company/ajax/cF1001.aspx"

    response = requests.get(
        url,
        params=params,
        headers=headers,
        timeout=15,
    )

    response.raise_for_status()
    response.encoding = response.apparent_encoding

    dfs = pd.read_html(StringIO(response.text))

    target_df = None

    for df in dfs:
        has_sales = (
            df.astype(str)
            .apply(lambda x: x.str.contains("매출액", na=False))
            .any()
            .any()
        )

        if has_sales:
            target_df = df
            break

    if target_df is None:
        return {}

    target_df.columns = [
        f"{col[1].replace('(IFRS연결)', '').strip()}"
        if isinstance(col, tuple)
        else str(col).strip()
        for col in target_df.columns
    ]

    label_col = target_df.columns[0]

    period_cols = [
        c for c in target_df.columns
        if "20" in str(c)
    ]

    def _get_val(row_label: str, col_name: str):
        matched = target_df.loc[
            target_df[label_col].astype(str).str.strip() == row_label,
            col_name,
        ]

        return matched.iloc[0] if not matched.empty else None

    parsed = {}

    for col in period_cols:

        parsed[col] = {
            "매출": _clean_int(_get_val("매출액", col)),
            "영업이익": _clean_int(_get_val("영업이익(발표기준)", col)),
            "당기순이익": _clean_int(_get_val("당기순이익(지배)", col)),
            "자산": _clean_int(_get_val("자산총계", col)),
            "자본": _clean_int(_get_val("자본총계", col)),
            "부채": _clean_int(_get_val("부채총계", col)),
            "영업이익률": _clean_float(_get_val("영업이익률", col)),
            "부채비율": _clean_float(_get_val("부채비율", col)),
            "영업현금흐름": _clean_int(_get_val("영업활동현금흐름", col)),
            "투자현금흐름": _clean_int(_get_val("투자활동현금흐름", col)),
            "재무현금흐름": _clean_int(_get_val("재무활동현금흐름", col)),
            "FCF": _clean_int(_get_val("FCF", col)),
            "CAPEX": _clean_int(_get_val("CAPEX", col)),
            "ROE": _clean_float(_get_val("ROE(%)", col)),
            "EPS": _clean_int(_get_val("EPS(원)", col)),
            "PER": _clean_float(_get_val("PER(배)", col)),
            "BPS": _clean_int(_get_val("BPS(원)", col)),
            "PBR": _clean_float(_get_val("PBR(배)", col)),
            "배당": _clean_float(_get_val("현금배당수익률", col)),
        }

    return parsed


def _period_sort_key(period_str: str):
    cleaned = (
        str(period_str)
        .replace("(E)", "")
        .replace("(IFRS별도)", "")
        .strip()
    )

    parts = cleaned.split("/")

    try:
        year = int(parts[0])
        month = int(parts[1]) if len(parts) > 1 else 0

        return (year, month, str(period_str))

    except Exception:
        return (9999, 99, str(period_str))


def _calc_growth(
    period_dict: dict,
    pairs: list,
    offset: int = 1,
):
    keys = sorted(
        period_dict.keys(),
        key=_period_sort_key,
    )

    for i in range(offset, len(keys)):

        curr_k = keys[i]
        prev_k = keys[i - offset]

        for origin, target in pairs:

            curr_val = period_dict[curr_k].get(origin)
            prev_val = period_dict[prev_k].get(origin)

            if (
                curr_val is not None
                and prev_val is not None
                and prev_val != 0
            ):

                if prev_val > 0:
                    growth = (
                        (curr_val - prev_val) / prev_val
                    ) * 100

                elif curr_val > 0:
                    # 적자에서 흑자 전환
                    growth = None

                else:
                    growth = None

                period_dict[curr_k][target] = (
                    round(growth, 2)
                    if growth is not None
                    else None
                )

            else:
                period_dict[curr_k][target] = None


def set_naver_fin(code):
    code = str(code).zfill(6)

    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/148.0.0.0 Safari/537.36"
        ),
        "Referer": (
            "https://navercomp.wisereport.co.kr/v2/company/"
            f"c1010001.aspx?cmp_cd={code}&target=finsum_more"
        ),
        "X-Requested-With": "XMLHttpRequest",
    }

    comp_html = requests.get(
        f"https://navercomp.wisereport.co.kr/company/c1010001.aspx?cmp_cd={code}",
        headers={"User-Agent": "Mozilla/5.0"},
        timeout=15,
    ).text

    m_enc = re.search(r"encparam:\s*'([^']+)'", comp_html)
    m_id = re.search(r"id:\s*'([^']+)'", comp_html)

    if not m_enc or not m_id:
        print(f"재무정보 없음 : {code}")
        return False

    encparam = m_enc.group(1)
    enc_id = m_id.group(1)

    sector = get_sector(code, comp_html)

    quarter_data = _parse_financial_table(
        code,
        "Q",
        headers,
        encparam,
        enc_id,
    )

    if not quarter_data:
        print(f"분기 데이터를 찾을 수 없습니다: {code}")
        return False

    year_data = _parse_financial_table(
        code,
        "Y",
        headers,
        encparam,
        enc_id,
    )

    dict_total = {
        "코드": code,
        "업종": sector,
        "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "분기": quarter_data,
        "연도": year_data,
    }

    # 분기: QOQ(1분기 전) + YoY(4분기 전)
    _calc_growth(
        dict_total["분기"],
        [
            ("매출", "매출QOQ"),
            ("영업이익", "영업이익QOQ"),
            ("자본", "자본QOQ"),
            ("EPS", "EPSQOQ"),
        ],
        offset=1,
    )

    _calc_growth(
        dict_total["분기"],
        [
            ("매출", "매출YOY"),
            ("영업이익", "영업이익YOY"),
            ("자본", "자본YOY"),
            ("EPS", "EPSYOY"),
        ],
        offset=4,
    )

    # 연도: YoY(1년 전)
    _calc_growth(
        dict_total["연도"],
        [
            ("매출", "매출YOY"),
            ("영업이익", "영업이익YOY"),
            ("자본", "자본YOY"),
            ("EPS", "EPSYOY"),
        ],
        offset=1,
    )

    return bool(insert_naver_fin(dict_total))


def total_fin():
    list_kospi = select_tb_kospi()

    print(
        "재무 정보 수집 시작!   "
        + time.strftime("[%H:%M]", time.localtime())
    )

    for i, item in enumerate(list_kospi):

        code = str(item[0]).zfill(6)
        name = item[1] if len(item) > 1 else ""

        print(f"[{i + 1}/{len(list_kospi)}] {code} {name}")

        set_naver_fin(code)

    print(
        "재무 정보 수집 완료!   "
        + time.strftime("[%H:%M]", time.localtime())
    )


if __name__ == "__main__":
    total_fin()
