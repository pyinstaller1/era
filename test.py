import ilbong
from sqlalchemy import text


def main():
    code = "068270"

    # ilbong.py와 동일한 DB 엔진
    engine = ilbong.db_mod.engine

    with engine.connect() as conn:
        print("실행 전 DB:", conn.execute(
            text("SELECT current_database()")
        ).scalar())

    # ilbong.py의 main()을 그대로 실행
    ilbong.main(
        codes=[(code, "셀트리온")],
        save_db=True,
        save_csv=False,
        days=500
    )

    # 저장 후 동일한 엔진으로 확인
    with engine.connect() as conn:
        print("\n실행 후 DB:", conn.execute(
            text("SELECT current_database()")
        ).scalar())

        row = conn.execute(text("""
            SELECT COUNT(*)
            FROM tb_ilbong
            WHERE code = :code
        """), {"code": code}).scalar()

        print(f"셀트리온 DB 저장 건수: {row}")


if __name__ == "__main__":
    main()
