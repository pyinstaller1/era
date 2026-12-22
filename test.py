
import ilbong

rows = ilbong.select_tb_kospi_name()
print("tb_kospi 개수:", len(rows) if rows else 0)
targets = ilbong.get_target_codes()
print("targets 개수:", len(targets), "처음 5개:", targets[:5])
print("069500 포함 여부:", any(str(c).zfill(6) == "069500" for c, _ in targets))
