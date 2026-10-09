# -*- coding: utf-8 -*-
"""Chuẩn bị 2 file demo cho Tab 2 (chạy tay hoặc để app tự động khi bấm nút).

- `data/demo/demo_attack.log`      3.507 dòng, 13 host, 3 kịch bản tấn công + 10 host sạch.
- `data/demo/demo_attack_big.log`  ~500.050 dòng (~45MB), giải nén từ demo_attack_big.zip.

Cả 2 file .log đều nằm trong .gitignore (*.log) nên bản clone mới KHÔNG có sẵn — app.py
gọi `ensure_demo_logs()` khi bấm nút để tự tạo/giải nén, không bị mất demo.
Thư mục `data/demo/` tách riêng để glob `data/*.log` của pipeline không nuốt nhầm file
demo vào số liệu thống kê.

Kịch bản (khớp bảng §5a báo cáo thực nghiệm):
  1. attacker-flood.bot  3.000 request liên tiếp      -> Z = 3,38 > 3   (Traffic cao)
  2. scanner-99.bot      300 request, 243 lỗi 404     -> error_rate = 81% > 50% (Scanner)
     trong đó 250 URI bắt đầu bằng /admin*
  3. leech-big.bot       5 request x 5.000.000 bytes  -> > P99 3.421.948 (Tài nguyên lớn)
  4. user-00..09.home.vn 202 request bình thường      -> không dính rule nào (FPR = 0%)

Chạy tay:  python app/demo_log_gen.py
"""

import os
import shutil
import zipfile

# File demo nằm trong data/demo/ (KHÔNG nằm thẳng trong data/) để glob `data/*.log`
# khi chạy pipeline không vô tình nuốt file demo vào số liệu thống kê.
DEMO_DIR = "demo"
SMALL_NAME = "demo_attack.log"
BIG_NAME = "demo_attack_big.log"
BIG_ZIP = "demo_attack_big.zip"


def _demo_dir(base_dir):
    p = os.path.join(base_dir, "data", DEMO_DIR)
    os.makedirs(p, exist_ok=True)
    return p

# Ngưỡng dùng để đối chiếu kết quả demo (lấy từ data/baseline_rules.json)
P99_REF = 3421948.0
N_LINES_SMALL = 3507


def _ts(i):
    """Timestamp NASA dạng dd/MMM/yyyy:HH:mm:ss -0400, tăng dần theo số dòng."""
    h, rem = divmod(i, 3600)
    m, s = divmod(rem, 60)
    return f"01/Aug/1995:{h:02d}:{m:02d}:{s:02d} -0400"


def _line(host, i, resource, status, nbytes):
    """1 dòng theo NASA Common Log Format (đúng mẫu trích trong báo cáo §5c)."""
    size = "-" if nbytes == 0 else str(nbytes)
    return f'{host} - - [{_ts(i)}] "GET {resource} HTTP/1.0" {status} {size}'


def make_small_demo(base_dir):
    """Sinh file demo 3.507 dòng. Trả về đường dẫn file."""
    path = os.path.join(_demo_dir(base_dir), SMALL_NAME)
    lines = []
    i = 0

    # --- 10 host hợp lệ: 202 request (2 host x 21 + 8 host x 20), xen kẽ 304/bytes="-" ---
    for u in range(10):
        for k in range(21 if u < 2 else 20):
            if k % 5 == 4:
                lines.append(_line(f"user-{u:02d}.home.vn", i, "/images/logo.png", 304, 0))
            else:
                lines.append(_line(f"user-{u:02d}.home.vn", i, f"/products/{k}", 200, 3500 + 17 * k))
            i += 1

    # --- Kịch bản 1: HTTP Flood / DoS — 3.000 request liên tiếp ---
    for _ in range(3000):
        lines.append(_line("attacker-flood.bot", i, "/index.html", 200, 512))
        i += 1

    # --- Kịch bản 2: rà quét lỗ hổng — 300 request, 243 lỗi 404 = 81%, 250 URI /admin* ---
    for k in range(243):
        lines.append(_line("scanner-99.bot", i, f"/admin/panel-{k}", 404, 126))
        i += 1
    for k in range(7):  # 7 URI /admin* trả 200 -> tổng đúng 250 URI /admin*
        lines.append(_line("scanner-99.bot", i, f"/admin/login-{k}", 200, 890))
        i += 1
    for k in range(50):  # 50 request thường -> tổng đúng 300 request
        lines.append(_line("scanner-99.bot", i, f"/category/item-{k}", 200, 1500))
        i += 1

    # --- Kịch bản 3: leech tài nguyên — 5 file 5.000.000 bytes vượt P99 ---
    for k in range(5):
        lines.append(_line("leech-big.bot", i, f"/videos/bigfile-{k}.zip", 200, 5000000))
        i += 1

    if len(lines) != N_LINES_SMALL:
        raise ValueError(f"Sinh sai số dòng: {len(lines)} != {N_LINES_SMALL}")
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        f.write("\n".join(lines) + "\n")
    return path


def ensure_big_demo(base_dir):
    """Giải nén demo_attack_big.log từ zip nếu chưa có. Trả về path hoặc None."""
    d = _demo_dir(base_dir)
    zip_path = os.path.join(d, BIG_ZIP)
    out = os.path.join(d, BIG_NAME)
    if os.path.exists(out):
        return out
    if not os.path.exists(zip_path):
        return None
    with zipfile.ZipFile(zip_path) as z:
        names = [n for n in z.namelist() if n.endswith(BIG_NAME)]
        if not names:
            return None
        with z.open(names[0]) as src, open(out, "wb") as dst:
            shutil.copyfileobj(src, dst)
    return out


def ensure_demo_logs(base_dir):
    """Đảm bảo cả 2 file demo tồn tại. Trả về {"small": path|None, "big": path|None}."""
    small = os.path.join(_demo_dir(base_dir), SMALL_NAME)
    if not os.path.exists(small):
        small = make_small_demo(base_dir)
    return {"small": small, "big": ensure_big_demo(base_dir)}


if __name__ == "__main__":
    import sys
    # Console Windows hay dùng cp1252 -> in tiếng Việt bị crash; ép UTF-8
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    here = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))  # thư mục dự án
    paths = ensure_demo_logs(here)
    for key in ("small", "big"):
        p = paths[key]
        if not p:
            print(f"[{key}] KHÔNG TẠO ĐƯỢC (thiếu file nguồn)")
            continue
        with open(p, encoding="utf-8", errors="ignore") as f:
            n = sum(1 for _ in f)
        print(f"[{key}] {p} -> {n:,} dòng, {os.path.getsize(p) / 1024 / 1024:.1f} MB")
    print(f"Tham chiếu: P99 = {P99_REF:,.0f} bytes")
