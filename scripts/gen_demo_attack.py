# -*- coding: utf-8 -*-
"""Sinh `data/demo_attack.log` (3.507 dòng) đúng spec BAO_CAO 5a.

3 kịch bản tấn công + 10 host bình thường, kiểm chứng với baseline mặc định
(mu=35.78, sigma=877.52, P99=3421948 trong data/baseline_rules.json):
  1. attacker-flood.bot : 3000 req            -> Z = 3.38 > 3 (Traffic cao)
  2. scanner-99.bot     : 300 req, 81% 404    -> error_rate 81% > 50% (Scanner)
  3. leech-big.bot      : 5 req x 5.000.000 B -> max_bytes > P99 (Tài nguyên lớn)
  4. user-00..09.home.vn: 10 host x ~20 req   -> sạch (đối chứng, có cả 304 bytes "-")

Tổng: 3000 + 300 + 5 + 202 = 3507 dòng. File *.log đã gitignore.
"""

import random

SEED = 7
OUTPUT = "data/demo_attack.log"


def main():
    rng = random.Random(SEED)
    lines = []

    # 1) Flood: 3000 request dồn dập, response bình thường.
    for i in range(3000):
        s = i % 60
        lines.append(
            f"attacker-flood.bot - - [01/Aug/1995:00:{s:02d}:{i % 60:02d} -0400] "
            f'"GET /page{i % 100}.html HTTP/1.0" 200 1204')

    # 2) Scanner: 300 request, 243 x 404 (81%) trên 250 URI /admin*.
    err = 0
    for i in range(300):
        is_err = i % 100 < 81  # 81/100 -> 81%
        status = 404 if is_err else 200
        err += is_err
        lines.append(
            f"scanner-99.bot - - [01/Aug/1995:01:{i // 60:02d}:{i % 60:02d} -0400] "
            f'"GET /admin/path{i % 250} HTTP/1.0" {status} 532')
    assert err == 243, err  # 243/300 = 81%

    # 3) Leech: 5 request tải file nhạy cảm 12MB.
    # Dùng 12MB (thay vì 5MB) để vượt cả P99 baseline cũ (3.4MB) lẫn P99 mới
    # từ file training_2020 (~10MB, do leech training 5-10MB).
    for i in range(5):
        lines.append(
            f"leech-big.bot - - [01/Aug/1995:02:00:{i:02d} -0400] "
            f'"GET /videos/bigfile.zip HTTP/1.0" 200 12000000')

    # 4) Nền bình thường: 10 host, 202 dòng (kèm 304 bytes "-" như log thật).
    per_host = [20] * 9 + [22]  # 9x20 + 22 = 202
    for h, n in enumerate(per_host):
        for i in range(n):
            if i % 10 == 9:
                lines.append(
                    f"user-{h:02d}.home.vn - - [01/Aug/1995:03:{h:02d}:{i:02d} -0400] "
                    f'"GET /home HTTP/1.0" 304 -')
            else:
                lines.append(
                    f"user-{h:02d}.home.vn - - [01/Aug/1995:03:{h:02d}:{i:02d} -0400] "
                    f'"GET /index.html HTTP/1.0" 200 {rng.randint(1000, 9000)}')

    assert len(lines) == 3507, len(lines)
    with open(OUTPUT, "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines) + "\n")
    print(f"[XONG] {OUTPUT}: {len(lines)} dòng")


if __name__ == "__main__":
    main()
