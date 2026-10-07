# -*- coding: utf-8 -*-
"""Sinh file training `training_2020.log` (~2GB, mốc Jan/2020) cho Spark pipeline.

- Giữ nguyên `demo_attack_big.log` (Tab2 demo nhanh). File này CHỈ phục vụ
  tầng Spark batch (`--input /data/training_2020.log`), không đưa qua Tab2
  vì Tab2 đọc full RAM sẽ treo với file 2GB.
- Format Combined Log, khớp LOG_PATTERN của spark_pipeline.py và
  timestamp `dd/MMM/yyyy:HH:mm:ss +0700` để `to_timestamp` parse được.
- Phân bố heavy-tail (300k host nền ~35 req + ~100 host tấn công) để giữ
  nhãn giả Z>3 có ý nghĩa (tỉ lệ dị biệt ~0.03% như baseline cũ).
- Ghi streaming theo batch, seed cố định 42 để tái lập được.

Dùng:
    python3 scripts/gen_training_2020.py --mode sample --output /tmp/sample_2020.log --sample-lines 10000
    python3 scripts/gen_training_2020.py --mode full --output data/training_2020.log
"""

import argparse
import random
import sys

SEED = 42

# ---- Cấu hình quy mô (đích ~2GB / ~11.7M dòng @ ~170B/dòng) ----
N_NORMAL_HOSTS = 300_000
NORMAL_MIN_REQ, NORMAL_MAX_REQ = 5, 65      # TB ~35 req/host
N_FLOOD, FLOOD_MIN_REQ, FLOOD_MAX_REQ = 50, 15_000, 35_000
N_SCANNER, SCANNER_MIN_REQ, SCANNER_MAX_REQ = 30, 2_000, 5_000
N_LEECH, LEECH_MIN_REQ, LEECH_MAX_REQ = 20, 30, 80
BATCH = 50_000

NORMAL_RES = ["/", "/home", "/cart", "/search?q=laptop", "/category/phone",
              "/category/laptop", "/checkout", "/login"]
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64)"
REF = "https://shop.vn/"


def ts(rng, day_lo=1, day_hi=30):
    day = rng.randint(day_lo, day_hi)
    return (f"{day:02d}/Jan/2020:{rng.randint(0, 23):02d}:"
            f"{rng.randint(0, 59):02d}:{rng.randint(0, 59):02d} +0700")


def normal_bytes(rng):
    r = rng.random()
    if r < 0.50:
        return str(rng.randint(500, 8000))
    if r < 0.80:
        return str(rng.randint(8000, 40000))
    if r < 0.95:
        return str(rng.randint(40000, 300000))
    return str(rng.randint(300000, 2000000))


def normal_status_bytes(rng):
    r = rng.random()
    if r < 0.90:
        return 200, normal_bytes(rng)
    if r < 0.95:
        return 304, "-"          # response không body -> bytes "-"
    if r < 0.98:
        return 404, normal_bytes(rng)
    if r < 0.995:
        return 500, normal_bytes(rng)
    return 301, normal_bytes(rng)


def normal_resource(rng):
    r = rng.random()
    if r < 0.35:
        return f"/product/{rng.randint(1, 50000)}"
    if r < 0.60:
        return f"/image/{rng.randint(1, 20000)}.jpg"
    return rng.choice(NORMAL_RES)


def gen_normal(rng, host, out):
    n = rng.randint(NORMAL_MIN_REQ, NORMAL_MAX_REQ)
    for _ in range(n):
        method = "POST" if rng.random() < 0.08 else "GET"
        status, nbytes = normal_status_bytes(rng)
        out.append(f'{host} - - [{ts(rng)}] "{method} {normal_resource(rng)} '
                   f'HTTP/1.1" {status} {nbytes} "{REF}" "{UA}" "-"')


def gen_flood(rng, idx, out):
    host = f"attacker-flood-{idx:02d}.bot"
    n = rng.randint(FLOOD_MIN_REQ, FLOOD_MAX_REQ)
    for i in range(n):  # dồn 18-19/Jan để tạo spike theo ngày
        out.append(f'{host} - - [{ts(rng, 18, 19)}] "GET /product/{i % 50000} '
                   f'HTTP/1.1" 200 {rng.randint(1000, 8000)} "{REF}" "{UA}" "-"')


def gen_scanner(rng, idx, out):
    host = f"scanner-{idx:02d}.bot"
    n = rng.randint(SCANNER_MIN_REQ, SCANNER_MAX_REQ)
    paths = ["/admin", "/admin/login.php", "/wp-login.php", "/.env",
             "/api/v1/users", "/phpmyadmin", "/server-status"]
    for _ in range(n):
        status = 404 if rng.random() < 0.8 else 200
        out.append(f'{host} - - [{ts(rng, 20, 22)}] "GET {rng.choice(paths)} '
                   f'HTTP/1.1" {status} {rng.randint(300, 3000)} "{REF}" "{UA}" "-"')


def gen_leech(rng, idx, out):
    host = f"leech-{idx:02d}.bot"
    n = rng.randint(LEECH_MIN_REQ, LEECH_MAX_REQ)
    for _ in range(n):
        out.append(f'{host} - - [{ts(rng, 25, 26)}] "GET /videos/bigfile.zip '
                   f'HTTP/1.1" 200 {rng.randint(5000000, 10000000)} "{REF}" "{UA}" "-"')


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["sample", "full"], default="sample")
    ap.add_argument("--output", required=True)
    ap.add_argument("--sample-lines", type=int, default=10000)
    args = ap.parse_args()

    rng = random.Random(SEED)
    total_lines, total_bytes = 0, 0
    buf = []

    def flush(fh):
        nonlocal total_lines, total_bytes
        if buf:
            chunk = "\n".join(buf) + "\n"
            fh.write(chunk)
            total_bytes += len(chunk.encode("utf-8"))
            total_lines += len(buf)
            buf.clear()

    with open(args.output, "w", encoding="utf-8") as fh:
        if args.mode == "sample":
            # Sample nhỏ nhưng đủ 3 kịch bản tấn công + nền để validate regex.
            for i in range(150):
                gen_normal(rng, f"user-{i:06d}.home.vn", buf)
            flush(fh)
            # Mini-attack: dồn 1 host flood + scanner + leech (đủ để check 3 rule).
            rng_mini = random.Random(SEED)
            for i in range(2000):
                buf.append(f'attacker-flood-00.bot - - [{ts(rng_mini, 18, 19)}] '
                           f'"GET /product/{i % 50000} HTTP/1.1" 200 5000 '
                           f'"{REF}" "{UA}" "-"')
            for _ in range(500):
                buf.append(f'scanner-00.bot - - [{ts(rng_mini, 20, 22)}] '
                           f'"GET /admin HTTP/1.1" 404 500 '
                           f'"{REF}" "{UA}" "-"')
            for _ in range(20):
                buf.append(f'leech-00.bot - - [{ts(rng_mini, 25, 26)}] '
                           f'"GET /videos/bigfile.zip HTTP/1.1" 200 6000000 '
                           f'"{REF}" "{UA}" "-"')
            flush(fh)
        else:
            for i in range(N_NORMAL_HOSTS):
                gen_normal(rng, f"user-{i:06d}.home.vn", buf)
                if len(buf) >= BATCH:
                    flush(fh)
                if (i + 1) % 30000 == 0:
                    print(f"[GEN] {i + 1}/{N_NORMAL_HOSTS} hosts nền "
                          f"-> {total_lines:,} dòng ({total_bytes / 1e9:.2f} GB)",
                          flush=True)
            for i in range(N_FLOOD):
                gen_flood(rng, i, buf)
                flush(fh)
            print(f"[GEN] xong flood -> {total_lines:,} dòng", flush=True)
            for i in range(N_SCANNER):
                gen_scanner(rng, i, buf)
                flush(fh)
            for i in range(N_LEECH):
                gen_leech(rng, i, buf)
                flush(fh)
            flush(fh)

    # Sample mode: cắt file về đúng sample-lines (tránh file phình do batch).
    if args.mode == "sample" and total_lines > args.sample_lines:
        with open(args.output, encoding="utf-8") as fh:
            lines = fh.read().splitlines()[:args.sample_lines]
        with open(args.output, "w", encoding="utf-8") as fh:
            fh.write("\n".join(lines) + "\n")
        total_lines = len(lines)
        total_bytes = sum(len(l.encode("utf-8")) + 1 for l in lines)

    print(f"[XONG] {args.output}: {total_lines:,} dòng, "
          f"{total_bytes / 1e9:.3f} GB ({total_bytes / 1e6:.1f} MB)")
    if args.mode == "full" and total_bytes < 1.5e9:
        print("[CẢNH BÁO] File < 1.5GB, nhỏ hơn mục tiêu 2GB!",
              file=sys.stderr)


if __name__ == "__main__":
    main()
