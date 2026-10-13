# -*- coding: utf-8 -*-
"""Pipeline THUẦN PYTHON — cùng bài toán với `spark_pipeline.py` nhưng KHÔNG dùng Spark.

MỤC ĐÍCH: so sánh tốc độ/kết quả giữa 2 cách xử lý cùng bộ log 3,3GB:
    - Spark (spark_pipeline.py): đọc phân tán trên cụm Docker -> groupBy -> collect bảng host.
    - Python thuần (file này)  : 1 vòng lặp for đọc stream trên 1 tiến trình -> dict gom theo host.

Kết quả xuất ra CÙNG schema với bản Spark (3 CSV + baseline_rules.json) nên dashboard
`app/app.py` và `detector.py` đọc được nguyên xi, KHÔNG phải sửa 1 dòng nào.

Điểm khác biệt CÓ CHỦ ĐÍCH giữa 2 bản (để trả lời câu hỏi "sao số liệu lệch chút"):
    - unique_endpoints : Spark dùng approx_count_distinct (HyperLogLog, sai ~5%)
                         -> bản này đếm CHÍNH xác bằng set (nên số có thể khác vài %).
    - P50/P90/P99      : Spark dùng approxQuantile(relativeError=0.01)
                         -> bản này tính CHÍNH xác bằng numpy.quantile (lệch <1%).
    - Các số còn lại (tổng dòng, n_hosts, success_rate, mu/sigma, số host Z>3, F1 top-k)
      phải TRÙNG KHỚP gần như tuyệt đối.

Cách chạy (xem README):
    py -3.11 pipeline/py_pipeline.py --input "data/*.log" --output data/processed

Giữ nguyên 4 option của bản Spark: --input / --output / --baseline / --no-ablate
(riêng --master bỏ đi vì không có Spark để nối).
"""

import argparse
import glob
import json
import math
import os
import re
import sys
import time
from array import array
from collections import defaultdict

# Console Windows có thể mã hoá khác khi bị pipe -> ép UTF-8 để in tiếng Việt không lỗi
try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
except (AttributeError, ValueError):
    pass

# ---------------------------------------------------------------------------
# REGEX DÙNG CHUNG — GIỐNG HỆT spark_pipeline.LOG_PATTERN (7 group, chịu-bẩn).
#   group 1 = host | 2 = timestamp | 3 = method | 4 = resource | 5 = protocol (bỏ qua)
#   group 6 = status (3 chữ số) | 7 = bytes (số hoặc "-")
# Không neo `$` ở cuối nên parse được cả NASA Common lẫn E-commerce Combined.
# ---------------------------------------------------------------------------
LOG_PATTERN = re.compile(
    r'^(\S+)\s+\S+\s+\S+\s+\[([^\]]+)\]\s+"(\S+)\s*(\S*)\s*(\S*)"\s+(\d{3})\s+(\S+)'
)

# Bảng tháng cho cách parse thời gian CHẠY NHANH (thay vì strptime 11.9 triệu lần ~40s).
# "01/Aug/1995:00:00:01 -0400" -> chỉ slice theo vị trí cố định + map tháng.
_MONTH = {"Jan": 1, "Feb": 2, "Mar": 3, "Apr": 4, "May": 5, "Jun": 6,
          "Jul": 7, "Aug": 8, "Sep": 9, "Oct": 10, "Nov": 11, "Dec": 12}


def parse_ts(ts):
    """Parse timestamp log -> chuỗi ngày 'YYYY-MM-DD'. Trả None nếu không hợp lệ
    (bản Spark: to_timestamp lỗi -> NULL -> dòng bị lọc; ở đây y hệt: trả None -> dòng bị loại)."""
    # Kiểu chuẩn dd/MMM/yyyy:HH:mm:ss Z — 25 ký tự (vd "01/Aug/1995:00:00:01 -0400")
    if len(ts) >= 20 and ts[2] == "/" and ts[6] == "/" and ts[11] == ":":
        try:
            day = int(ts[0:2])
            month = _MONTH.get(ts[3:6])
            year = int(ts[7:11])
            hh = int(ts[12:14])
            mm = int(ts[15:17])
            ss = int(ts[18:20])
        except ValueError:
            return None
        if month and 1 <= day <= 31 and 0 <= hh <= 23 and 0 <= mm <= 59 and 0 <= ss <= 60:
            return f"{year:04d}-{month:02d}-{day:02d}"
    # Dự phòng cho định dạng lạ: strptime chính thống (chậm nhưng chỉ gọi khi nhánh nhanh trượt)
    from datetime import datetime
    try:
        return datetime.strptime(ts, "%d/%b/%Y:%H:%M:%S %z").strftime("%Y-%m-%d")
    except ValueError:
        return None


def parse_args():
    p = argparse.ArgumentParser(
        description="Web Log Analytics — THUẦN PYTHON (không Spark, không Java)")
    p.add_argument("--input", default=os.environ.get("INPUT_PATH", "data/*.log"),
                   help="File log, thư mục, hoặc glob (vd: data/*.log)")
    p.add_argument("--output", default=os.environ.get("OUTPUT_DIR", "data/processed"),
                   help="Thư mục xuất 3 file CSV (mặc định data/processed — dashboard đọc sẵn)")
    p.add_argument("--baseline", default=os.environ.get("BASELINE_PATH"),
                   help="Đường dẫn ghi baseline_rules.json. Bỏ trống = suy từ --output "
                        "(data/processed -> data/baseline_rules.json, đúng chỗ dashboard đọc)")
    p.add_argument("--no-ablate", action="store_true",
                   help="Bỏ bước ablation (chạy lại 8 model trên 3 feature đã bỏ total_requests)")
    return p.parse_args()


def resolve_inputs(input_path):
    """Chuẩn hoá --input thành LIST đường dẫn file (giống logic resolve_inputs của Spark).

    Hỗ trợ NHIỀU pattern phân cách bằng dấu phẩy (vd "data/*.log,data/synth/*.log")
    — mỗi pattern tự resolve rồi gộp + dedupe, giữ thứ tự.
    """
    paths = []
    for pat in input_path.split(","):
        pat = pat.strip()
        if not pat:
            continue
        if os.path.isdir(pat):
            paths += sorted(glob.glob(os.path.join(pat, "*")))
        elif any(ch in pat for ch in "*?["):
            sub = sorted(glob.glob(pat))
            if not sub:
                print(f"[LỖI] Glob không khớp file nào: {pat}", file=sys.stderr)
                sys.exit(1)
            paths += sub
        elif os.path.exists(pat):
            paths.append(pat)
        else:
            print(f"[LỖI] Không tìm thấy input: {pat}", file=sys.stderr)
            print('       Vd: --input "data/*.log"  hoặc  --input "data/*.log,data/synth/*.log"',
                  file=sys.stderr)
            sys.exit(1)
    # dedupe giữ thứ tự (pattern có thể overlap)
    seen, uniq = set(), []
    for p in paths:
        k = os.path.normpath(p)
        if k not in seen:
            seen.add(k)
            uniq.append(p)
    if not uniq:
        print(f"[LỖI] Không có file nào trong: {input_path}", file=sys.stderr)
        sys.exit(1)
    return uniq


# ============================================================================
# BƯỚC 1 — ĐỌC + PARSE + GOM (1 lần duyệt duy nhất qua toàn bộ log thô)
# ============================================================================
def collect(paths, progress_every=1_000_000):
    """Duyệt stream từng dòng, gom thẳng vào bộ đếm theo host + theo ngày.

    Trả (hosts, daily, bytes_arr, total_valid, n_dropped):
      hosts[host] = [requests, errors, bytes_sum, set(hash(resource))]  (4 đặc trưng/host)
      daily[date] = [requests, total_bytes]
      bytes_arr   = array('q') toàn bộ bytes -> tính phân vị sau
      total_valid = số dòng parse THÀNH CÔNG (= df.count() của Spark)
      n_dropped   = số dòng rớt regex/thời gian/số (Spark cũng lọc các dòng này)
    """
    hosts = {}
    daily = defaultdict(lambda: [0, 0])
    bytes_arr = array("q")          # int64/ô -> ~8 bytes * 11.9M ≈ 95MB
    total_valid = n_dropped = 0
    t0 = time.perf_counter()

    for path in paths:
        # errors="replace" để file log có byte lạ không làm sập job (Spark cũng đọc được)
        with open(path, encoding="utf-8", errors="replace") as f:
            for line in f:
                total_valid += 1   # đếm tạm, rớt parse sẽ hoàn lại ở dưới
                m = LOG_PATTERN.match(line)
                if not m:
                    n_dropped += 1
                    total_valid -= 1
                    continue
                host = m.group(1)
                status_raw = m.group(6)
                bytes_raw = m.group(7)
                if not host or len(status_raw) != 3:
                    n_dropped += 1
                    total_valid -= 1
                    continue
                date = parse_ts(m.group(2))
                if date is None:
                    n_dropped += 1
                    total_valid -= 1
                    continue
                if bytes_raw == "-":
                    nbytes = 0
                else:
                    try:
                        nbytes = int(bytes_raw)
                    except ValueError:
                        n_dropped += 1
                        total_valid -= 1
                        continue
                    if nbytes < 0:
                        n_dropped += 1
                        total_valid -= 1
                        continue
                try:
                    status = int(status_raw)
                except ValueError:
                    n_dropped += 1
                    total_valid -= 1
                    continue

                h = hosts.get(host)
                if h is None:
                    h = [0, 0, 0, set()]
                    hosts[host] = h
                h[0] += 1
                if status >= 400:
                    h[1] += 1
                h[2] += nbytes
                # set hash(resource) thay vì set[str]: RAM nhẹ hơn nhiều mà số distinct
                # gần như không đổi (va chạm hash 64-bit xác suất ~0)
                h[3].add(hash(m.group(4)))

                d = daily[date]
                d[0] += 1
                d[1] += nbytes
                bytes_arr.append(nbytes)

                if total_valid % progress_every == 0:
                    el = time.perf_counter() - t0
                    print(f"[PARSE] {total_valid:,} dòng hợp lệ ... ({el:.0f}s)", flush=True)

    print(f"[TIME] đọc+parse+gom = {time.perf_counter() - t0:.1f}s")
    return hosts, daily, bytes_arr, total_valid, n_dropped


# ============================================================================
# BƯỚC 2 — THỐNG KÊ MÔ TẢ + BẢNG NGÀY + Z-SCORE (hàm tương ứng của Spark)
# ============================================================================
def descriptive_stats(bytes_arr):
    """1) Mean + P50/P90/P99 của bytes — CHÍNH xác (Spark: approxQuantile relativeError=0.01)."""
    t0 = time.perf_counter()
    import numpy as np
    b = np.frombuffer(bytes_arr, dtype=np.int64)   # view 0-copy trên array('q')
    mean_bytes = float(b.mean()) if len(b) else 0.0
    if len(b):
        p50, p90, p99 = (float(x) for x in np.quantile(b, [0.5, 0.9, 0.99]))
    else:
        p50 = p90 = p99 = 0.0
    print(f"[STATS] mean={mean_bytes:.1f} | P50={p50} | P90={p90} | P99={p99}")
    print(f"[TIME] stats (quantile) = {time.perf_counter() - t0:.1f}s")
    return {"mean_bytes": mean_bytes, "p50": p50, "p90": p90, "p99": p99}


def daily_traffic(daily):
    """2) Bảng requests/ngày + Moving Average 3 ngày.

    MA3 dùng khung trượt [-2, 0] như Window(rowsBetween(-2,0)) của Spark
    -> pandas rolling(3, min_periods=1): ngày đầu lấy TB số ngày ĐÃ có.
    """
    t0 = time.perf_counter()
    import pandas as pd
    rows = [(d, v[0], v[1]) for d, v in daily.items()]
    rows.sort(key=lambda r: r[0])          # Spark orderBy("date")
    df = pd.DataFrame(rows, columns=["date", "requests", "total_bytes"])
    df["avg_bytes"] = df["total_bytes"] / df["requests"]
    df["moving_avg_3d"] = df["requests"].rolling(3, min_periods=1).mean()
    print(f"[TIME] bảng ngày + MA3 = {time.perf_counter() - t0:.1f}s")
    return df[["date", "requests", "total_bytes", "avg_bytes", "moving_avg_3d"]]


def zscore_features(hosts):
    """3) Bảng host + Z-Score + bảng đặc trưng đa biến (ghép 2 bước của Spark cho gọn 1 pass).

    - mu/sigma tính trên TỔNG SỐ request của 333k host.
      ĐÚNG kiểu của Spark: F.stddev = stddev_samp -> pandas .std(ddof=1).
    - Z = (x - mu)/sigma, gắn cờ Z > 3 (như nhau với bản Spark).
    - 4 feature/host: total_requests, error_rate, unique_endpoints, avg_bytes.
    """
    t0 = time.perf_counter()
    import pandas as pd
    rows = [(host, h[0], h[1], len(h[3]), h[2]) for host, h in hosts.items()]
    df = pd.DataFrame(rows, columns=["host", "total_requests", "errors",
                                     "unique_endpoints", "bytes_sum"])
    df["error_rate"] = df["errors"] / df["total_requests"]
    df["avg_bytes"] = df["bytes_sum"] / df["total_requests"]
    df["true_label"] = 0

    mu = float(df["total_requests"].mean()) if len(df) else 0.0
    sigma = float(df["total_requests"].std(ddof=1)) if len(df) > 1 else 0.0
    sigma_safe = sigma if sigma > 0 else 1.0
    df["z_score"] = (df["total_requests"] - mu) / sigma_safe

    anomalies = (df.loc[df["z_score"] > 3, ["host", "total_requests", "z_score"]]
                   .sort_values("z_score", ascending=False)
                   .reset_index(drop=True))
    df.loc[df["z_score"] > 3, "true_label"] = 1
    print(f"[ZSCORE] mu={mu:.2f} sigma={sigma:.2f} -> {len(anomalies)} host có Z > 3")
    print(f"[TIME] zscore + features = {time.perf_counter() - t0:.1f}s")

    feats = df[["host", "total_requests", "error_rate", "unique_endpoints",
                "avg_bytes", "true_label"]].copy()
    return anomalies, feats, mu, sigma


# ============================================================================
# BƯỚC 4 — 8 MÔ HÌNH: dán lại từ spark_pipeline.compare_models (giữ nguyên
# toàn bộ cách đo top-k / contamination / ablation để 2 bản so sánh được)
# ============================================================================
def compare_models(pdf, ablate=True):
    """Trích xuất đặc trưng + so sánh 8 mô hình, F1/Precision/Recall & runtime.

    (Docstring chi tiết nằm trong spark_pipeline.compare_models — file này GIỐNG HỆT
     về mặt thuật toán: cùng StandardScaler, cùng top-k, cùng contamination, cùng ablation,
     cùng random_state=42. Khác mỗi chỗ đầu vào: nhận pandas DataFrame thay vì DataFrame Spark.)
    """
    FEATURES = ["total_requests", "error_rate", "unique_endpoints", "avg_bytes"]
    try:
        from sklearn.preprocessing import StandardScaler
        from sklearn.cluster import KMeans
        from sklearn.metrics import f1_score, precision_score, recall_score
        from pyod.models.ecod import ECOD
        from pyod.models.iforest import IForest
        from pyod.models.cblof import CBLOF
        from pyod.models.lof import LOF
        from pyod.models.copod import COPOD

        n = len(pdf)
        if n == 0:
            return pdf, {}, {}, {}, {}, {}, {}, {}
        y_true = pdf["true_label"].to_numpy(dtype=int)
        Xs = StandardScaler().fit_transform(pdf[FEATURES].fillna(0).to_numpy(dtype=float))

        rate = max(float(y_true.sum()) / n, 1.0 / n)
        n_flag = max(1, math.ceil(rate * n))
        print(f"[EVAL] nhãn giả Z-Score: {int(y_true.sum())}/{n} host = {rate:.6%} "
              f"-> top-k mỗi model = {n_flag} cờ")

        # pyod không chịu contamination < 0.001 -> kẹp như bản Spark (để tái lập bảng cũ)
        contamination = max(0.001, min(0.4, rate if rate > 0 else 0.01))

        f1_topk, f1_contam, f1_ablate = {}, {}, {}
        precision_scores, recall_scores = {}, {}
        runtimes, runtimes_ablate = {}, {}

        def _minmax(a):
            lo, hi = float(min(a)), float(max(a))
            return [(v - lo) / (hi - lo) for v in a] if hi > lo else [0.0] * len(a)

        def _topk(scores, rate_):
            if not scores:
                return []
            k = max(1, math.ceil(rate_ * len(scores)))
            cutoff = sorted(scores)[len(scores) - k]
            return [1 if s >= cutoff else 0 for s in scores]

        def _metrics(labels):
            p = float(precision_score(y_true, labels, zero_division=0))
            r = float(recall_score(y_true, labels, zero_division=0))
            f = float(f1_score(y_true, labels, zero_division=0))
            return f, p, r

        def _fit_singles(X, write_cols):
            import time as _t
            factories = {
                "ecod": lambda: ECOD(contamination=contamination),
                "iforest": lambda: IForest(n_estimators=100, contamination=contamination,
                                           random_state=42),
                "cblof": lambda: CBLOF(n_clusters=8, contamination=contamination,
                                       random_state=42),
                "lof": lambda: LOF(n_neighbors=20, contamination=contamination),
                "copod": lambda: COPOD(contamination=contamination),
            }
            scores, f1t, f1c, rt = {}, {}, {}, {}
            for name, ctor in factories.items():
                t0 = _t.time()
                model = ctor()
                model.fit(X)
                dt = _t.time() - t0
                rt[name] = round(dt, 3)
                sc = [float(v) for v in model.decision_scores_]
                scores[name] = sc
                labels_topk = _topk(sc, rate)
                labels_contam = [int(v) for v in list(model.labels_)]
                f1t[name], _, _ = _metrics(labels_topk)
                f1c[name], _, _ = _metrics(labels_contam)
                if write_cols:
                    pdf[name + "_label"] = labels_contam
                    pdf[name + "_label_topk"] = labels_topk
                print(f"[{name.upper()}] F1(top-k={n_flag} cờ) = {f1t[name]:.4f} | "
                      f"F1(contamination={contamination}) = {f1c[name]:.4f} | {dt:.2f}s")
            return scores, f1t, f1c, rt

        def _eval_hybrids(scores, X, write_cols, rt_out):
            import time as _t
            t0 = _t.time()
            n_clusters = max(2, min(8, n))
            km_dist = (KMeans(n_clusters=n_clusters, n_init=10, random_state=42)
                       .fit(X).transform(X).min(axis=1))
            kmeans_dt = round(_t.time() - t0, 3)
            pairs = {
                "hybrid": (list(km_dist), scores["iforest"], f"KMeans k={n_clusters} + IForest"),
                "hybrid_kmeans_lof": (list(km_dist), scores["lof"], f"KMeans k={n_clusters} + LOF"),
                "hybrid_iforest_copod": (scores["iforest"], scores["copod"], "IForest + COPOD"),
            }
            out = {}
            for hname, (sa, sb, desc) in pairs.items():
                t0 = _t.time()
                fused = [0.5 * a + 0.5 * b for a, b in zip(_minmax(sa), _minmax(sb))]
                labels = _topk(fused, rate)
                dt = _t.time() - t0
                if write_cols:
                    pdf[hname + "_label"] = labels
                f, p_, r_ = _metrics(labels)
                rt_out[hname] = round(dt, 3)
                out[hname] = (f, p_, r_, dt, desc)
            return out, kmeans_dt

        scores, f1_topk, f1_contam, rt = _fit_singles(Xs, write_cols=True)
        runtimes.update(rt)
        hybrids_out, kmeans_dt = _eval_hybrids(scores, Xs, write_cols=True, rt_out=runtimes)
        runtimes["kmeans_dist"] = kmeans_dt
        for hname, (f, p_, r_, dt, desc) in hybrids_out.items():
            f1_topk[hname] = f
            precision_scores[hname] = p_
            recall_scores[hname] = r_
            f1_contam[hname] = f
            print(f"[{hname.upper()}] F1(top-k={n_flag} cờ) = {f:.4f} P = {p_:.4f} R = {r_:.4f} "
                  f"({desc}, ngưỡng top {rate:.4%}) | {dt:.2f}s")

        for name in ("ecod", "iforest", "cblof", "lof", "copod"):
            labels_topk = _topk(scores[name], rate)
            _, precision_scores[name], recall_scores[name] = _metrics(labels_topk)

        if ablate:
            FEATURES_ABLATE = ["error_rate", "unique_endpoints", "avg_bytes"]
            print("[ABLATION] bỏ feature `total_requests` -> chạy lại 8 model trên 3 feature còn lại")
            Xa = StandardScaler().fit_transform(
                pdf[FEATURES_ABLATE].fillna(0).to_numpy(dtype=float))
            scores_a, f1_ablate, _, rt_a = _fit_singles(Xa, write_cols=False)
            runtimes_ablate.update(rt_a)
            hy_a, kmeans_dt_a = _eval_hybrids(scores_a, Xa, write_cols=False,
                                              rt_out=runtimes_ablate)
            runtimes_ablate["kmeans_dist"] = kmeans_dt_a
            for hname, (f, p_, r_, dt, desc) in hy_a.items():
                f1_ablate[hname] = f
            print("[ABLATION] " + " ".join(f"{k.upper()}={v:.4f}"
                                           for k, v in sorted(f1_ablate.items())))

        return (pdf, f1_topk, f1_contam, f1_ablate,
                precision_scores, recall_scores, runtimes, runtimes_ablate)
    except ImportError as e:
        print(f"[MODELS] Bỏ qua (thiếu thư viện: {e}). "
              f"Chạy: py -3.11 -m pip install pyod scikit-learn rồi chạy lại.")
        return pdf, {}, {}, {}, {}, {}, {}, {}


def main():
    args = parse_args()
    paths = resolve_inputs(args.input)
    os.makedirs(args.output, exist_ok=True)

    # Baseline: y hệt cách suy luận của spark_pipeline (local -> data/baseline_rules.json)
    if args.baseline:
        baseline_path = args.baseline
    elif os.path.normpath(args.output) == os.path.normpath("data/processed"):
        baseline_path = os.path.join("data", "baseline_rules.json")
    else:
        baseline_path = os.path.join(args.output, "baseline_rules.json")
    if os.path.dirname(baseline_path):
        os.makedirs(os.path.dirname(baseline_path), exist_ok=True)

    print(f"[ENGINE] pure-python (không Spark) | python {sys.version.split()[0]}")
    print(f"[ĐỌC] {', '.join(paths)}")
    t_start = time.perf_counter()

    hosts, daily, bytes_arr, total, n_dropped = collect(paths)
    print(f"[SẠCH] {total} bản ghi hợp lệ | [DROP] {n_dropped} dòng không hợp lệ "
          f"({n_dropped / max(total + n_dropped, 1):.3%})")

    n_hosts = len(hosts)
    # success_rate: tỉ lệ status < 400 (tính lại từ dict host để không duyệt thêm lần nào)
    ok = total - sum(h[1] for h in hosts.values())
    success_rate = ok / total if total else 0.0

    desc = descriptive_stats(bytes_arr)
    daily_df = daily_traffic(daily)
    anomalies, feats, mu, sigma = zscore_features(hosts)

    t0 = time.perf_counter()
    (pdf, f1_topk, f1_contam, f1_ablate, precision_scores, recall_scores,
     runtimes, runtimes_ablate) = compare_models(feats, ablate=not args.no_ablate)
    models_sec = time.perf_counter() - t0

    # ---- XUẤT 3 CSV (cùng tên + cùng schema với bản Spark -> app.py đọc được) ----
    t0 = time.perf_counter()
    daily_df.to_csv(os.path.join(args.output, "daily_traffic.csv"), index=False)
    anomalies.to_csv(os.path.join(args.output, "anomalies_zscore.csv"), index=False)
    pdf.to_csv(os.path.join(args.output, "host_features_ecod.csv"), index=False)
    print(f"[XUẤT] 3 CSV vào {args.output}/")
    write_sec = time.perf_counter() - t0

    # ---- XUẤT NGƯỠNG (bộ key GIỐNG HỆT spark_pipeline.main) ----
    baseline = {
        "mu": mu, "sigma": sigma,
        "mean_bytes": desc["mean_bytes"],
        "p50": desc["p50"], "p90": desc["p90"], "p99": desc["p99"],
        "z_threshold": 3,
        "error_rate_threshold": 0.5,
        "f1_ecod_vs_zscore": f1_topk.get("ecod"),
        "f1_scores": f1_topk,
        "f1_scores_contamination": f1_contam,
        "f1_scores_ablate": f1_ablate,
        "precision_scores": precision_scores,
        "recall_scores": recall_scores,
        "eval_cutoff": "top-k",
        "eval_note": "f1_scores = top-k dùng chung tỉ lệ rate của nhãn giả Z-Score (công bằng cho cả 8 model); "
                     "f1_scores_contamination = đường cũ, model đơn để pyod cắt ở contamination bị kẹp 0.001 "
                     "nên gắn ~3x số cờ -> trần F1 chỉ ~0.51; f1_scores_ablate = bỏ feature total_requests "
                     "để đo label leakage.",
        "runtimes": runtimes,
        "runtimes_ablate": runtimes_ablate,
        "total_requests": total, "n_hosts": n_hosts,
        "success_rate": success_rate,
        "total_records": total,
        "p50_bytes": desc["p50"], "p90_bytes": desc["p90"], "p99_bytes": desc["p99"],
        "mu_requests": mu, "sigma_requests": sigma, "threshold_z": 3.0,
        # ---- 3 key THÊM CHO RIÊNG BẢN PYTHON (app.py chỉ đọc key quen thuộc nên thừa không sao)
        "engine": "pure-python",
        "n_dropped": n_dropped,
        "wall_seconds": round(time.perf_counter() - t_start, 1),
        "phase_seconds": {"models": round(models_sec, 1), "write_csv": round(write_sec, 1)},
    }
    with open(baseline_path, "w", encoding="utf-8") as f:
        json.dump(baseline, f, indent=2, ensure_ascii=False)
    print(f"[XUẤT] {baseline_path}")

    wall = time.perf_counter() - t_start
    print(f"[TIME] models (8) = {models_sec:.1f}s | ghi CSV = {write_sec:.1f}s")
    print(f"[TIME] ===== TỔNG THUẦN PYTHON = {wall:.1f}s =====")
    print("[XONG] Pipeline thuần Python hoàn tất.")


if __name__ == "__main__":
    main()
