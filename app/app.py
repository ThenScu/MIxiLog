# -*- coding: utf-8 -*-
"""TẦNG 2 — INTERACTIVE DASHBOARD (Streamlit).

- Tab 1 "Báo cáo Lịch sử": đọc các CSV do Spark xuất ra (data/processed/) + baseline_rules.json.
- Tab 2 "Kiểm tra Trực tiếp": upload file log hoặc nhập 1 dòng log mẫu -> gọi detector.py.
- Nguyên tắc ngoại lệ mượt mà: nếu chưa chạy pipeline (chưa có CSV), mọi loader đều
  try/except và rơi về MOCK DATA mẫu để giao diện vẫn hiển thị đẹp, không màn hình đỏ.

Chạy:  streamlit run app/app.py   (đứng từ thư mục log_analytics_project/)
"""

import json
import os

import pandas as pd
import plotly.express as px
import streamlit as st

from detector import LogInspector  # Logic kiểm tra realtime/upload (chạy cùng thư mục app/)

# --- Đường dẫn: tính từ vị trí file app.py để chạy từ đâu cũng đúng ---
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))  # Thư mục log_analytics_project/
PROCESSED_DIR = os.path.join(BASE_DIR, "data", "processed")
OUTPUT_DIR = os.path.join(BASE_DIR, "data", "output")  # Artifacts tươi từ lần chạy Docker
BASELINE_PATH = os.path.join(BASE_DIR, "data", "baseline_rules.json")


# ============================================================================
# HÀM TẢI DỮ LIỆU AN TOÀN — tại sao viết như vậy?
# ----------------------------------------------------------------------------
# Spark ghi CSV dạng thư mục (part-*.csv), còn khi chưa chạy pipeline thì chưa có gì cả.
# Mỗi loader thử đọc file thật, đọc thư mục part-*.csv, và cuối cùng fallback Mock Data.
# Nhờ đó dashboard LUÔN hiển thị được, giúp demo / chấm bài không bị văng lỗi đỏ.
# ============================================================================
def _read_spark_csv(name):
    """Đọc CSV Spark (1 file hoặc thư mục chứa part-*.csv). Trả về None nếu chưa có.

    - Quét cả `data/processed/` (chạy local) và `data/output/` (chạy Docker) rồi
      chọn bản MỚI NHẤT theo mtime. Lý do: lần chạy Docker mới nhất ghi vào
      `output/`, còn `processed/` có thể vẫn giữ artifacts của lần chạy cũ hơn
      (vd: bảng anomalies cũ 414 dòng vs baseline mới) — đọc nhầm bản cũ sẽ
      khiến KPI và bảng lệch nhau.
    """
    cands = []  # (mtime, path) của mọi file CSV đơn và part-*.csv tìm được
    for base in (PROCESSED_DIR, OUTPUT_DIR):
        direct = os.path.join(base, name)  # Trường hợp file CSV đơn
        if os.path.isfile(direct):
            cands.append((os.path.getmtime(direct), direct))
        # Trường hợp Spark ghi ra THƯ MỤC tên "daily_traffic.csv/" (do write path kết thúc bằng .csv):
        # đọc mọi part-*.csv bên trong rồi nối lại. (Fix bug: trước đây chỉ xét thư mục đã cắt đuôi
        # "daily_traffic/" nên dashboard mù số thật và rơi về Mock Data dù pipeline đã chạy xong.)
        for folder in (direct, os.path.splitext(direct)[0]):
            if os.path.isdir(folder):
                for f in os.listdir(folder):
                    if f.startswith("part-") and f.endswith(".csv"):
                        p = os.path.join(folder, f)
                        cands.append((os.path.getmtime(p), p))
    if not cands:
        return None
    cands.sort(key=lambda t: t[0], reverse=True)  # Mới nhất lên đầu
    newest = cands[0][1]
    if os.path.basename(newest).startswith("part-"):
        # Lấy toàn bộ part-*.csv cùng thư mục với file mới nhất (1 job = 1 bộ part)
        folder = os.path.dirname(newest)
        parts = sorted(os.path.join(folder, f) for f in os.listdir(folder)
                       if f.startswith("part-") and f.endswith(".csv"))
        return pd.concat([pd.read_csv(p) for p in parts], ignore_index=True)
    return pd.read_csv(newest)


def load_daily():
    """Tải lưu lượng theo ngày. Mock: 30 ngày tăng dần + nhiễu, kèm MA3 tính sẵn."""
    df = _read_spark_csv("daily_traffic.csv")
    if df is not None and not df.empty:
        return df, False
    import numpy as np  # noqa: chỉ dùng cho mock data demo
    dates = pd.date_range("1995-07-01", periods=30, freq="D")
    req = (20000 + np.arange(30) * 500 + np.random.RandomState(42).randint(-2000, 2000, 30)).clip(min=1000)
    mock = pd.DataFrame({"date": dates.strftime("%Y-%m-%d"), "requests": req,
                         "total_bytes": req * 8000, "avg_bytes": 8000.0})
    mock["moving_avg_3d"] = mock["requests"].rolling(3, min_periods=1).mean()  # MA3 giống pipeline
    return mock, True


def load_anomalies():
    """Tải bảng host bất thường Z-Score. Mock: 5 IP mẫu."""
    df = _read_spark_csv("anomalies_zscore.csv")
    if df is not None and not df.empty:
        return df, False
    return pd.DataFrame([
        {"host": "199.72.81.55", "total_requests": 1200, "z_score": 8.5},
        {"host": "uplherc.upl.com", "total_requests": 900, "z_score": 5.2},
        {"host": "133.43.96.45", "total_requests": 750, "z_score": 4.1},
        {"host": "scanner-01.bot", "total_requests": 640, "z_score": 3.8},
        {"host": "internship.test", "total_requests": 600, "z_score": 3.4},
    ]), True


def load_ecod():
    """Tải bảng đặc trưng ECOD. Mock: 5 host kèm nhãn và F1 mẫu."""
    df = _read_spark_csv("host_features_ecod.csv")
    if df is not None and not df.empty:
        return df, False
    return pd.DataFrame([
        {"host": "199.72.81.55", "total_requests": 1200, "error_rate": 0.62,
         "unique_endpoints": 310, "avg_bytes": 45000.0, "true_label": 1, "ecod_label": 1},
        {"host": "uplherc.upl.com", "total_requests": 900, "error_rate": 0.12,
         "unique_endpoints": 120, "avg_bytes": 9000.0, "true_label": 1, "ecod_label": 1},
        {"host": "normal-user.vn", "total_requests": 25, "error_rate": 0.04,
         "unique_endpoints": 8, "avg_bytes": 5200.0, "true_label": 0, "ecod_label": 0},
        {"host": "scanner-01.bot", "total_requests": 640, "error_rate": 0.81,
         "unique_endpoints": 420, "avg_bytes": 1200.0, "true_label": 1, "ecod_label": 1},
        {"host": "office-gw.ctu", "total_requests": 40, "error_rate": 0.02,
         "unique_endpoints": 12, "avg_bytes": 6100.0, "true_label": 0, "ecod_label": 0},
    ]), True


def load_baseline():
    """Tải ngưỡng chuẩn. Fallback default khớp với detector.py khi chưa chạy pipeline."""
    if os.path.exists(BASELINE_PATH):
        try:
            with open(BASELINE_PATH, encoding="utf-8") as f:
                return json.load(f), False
        except (json.JSONDecodeError, OSError):
            pass
    return {"mu": 5.0, "sigma": 4.0, "mean_bytes": 8000.0, "p50": 3000.0,
            "p90": 20000.0, "p99": 50000.0, "z_threshold": 3,
            "error_rate_threshold": 0.5, "f1_ecod_vs_zscore": 0.87,
            "f1_scores": {}, "runtimes": {},
            "total_requests": 1569898, "n_hosts": 1000, "success_rate": 0.92}, True


# ============================================================================
# GIAO DIỆN
# ============================================================================
st.set_page_config(page_title="Web Log Analytics", layout="wide")
st.title("Phân tích Nhật ký Truy cập Máy chủ Web")

daily, daily_mock = load_daily()
anomalies, anom_mock = load_anomalies()
ecod_df, ecod_mock = load_ecod()
baseline, base_mock = load_baseline()

# Cảnh báo nhẹ (màu vàng) thay vì crash đỏ khi đang dùng dữ liệu demo
if daily_mock or anom_mock or base_mock:
    st.warning("Đang hiển thị DỮ LIỆU DEMO (chưa tìm thấy kết quả Spark). "
               "Hãy chạy `spark-submit pipeline/spark_pipeline.py` để xem số liệu thật.")

tab1, tab2 = st.tabs(["Báo cáo Thống kê Lịch sử", "Kiểm tra Phân tích Trực tiếp"])

# ------------------------- TAB 1: HISTORICAL ANALYTICS -------------------------
with tab1:
    # 4 thẻ KPI lớn: tổng lượt truy cập, tỉ lệ thành công, dung lượng P99, số IP bất thường
    total_req = int(baseline.get("total_requests") or daily["requests"].sum())
    success_rate = float(baseline.get("success_rate", 0.0))
    p99 = float(baseline.get("p99", 0.0))
    n_anom = len(anomalies)
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Tổng lượt truy cập", f"{total_req:,}")
    c2.metric("Tỷ lệ thành công (2xx/3xx)", f"{success_rate:.1%}")
    c3.metric("Dung lượng P99", f"{p99:,.0f} bytes")
    c4.metric("IP bất thường (Z > 3)", f"{n_anom}")

    # Biểu đồ đường tương tác: lưu lượng theo ngày + đường Moving Average 3 ngày.
    # MA3 làm mượt nhiễu ngày, giúp thấy xu hướng tăng/giảm rõ hơn đường requests thô.
    # Dữ liệu gộp 2 nguồn cách nhau 24 năm (NASA 1995 + E-commerce 2019) nên vẽ chung
    # sẽ thành đường thẳng (trục thời gian bị kéo giãn). Cho chọn từng kỳ + tính lại
    # MA3 sau lọc (MA3 lưu sẵn lẫn số kỳ kia ở điểm giáp ranh nên sai ý nghĩa).
    st.subheader("Lưu lượng theo ngày & Moving Average 3 ngày")
    period = st.radio("Kỳ dữ liệu:", ["NASA 1995", "E-commerce 2019", "Tất cả (2 kỳ)"],
                      horizontal=True, key="period")
    daily_plot = daily.copy()
    daily_plot["date"] = pd.to_datetime(daily_plot["date"], errors="coerce")
    if period == "NASA 1995":
        daily_plot = daily_plot[daily_plot["date"].dt.year < 2000]
    elif period == "E-commerce 2019":
        daily_plot = daily_plot[daily_plot["date"].dt.year >= 2000]
    daily_plot = daily_plot.sort_values("date")
    # Tính lại MA3 trong đúng kỳ đang xem (rolling 3 ngày, ngày đầu thiếu điểm thì lấy TB số ngày có)
    daily_plot["moving_avg_3d"] = daily_plot["requests"].rolling(3, min_periods=1).mean()
    fig_line = px.line(daily_plot, x="date", y=["requests", "moving_avg_3d"],
                       labels={"value": "Số request", "date": "Ngày", "variable": "Chuỗi"},
                       title="Requests/ngày (xanh) vs MA3 (cam — xu hướng mượt)")
    st.plotly_chart(fig_line, use_container_width=True)
    st.caption("Dữ liệu gộp 2 nguồn cách nhau 24 năm (thiếu 1995-08-02 trong log gốc); "
               "MA3 được tính lại trong từng kỳ đang xem.")

    # Biểu đồ Bar P50/P90/P99: nếu P99 >> P50 chứng tỏ phân phối LỆCH PHẢI
    # (đa số response nhỏ, thiểu số response khổng lồ kéo Mean lên cao).
    st.subheader("Phân vị dung lượng — bằng chứng phân phối lệch phải")
    p50, p90 = float(baseline.get("p50", 0)), float(baseline.get("p90", 0))
    fig_bar = px.bar(x=["P50 (Median)", "P90", "P99"], y=[p50, p90, p99],
                     labels={"x": "Phân vị", "y": "Bytes"},
                     title="P50 << P99: phần lớn response nhỏ, số ít response rất lớn")
    st.plotly_chart(fig_bar, use_container_width=True)

    # Bảng Top host bất thường + so sánh F1-Score các mô hình đa biến vs Z-Score
    st.subheader("Top Host bất thường (Z-Score > 3)")
    st.dataframe(anomalies.head(20), use_container_width=True)
    # Đối chứng "bên sạch": counter + mẫu host bình thường (không vi phạm ngưỡng nào)
    n_hosts_total = int(baseline.get("n_hosts") or 0)
    if n_hosts_total:
        n_clean = max(n_hosts_total - n_anom, 0)
        st.info(f"Host bình thường: **{n_clean:,}** / {n_hosts_total:,} "
                f"({n_clean / n_hosts_total:.2%} — không vi phạm Z > 3)")
    st.subheader("Đặc trưng đa biến & nhãn các mô hình")
    st.dataframe(ecod_df.head(20), use_container_width=True)
    if "true_label" in ecod_df.columns:
        # Mẫu host sạch: true_label == 0, ưu tiên host có requests gần mu nhất (điển hình nhất)
        mu_ref = float(baseline.get("mu", 0.0))
        clean_pool = ecod_df[ecod_df["true_label"] == 0].copy()
        if not clean_pool.empty:
            clean_pool["_dist_mu"] = (clean_pool["total_requests"] - mu_ref).abs()
            clean_sample = clean_pool.sort_values("_dist_mu").head(10).drop(columns=["_dist_mu"])
            cols = [c for c in ["host", "total_requests", "error_rate",
                                "unique_endpoints", "avg_bytes"] if c in clean_sample.columns]
            st.subheader("Mẫu host bình thường (điển hình, gần mu nhất)")
            st.dataframe(clean_sample[cols], use_container_width=True)
    # Đọc dict f1_scores mới (8 key: 5 đơn + 3 hybrid); baseline cũ chỉ có key đơn ecod thì fallback về 1 dòng.
    f1_scores = dict(baseline.get("f1_scores") or {})
    if not f1_scores and baseline.get("f1_ecod_vs_zscore") is not None:
        f1_scores = {"ecod": baseline["f1_ecod_vs_zscore"]}
    runtimes = dict(baseline.get("runtimes") or {})
    if f1_scores:
        # Bảng + biểu đồ Bar so sánh độ nhất quán của từng mô hình với nhãn giả Z-Score.
        # F1 càng gần 1 càng trùng khớp; mô hình cao nhất là ứng viên đưa vào báo cáo chính.
        st.subheader("So sánh F1-Score (mô hình đa biến vs nhãn giả Z-Score)")
        order = ["ecod", "iforest", "cblof", "lof", "copod",  # 5 đơn
                 "hybrid", "hybrid_kmeans_lof", "hybrid_iforest_copod"]  # 3 hybrid
        names = {"ecod": "ECOD", "iforest": "Isolation Forest",
                 "cblof": "CBLOF (KMeans)", "lof": "LOF (mật độ)",
                 "copod": "COPOD (copula)",
                 "hybrid": "HYBRID (KMeans+IForest)",
                 "hybrid_kmeans_lof": "HYBRID (KMeans+LOF) *MỚI*",
                 "hybrid_iforest_copod": "HYBRID (IForest+COPOD) *MỚI*"}
        best = max(f1_scores, key=lambda k: float(f1_scores[k]))  # Tính trước để gắn badge 🏆 vào đúng dòng
        rows = [{"Mô hình": names.get(k, k.upper()), "F1": round(float(v), 4),
                 "Thời gian (s)": runtimes.get(k),
                 "Xếp hạng": "🏆 Best Model" if k == best else ""}
                for k, v in sorted(f1_scores.items(), key=lambda kv: order.index(kv[0]) if kv[0] in order else 99)]
        f1_df = pd.DataFrame(rows)
        st.dataframe(f1_df, use_container_width=True)
        # Biểu đồ chỉ vẽ TOP 4 mạnh nhất (sort F1 giảm dần) cho gọn slide;
        # bảng trên vẫn giữ đủ 8 để báo cáo + biện luận (vd: LOF=0).
        # Cột Best tô màu nổi bật để thấy ngay model thắng.
        chart_df = f1_df.sort_values("F1", ascending=False).head(4).copy()
        chart_df["Nhóm"] = chart_df["Mô hình"].apply(
            lambda m: "🏆 Best Model" if m == names.get(best, best.upper()) else "Top 4")
        fig_f1 = px.bar(chart_df, x="Mô hình", y="F1", color="Nhóm", range_y=[0, 1],
                        title="Top 4 mô hình trùng khớp Z-Score nhất (bảng trên giữ đủ 8)")
        st.plotly_chart(fig_f1, use_container_width=True)
        best_runtime = runtimes.get(best)
        runtime_txt = f", thời gian {best_runtime}s" if best_runtime is not None else ""
        st.success(f"🏆 Best Model: **{names.get(best, best.upper())}** "
                   f"(F1={float(f1_scores[best]):.4f}{runtime_txt})")
        st.info(f"Mô hình nhất quán nhất với Z-Score: **{names.get(best, best.upper())}** "
                f"(F1={float(f1_scores[best]):.4f}{runtime_txt}) — càng gần 1 càng trùng khớp.")

# ------------------------- TAB 2: LIVE & FILE INSPECTOR -------------------------
with tab2:
    inspector = LogInspector(BASELINE_PATH)  # Nạp 1 lần, tái dùng cho cả upload + test 1 dòng

    def _show_scan_result(alerts, summary):
        """Hiển thị chung cho cả 3 đường quét (demo nhỏ / demo LỚN / upload tay):
        bảng vi phạm (nếu có) + counter và bảng mẫu host SẠCH để đối chứng."""
        if alerts:
            st.error(f"Phát hiện {len(alerts)} host vi phạm!")
            st.dataframe(pd.DataFrame(alerts), use_container_width=True)
        else:
            st.success("Không phát hiện vi phạm nào — file log sạch.")
        total = summary.get("total_hosts", 0)
        n_clean = summary.get("n_clean", 0)
        if total:
            st.info(f"Host bình thường: **{n_clean}** / {total} "
                    f"({(n_clean / total):.0%} — không vi phạm rule nào)")
            top_clean = summary.get("top_clean") or []
            if top_clean:
                st.subheader("Mẫu host bình thường")
                st.dataframe(pd.DataFrame(top_clean), use_container_width=True)

    st.subheader("Tải file log mới để quét cảnh báo")
    # Nút demo 1 chạm: đọc sẵn data/demo_attack.log (3.507 dòng, 3 kịch bản tấn công)
    # để khi thuyết trình chỉ cần bấm 1 nút là hiện ngay bảng 3 cảnh báo.
    DEMO_ATTACK_PATH = os.path.join(BASE_DIR, "data", "demo_attack.log")
    if os.path.exists(DEMO_ATTACK_PATH):
        if st.button("Dùng ngay file demo_attack.log mẫu (3.507 dòng, 3 kịch bản tấn công)"):
            with open(DEMO_ATTACK_PATH, encoding="utf-8", errors="ignore") as f:
                demo_lines = f.read().splitlines()
            st.write(f"Đã đọc **{len(demo_lines)}** dòng từ `data/demo_attack.log`, "
                     "đang kiểm tra theo 3 rule (Z-Score / P99 / Scanner)...")
            demo_alerts, demo_summary = inspector.check_file(demo_lines)
            _show_scan_result(demo_alerts, demo_summary)
    # Nút demo LỚN: data/demo_attack_big.log (~500k dòng, ~45MB) để test sức chịu
    # của đường upload. Lưu ý demo: đường này xử lý bằng Python thuần (detector.py),
    # KHÔNG qua Apache Spark (Spark chỉ chạy offline qua spark-submit).
    DEMO_BIG_PATH = os.path.join(BASE_DIR, "data", "demo_attack_big.log")
    if os.path.exists(DEMO_BIG_PATH):
        if st.button("Dùng file demo LỚN (~500.000 dòng, test sức chịu đường upload)"):
            with st.spinner("Đang quét ~500.000 dòng bằng Python (không qua Spark), chờ vài giây..."):
                with open(DEMO_BIG_PATH, encoding="utf-8", errors="ignore") as f:
                    big_lines = f.read().splitlines()
                big_alerts, big_summary = inspector.check_file(big_lines)
            st.write(f"Đã quét **{len(big_lines)}** dòng từ `data/demo_attack_big.log` "
                     "theo 3 rule (Z-Score / P99 / Scanner)...")
            _show_scan_result(big_alerts, big_summary)
    uploaded = st.file_uploader("Hoặc chọn file .log / .txt khác (mỗi dòng 1 bản ghi log)", type=["log", "txt"])
    if uploaded is not None:
        # Đọc bytes -> decode từng dòng (errors="ignore" để 1 ký tự lạ không làm hỏng cả file)
        lines = uploaded.read().decode("utf-8", errors="ignore").splitlines()
        st.write(f"Đã đọc **{len(lines)}** dòng, đang kiểm tra theo 3 rule (Z-Score / P99 / Scanner)...")
        alerts, summary = inspector.check_file(lines)
        # Bảng cảnh báo các IP vi phạm ngay lập tức, host nguy hiểm nhất lên đầu + đối chứng host sạch
        _show_scan_result(alerts, summary)

    st.divider()
    st.subheader("Test nhanh 1 dòng log (kết quả tức thì)")
    sample = ('uplherc.upl.com - - [01/Aug/1995:00:00:07 -0400] '
              '"GET / HTTP/1.0" 304 0')
    line = st.text_input("Dán 1 dòng log vào đây:", value=sample)
    if st.button("Kiểm tra"):
        if not line.strip():
            st.warning("Vui lòng nhập 1 dòng log trước khi kiểm tra.")
        else:
            result = inspector.check_line(line)
            # In kết quả bóc tách + từng cờ cảnh báo để thấy rõ rule nào bị vi phạm
            st.json(result["parsed"] or {"lỗi": "không parse được dòng log"})
            for flag in result["flags"]:
                if flag.startswith("Bình thường"):
                    st.success(flag)
                else:
                    st.warning(flag)
