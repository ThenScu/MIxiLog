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

from demo_log_gen import ensure_demo_logs  # File demo nằm ở data/demo/ (tự sinh nếu thiếu)
from detector import LogInspector  # Logic kiểm tra realtime/upload (chạy cùng thư mục app/)

# --- Đường dẫn: tính từ vị trí file app.py để chạy từ đâu cũng đúng ---
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))  # Thư mục log_analytics_project/
PROCESSED_DIR = os.path.join(BASE_DIR, "data", "processed")
OUTPUT_DIR = os.path.join(BASE_DIR, "data", "output")  # Artifacts tươi từ lần chạy Docker
BASELINE_PATH = os.path.join(BASE_DIR, "data", "baseline_rules.json")
OUTPUT_BASELINE_PATH = os.path.join(OUTPUT_DIR, "baseline_rules.json")


def _resolve_baseline_path():
    """Chọn file baseline MỚI NHẤT giữa data/baseline_rules.json và data/output/baseline_rules.json.

    - Lần chạy Docker ghi vào /data/output (mount ra data/output/), còn bản cũ
      nằm ở data/baseline_rules.json. Chỉ đọc 1 chỗ sẽ lệch KPI (vd: hiện 11M
      dù total.log đã ra 105M). So mtime giống cách _read_spark_csv chọn CSV.
    """
    cands = []
    for p in (BASELINE_PATH, OUTPUT_BASELINE_PATH):
        if os.path.isfile(p):
            try:
                cands.append((os.path.getmtime(p), p))
            except OSError:
                pass
    if not cands:
        return BASELINE_PATH
    cands.sort(key=lambda t: t[0], reverse=True)
    return cands[0][1]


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


def load_hybrid():
    """Tải bảng đặc trưng + nhãn mô hình cốt lõi HYBRID (IForest+COPOD).

    Đọc `host_features_hybrid.csv` (pipeline bản production); fallback
    `host_features_ecod.csv` của artifacts cũ để dashboard cũ vẫn hiện được.
    Mock: 5 host kèm nhãn hybrid mẫu khi chưa chạy pipeline.
    """
    df = _read_spark_csv("host_features_hybrid.csv")
    if df is None or df.empty:
        df = _read_spark_csv("host_features_ecod.csv")
    if df is not None and not df.empty:
        return df, False
    return pd.DataFrame([
        {"host": "199.72.81.55", "total_requests": 1200, "error_rate": 0.62,
         "unique_endpoints": 310, "avg_bytes": 45000.0, "true_label": 1, "hybrid_label": 1},
        {"host": "uplherc.upl.com", "total_requests": 900, "error_rate": 0.12,
         "unique_endpoints": 120, "avg_bytes": 9000.0, "true_label": 1, "hybrid_label": 1},
        {"host": "normal-user.vn", "total_requests": 25, "error_rate": 0.04,
         "unique_endpoints": 8, "avg_bytes": 5200.0, "true_label": 0, "hybrid_label": 0},
        {"host": "scanner-01.bot", "total_requests": 640, "error_rate": 0.81,
         "unique_endpoints": 420, "avg_bytes": 1200.0, "true_label": 1, "hybrid_label": 1},
        {"host": "office-gw.ctu", "total_requests": 40, "error_rate": 0.02,
         "unique_endpoints": 12, "avg_bytes": 6100.0, "true_label": 0, "hybrid_label": 0},
    ]), True


def _hybrid_part_files():
    """Tìm bộ part-*.csv mới nhất của bảng hybrid (hoặc ecod fallback).

    Trả về (files, is_single_file): files là list đường dẫn cần đọc, rỗng nếu chưa chạy pipeline.
    Tách riêng khỏi _read_spark_csv để load summary theo chunk, tránh concat 8 part
    3.38M dòng vào RAM chỉ để vẽ 2 biểu đồ tổng.
    """
    for name in ("host_features_hybrid.csv", "host_features_ecod.csv"):
        cands = []
        for base in (PROCESSED_DIR, OUTPUT_DIR):
            direct = os.path.join(base, name)
            if os.path.isfile(direct):
                return [direct], True
            for folder in (direct, os.path.splitext(direct)[0]):
                if os.path.isdir(folder):
                    for f in os.listdir(folder):
                        if f.startswith("part-") and f.endswith(".csv"):
                            p = os.path.join(folder, f)
                            cands.append((os.path.getmtime(p), p))
        if cands:
            cands.sort(key=lambda t: t[0], reverse=True)
            folder = os.path.dirname(cands[0][1])
            parts = sorted(os.path.join(folder, f) for f in os.listdir(folder)
                           if f.startswith("part-") and f.endswith(".csv"))
            return parts, False
    return [], False


@st.cache_data(ttl=600, show_spinner="Đang tổng hợp bảng hybrid (3.4M host, đọc theo chunk)...")
def load_hybrid_summary(mu_ref):
    """Tổng hợp NHẸ bảng hybrid gộp: đếm nhãn + Top-20 + mẫu sạch, không giữ full 3.38M dòng.

    - Đọc từng part theo chunk 200k dòng, chỉ giữ ứng viên Top (50/chunk) và
      reservoir 20k host sạch đầu tiên để tìm mẫu gần mu. RAM đỉnh ~vài chục MB
      thay vì hàng trăm MB khi concat cả 8 part.
    - Trả về dict {n_total, n_flagged, n_normal, top20 (DataFrame), clean_sample (DataFrame)}
      hoặc None khi chưa có artifacts (caller rơi về mock của load_hybrid).
    """
    files, single = _hybrid_part_files()
    if not files:
        return None
    use = ["host", "total_requests", "error_rate", "unique_endpoints",
           "avg_bytes", "true_label", "hybrid_label"]
    n_total = 0
    n_flagged = 0
    top_cands = []
    clean_reservoir = []
    try:
        for fp in files:
            if single:
                df = pd.read_csv(fp, usecols=lambda c: c in use)
                chunks = [df]
            else:
                chunks = pd.read_csv(fp, usecols=lambda c: c in use, chunksize=200_000)
            for ch in chunks:
                if ch.empty:
                    continue
                if "hybrid_label" not in ch.columns:
                    ch["hybrid_label"] = 0
                if "true_label" not in ch.columns:
                    ch["true_label"] = 0
                n_total += len(ch)
                n_flagged += int((ch["hybrid_label"] == 1).sum())
                if "total_requests" in ch.columns:
                    top_cands.append(ch.nlargest(min(50, len(ch)), "total_requests"))
                if len(clean_reservoir) < 20_000:
                    pool = ch[ch["true_label"] == 0]
                    if not pool.empty:
                        clean_reservoir.append(pool.head(20_000 - len(clean_reservoir)))
    except Exception:
        return None
    if n_total == 0 or not top_cands:
        return None
    top20 = pd.concat(top_cands, ignore_index=True).nlargest(20, "total_requests")
    clean_sample = pd.DataFrame()
    if clean_reservoir:
        clean_all = pd.concat(clean_reservoir, ignore_index=True)
        clean_all["_dist_mu"] = (clean_all["total_requests"] - float(mu_ref or 0.0)).abs()
        keep = [c for c in ["host", "total_requests", "error_rate",
                            "unique_endpoints", "avg_bytes"] if c in clean_all.columns]
        clean_sample = clean_all.sort_values("_dist_mu").head(10).drop(columns=["_dist_mu"])[keep]
    return {"n_total": int(n_total), "n_flagged": int(n_flagged),
            "n_normal": int(n_total - n_flagged), "top20": top20,
            "clean_sample": clean_sample}


def load_baseline():
    """Tải ngưỡng chuẩn (ưu tiên file mới nhất). Fallback default khớp với detector.py khi chưa chạy pipeline."""
    path = _resolve_baseline_path()
    if os.path.exists(path):
        try:
            with open(path, encoding="utf-8") as f:
                return json.load(f), False
        except (json.JSONDecodeError, OSError):
            pass
    return {"mu": 5.0, "sigma": 4.0, "mean_bytes": 8000.0, "p50": 3000.0,
            "p90": 20000.0, "p99": 50000.0, "z_threshold": 3,
            "error_rate_threshold": 0.5,
            "core_model": {"name": "HYBRID (IForest+COPOD)", "f1": 0.6348,
                           "runtime_s": 0.216},
            "f1_scores": {"hybrid_iforest_copod": 0.6348},
            "runtimes": {"hybrid_iforest_copod": 0.216},
            "total_requests": 1569898, "n_hosts": 1000, "success_rate": 0.92}, True


# ============================================================================
# GIAO DIỆN
# ============================================================================
st.set_page_config(page_title="Web Log Analytics", layout="wide")
st.title("Phân tích Nhật ký Truy cập Máy chủ Web")

daily, daily_mock = load_daily()
anomalies, anom_mock = load_anomalies()
baseline, base_mock = load_baseline()
# Summary nhẹ đọc trước (cache, theo chunk): tránh concat 8 part 3.38M dòng
# của load_hybrid() chỉ để vẽ 2 chart tổng. Chỉ fallback full-load khi chưa có summary.
mu_ref_global = float(baseline.get("mu", 0.0))
_hybrid_summary_early = load_hybrid_summary(mu_ref_global)
if _hybrid_summary_early is not None:
    hybrid_df, hybrid_mock = _hybrid_summary_early["top20"], False
else:
    hybrid_df, hybrid_mock = load_hybrid()

# Cảnh báo nhẹ (màu vàng) thay vì crash đỏ khi đang dùng dữ liệu demo
if daily_mock or anom_mock or hybrid_mock or base_mock:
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
    # Pipeline giờ chạy 1 file total.log duy nhất nên vẽ toàn dải ngày, không chia kỳ
    # NASA/E-commerce như bản cũ (bản cũ lọc year<2000/>=2000 gây chart rỗng khi đổi file).
    st.subheader("Lưu lượng theo ngày & Moving Average 3 ngày")
    daily_plot = daily.copy()
    daily_plot["date"] = pd.to_datetime(daily_plot["date"], errors="coerce")
    daily_plot = daily_plot.sort_values("date")
    # Tính lại MA3 trên toàn dải đang xem (rolling 3 ngày, ngày đầu thiếu điểm thì lấy TB số ngày có)
    daily_plot["moving_avg_3d"] = daily_plot["requests"].rolling(3, min_periods=1).mean()
    fig_line = px.line(daily_plot, x="date", y=["requests", "moving_avg_3d"],
                       labels={"value": "Số request", "date": "Ngày", "variable": "Chuỗi"},
                       title="Requests/ngày vs MA3 (toàn bộ total.log — kéo thanh dưới để zoom)")
    # Thanh trượt zoom + nút nhanh: dải ngày quá dài (1995→2037) nên chart toàn cảnh bị bẹt.
    # rangeslider cho kéo chuột chọn khoảng ngày, rangeselector nhảy 1 phát tới vùng quan tâm.
    # Muốn vào đỉnh 01/2019 khi báo cáo: bấm "1 năm" rồi kéo slider tới 01/2019, hoặc bôi đen đoạn đó.
    fig_line.update_xaxes(
        rangeslider_visible=True,
        rangeselector=dict(buttons=[
            dict(count=6, label="6 tháng", step="month", stepmode="backward"),
            dict(count=1, label="1 năm", step="year", stepmode="backward"),
            dict(step="all", label="Tất cả"),
        ]),
    )
    # Đánh dấu điểm nghi timestamp bẩn: ngày tương lai duy nhất 2037-12-27 (~1.24M requests)
    # kéo ra đoạn chéo 2026→2037. Giữ nguyên số, chỉ annotate để báo cáo trả lời được.
    dirty = daily_plot[daily_plot["date"].dt.year >= 2030]
    if not dirty.empty:
        d0 = dirty.iloc[0]
        fig_line.add_annotation(x=d0["date"], y=float(d0["requests"]),
                                text=f"Nghi timestamp bẩn: {d0['date'].date()} "
                                     f"({int(d0['requests']):,} req)",
                                showarrow=True, arrowhead=2)
    st.plotly_chart(fig_line, use_container_width=True)
    st.caption("Mẹo trình bày: bôi đen 1 đoạn trên chart để zoom, double-click để về toàn cảnh; "
               "hoặc kéo thanh trượt / bấm nút 6 tháng – 1 năm – Tất cả.")
    dmin, dmax = daily_plot["date"].min(), daily_plot["date"].max()
    if pd.notna(dmin) and pd.notna(dmax):
        st.caption(f"total.log: {dmin.date()} → {dmax.date()} "
                   f"({len(daily_plot):,} ngày, {int(daily_plot['requests'].sum()):,} dòng). "
                   "MA3 tính trên toàn dải.")
    else:
        st.caption(f"Tổng {len(daily_plot):,} ngày, {int(daily_plot['requests'].sum()):,} dòng. "
                   "MA3 tính trên toàn dải.")

    # Biểu đồ Bar P50/P90/P99: nếu P99 >> P50 chứng tỏ phân phối LỆCH PHẢI
    # (đa số response nhỏ, thiểu số response khổng lồ kéo Mean lên cao).
    st.subheader("Phân vị dung lượng — bằng chứng phân phối lệch phải")
    p50, p90 = float(baseline.get("p50", 0)), float(baseline.get("p90", 0))
    fig_bar = px.bar(x=["P50 (Median)", "P90", "P99"], y=[p50, p90, p99],
                     labels={"x": "Phân vị", "y": "Bytes"},
                     title="P50 << P99: phần lớn response nhỏ, số ít response rất lớn")
    st.plotly_chart(fig_bar, use_container_width=True)

    # Bảng Top host bất thường (Z-Score) + thẻ mô hình cốt lõi HYBRID (IForest+COPOD)
    st.subheader("Top Host bất thường (Z-Score > 3)")
    st.dataframe(anomalies.head(20), use_container_width=True)
    # Đối chứng "bên sạch": counter + mẫu host bình thường (không vi phạm ngưỡng nào)
    n_hosts_total = int(baseline.get("n_hosts") or 0)
    if n_hosts_total:
        n_clean = max(n_hosts_total - n_anom, 0)
        st.info(f"Host bình thường: **{n_clean:,}** / {n_hosts_total:,} "
                f"({n_clean / n_hosts_total:.2%} — không vi phạm Z > 3)")
    st.subheader("Tổng quan mô hình cốt lõi (toàn bộ host gộp)")
    mu_ref = float(baseline.get("mu", 0.0))
    # Summary nhẹ theo chunk (cache 10p): né concat 8 part 3.38M dòng chỉ để vẽ 2 chart.
    summary = None if hybrid_mock else load_hybrid_summary(mu_ref)
    if summary is not None:
        n_total, n_normal, n_flagged = summary["n_total"], summary["n_normal"], summary["n_flagged"]
        # Pie 99.99/0.01% bị Plotly làm tròn thành "100%" gây hiểu lầm nên dùng 2 metric
        # hiện đúng 4 chữ số thập phân + 1 bar ngang ghi số đếm tuyệt đối trên từng cột.
        m_ok, m_flag = st.columns(2)
        m_ok.metric("Bình thường", f"{n_normal:,}", f"{n_normal / n_total:.4%} tổng số host")
        m_flag.metric("HYBRID gắn cờ", f"{n_flagged:,}", f"{n_flagged / n_total:.4%} tổng số host")
        fig_split = px.bar(x=["Bình thường", "HYBRID gắn cờ"], y=[n_normal, n_flagged],
                           text=[f"{n_normal:,}", f"{n_flagged:,}"],
                           labels={"x": "Nhãn HYBRID", "y": "Số host"},
                           title=f"Phân bổ nhãn HYBRID ({n_total:,} host)")
        fig_split.update_traces(textposition="outside")
        st.plotly_chart(fig_split, use_container_width=True)
        st.caption(f"Đối chiếu: Z-Score bắt **{n_anom}** host — HYBRID gắn cờ **{n_flagged}** host "
                   "(ngưỡng top-rate lấy theo Z-Score nên 2 số bằng nhau là đúng thiết kế).")
        top20 = summary["top20"].sort_values("total_requests", ascending=True)
        fig_top = px.bar(top20, x="total_requests", y="host", color="hybrid_label",
                         orientation="h",
                         labels={"total_requests": "Số request", "host": "Host",
                                 "hybrid_label": "HYBRID"},
                         title="Top-20 host theo total_requests (màu = nhãn HYBRID)")
        st.plotly_chart(fig_top, use_container_width=True)
        st.subheader("Đặc trưng đa biến & nhãn mô hình cốt lõi (Top-20)")
        st.dataframe(summary["top20"], use_container_width=True)
        if not summary["clean_sample"].empty:
            st.subheader("Mẫu host bình thường (điển hình, gần mu nhất)")
            st.dataframe(summary["clean_sample"], use_container_width=True)
    else:
        st.subheader("Đặc trưng đa biến & nhãn mô hình cốt lõi")
        st.dataframe(hybrid_df.head(20), use_container_width=True)
        if "true_label" in hybrid_df.columns:
            # Mẫu host sạch: true_label == 0, ưu tiên host có requests gần mu nhất (điển hình nhất)
            clean_pool = hybrid_df[hybrid_df["true_label"] == 0].copy()
            if not clean_pool.empty:
                clean_pool["_dist_mu"] = (clean_pool["total_requests"] - mu_ref).abs()
                clean_sample = clean_pool.sort_values("_dist_mu").head(10).drop(columns=["_dist_mu"])
                cols = [c for c in ["host", "total_requests", "error_rate",
                                    "unique_endpoints", "avg_bytes"] if c in clean_sample.columns]
                st.subheader("Mẫu host bình thường (điển hình, gần mu nhất)")
                st.dataframe(clean_sample[cols], use_container_width=True)
    # ---- Thẻ mô hình cốt lõi duy nhất: HYBRID (IForest + COPOD) ----
    # Đọc khối core_model (pipeline bản production); fallback dict 1 key / baseline cũ.
    st.subheader("Mô hình Phát hiện Cốt lõi")
    core = dict(baseline.get("core_model") or {})
    f1_legacy = dict(baseline.get("f1_scores") or {})
    core_f1 = core.get("f1", f1_legacy.get("hybrid_iforest_copod"))
    core_rt = core.get("runtime_s", dict(baseline.get("runtimes") or {}).get("hybrid_iforest_copod"))
    core_name = core.get("name", "HYBRID (IForest+COPOD)")
    if core_f1 is not None:
        st.success(f"**{core_name}** — F1 = **{float(core_f1):.4f}**"
                   + (f", thời gian xử lý **{core_rt}s**" if core_rt is not None else ""))
        m1, m2 = st.columns(2)
        m1.metric("F1-Score (vs nhãn giả Z-Score)", f"{float(core_f1):.4f}")
        m2.metric("Thời gian xử lý", f"{core_rt}s" if core_rt is not None else "—")
        st.caption("Cơ chế kết hợp: **Isolation Forest** cô lập điểm dị biệt trên không gian "
                   "hình học đa chiều + **COPOD** đo độ lệch phân phối đuôi bằng copula thực nghiệm "
                   "(lý thuyết Copula thống kê). Hai họ trực giao nên ít tương quan sai số; "
                   "điểm số min-max về [0,1] rồi lấy trung bình, cắt theo ngưỡng top-rate Z-Score.")
    else:
        st.caption("Chưa có kết quả mô hình (chạy pipeline bản mới để huấn luyện core model).")
    # Tổng giờ chạy Spark: luôn hiện (trước đây nằm trong nhánh else nên có F1 là mất).
    total_s = baseline.get("total_runtime_s")
    total_hms = baseline.get("total_runtime_hms")
    if total_s is not None:
        st.info(f"⏱ Tổng thời gian chạy Spark: **{total_hms or str(total_s) + 's'}** "
                f"({float(total_s):,.1f}s) trên {total_req:,} dòng hợp lệ.")
    else:
        st.caption("⏱ Tổng thời gian chạy Spark: chưa rõ (chạy lại pipeline bản mới để đo).")

# ------------------------- TAB 2: LIVE & FILE INSPECTOR -------------------------
with tab2:
    inspector = LogInspector(_resolve_baseline_path())  # Dùng cùng baseline mới nhất với Tab 1
    st.caption("Quét realtime bằng 3 rule kế thừa từ mô hình cốt lõi **HYBRID (IForest+COPOD)**: "
               "Z-Score lưu lượng / P99 tài nguyên / error_rate rà quét "
               "(ngưỡng học từ batch offline, xử lý bằng Python thuần — không qua Spark).")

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
            st.caption(f"nguồn Z = {summary.get('z_source')} "
                       f"(mu = {summary.get('mu'):,}, sigma = {summary.get('sigma'):,}) · "
                       f"{summary.get('n_lines', 0):,} dòng parse được · "
                       f"n_dropped = {summary.get('n_dropped', 0)} dòng sai format")
            top_clean = summary.get("top_clean") or []
            if top_clean:
                st.subheader("Mẫu host bình thường")
                st.dataframe(pd.DataFrame(top_clean), use_container_width=True)

    st.subheader("Tải file log mới để quét cảnh báo")
    # Nguồn ngưỡng Z-Score: file demo/upload chỉ có vài chục host nên mu/sigma cục bộ
    # từ chính file đó là đúng đắn; "Baseline lịch sử" giữ nguyên ngưỡng học từ batch.
    z_choice = st.radio(
        "Nguồn ngưỡng Z-Score:",
        ["Tính từ chính file này", "Baseline lịch sử"],
        index=0, horizontal=True,
        help="Z = (số request của host − mu) / sigma. Chế độ đầu tính mu, sigma TỪ CHÍNH FILE "
             "đang quét (phù hợp file mẫu nhỏ); chế độ 2 dùng mu, sigma học từ toàn bộ dữ liệu "
             "lịch sử đã chạy batch.")
    z_arg = "baseline" if z_choice.startswith("Baseline") else "local"

    # File demo nằm ở data/demo/ (để glob data/*.log của pipeline không nuốt nhầm).
    # ensure_demo_logs() tự sinh file nhỏ nếu bản clone mới chưa có -> nút không bị ẩn.
    demo_paths = ensure_demo_logs(BASE_DIR)
    DEMO_ATTACK_PATH = demo_paths.get("small")
    DEMO_BIG_PATH = demo_paths.get("big")
    if DEMO_ATTACK_PATH:
        if st.button("Dùng ngay file demo_attack.log mẫu (3.507 dòng, 3 kịch bản tấn công)"):
            with open(DEMO_ATTACK_PATH, encoding="utf-8", errors="ignore") as f:
                demo_lines = f.read().splitlines()
            st.write(f"Đã đọc **{len(demo_lines)}** dòng từ `data/demo/demo_attack.log`, "
                     "đang kiểm tra theo 3 rule (Z-Score / P99 / Scanner)...")
            demo_alerts, demo_summary = inspector.check_file(demo_lines, z_source=z_arg)
            _show_scan_result(demo_alerts, demo_summary)
    # Nút demo LỚN: data/demo/demo_attack_big.log (~500k dòng, ~45MB) để test sức chịu
    # của đường upload. Lưu ý demo: đường này xử lý bằng Python thuần (detector.py),
    # KHÔNG qua Apache Spark (Spark chỉ chạy offline qua spark-submit).
    if DEMO_BIG_PATH:
        if st.button("Dùng file demo LỚN (~500.000 dòng, test sức chịu đường upload)"):
            with st.spinner("Đang quét ~500.000 dòng bằng Python (không qua Spark), chờ vài giây..."):
                with open(DEMO_BIG_PATH, encoding="utf-8", errors="ignore") as f:
                    big_lines = f.read().splitlines()
                big_alerts, big_summary = inspector.check_file(big_lines, z_source=z_arg)
            st.write(f"Đã quét **{len(big_lines)}** dòng từ `data/demo/demo_attack_big.log` "
                     "theo 3 rule (Z-Score / P99 / Scanner)...")
            _show_scan_result(big_alerts, big_summary)
    uploaded = st.file_uploader("Hoặc chọn file .log / .txt khác (mỗi dòng 1 bản ghi log)", type=["log", "txt"])
    if uploaded is not None:
        # Đọc bytes -> decode từng dòng (errors="ignore" để 1 ký tự lạ không làm hỏng cả file)
        lines = uploaded.read().decode("utf-8", errors="ignore").splitlines()
        st.write(f"Đã đọc **{len(lines)}** dòng, đang kiểm tra theo 3 rule (Z-Score / P99 / Scanner)...")
        alerts, summary = inspector.check_file(lines, z_source=z_arg)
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
