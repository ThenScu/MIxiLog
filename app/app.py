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
BASELINE_PATH = os.path.join(BASE_DIR, "data", "baseline_rules.json")


# ============================================================================
# HÀM TẢI DỮ LIỆU AN TOÀN — tại sao viết như vậy?
# ----------------------------------------------------------------------------
# Spark ghi CSV dạng thư mục (part-*.csv), còn khi chưa chạy pipeline thì chưa có gì cả.
# Mỗi loader thử đọc file thật, đọc thư mục part-*.csv, và cuối cùng fallback Mock Data.
# Nhờ đó dashboard LUÔN hiển thị được, giúp demo / chấm bài không bị văng lỗi đỏ.
# ============================================================================
def _read_spark_csv(name):
    """Đọc CSV Spark (1 file hoặc thư mục chứa part-*.csv). Trả về None nếu chưa có."""
    direct = os.path.join(PROCESSED_DIR, name)  # Trường hợp file CSV đơn
    if os.path.isfile(direct):
        return pd.read_csv(direct)
    # Trường hợp Spark ghi ra THƯ MỤC tên "daily_traffic.csv/" (do write path kết thúc bằng .csv):
    # đọc mọi part-*.csv bên trong rồi nối lại. (Fix bug: trước đây chỉ xét thư mục đã cắt đuôi
    # "daily_traffic/" nên dashboard mù số thật và rơi về Mock Data dù pipeline đã chạy xong.)
    for folder in (direct, os.path.splitext(direct)[0]):
        if os.path.isdir(folder):
            parts = [os.path.join(folder, f) for f in os.listdir(folder)
                     if f.startswith("part-") and f.endswith(".csv")]
            if parts:
                return pd.concat([pd.read_csv(p) for p in sorted(parts)], ignore_index=True)
    return None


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
    st.subheader("Lưu lượng theo ngày & Moving Average 3 ngày")
    fig_line = px.line(daily, x="date", y=["requests", "moving_avg_3d"],
                       labels={"value": "Số request", "date": "Ngày", "variable": "Chuỗi"},
                       title="Requests/ngày (xanh) vs MA3 (cam — xu hướng mượt)")
    st.plotly_chart(fig_line, use_container_width=True)

    # Biểu đồ Bar P50/P90/P99: nếu P99 >> P50 chứng tỏ phân phối LỆCH PHẢI
    # (đa số response nhỏ, thiểu số response khổng lồ kéo Mean lên cao).
    st.subheader("Phân vị dung lượng — bằng chứng phân phối lệch phải")
    p50, p90 = float(baseline.get("p50", 0)), float(baseline.get("p90", 0))
    fig_bar = px.bar(x=["P50 (Median)", "P90", "P99"], y=[p50, p90, p99],
                     labels={"x": "Phân vị", "y": "Bytes"},
                     title="P50 << P99: phần lớn response nhỏ, số ít response rất lớn")
    st.plotly_chart(fig_bar, use_container_width=True)

    # Bảng Top host bất thường + F1-Score đo độ nhất quán ECOD vs Z-Score
    st.subheader("Top Host bất thường (Z-Score > 3)")
    st.dataframe(anomalies.head(20), use_container_width=True)
    st.subheader("Đặc trưng đa biến & nhãn ECOD")
    st.dataframe(ecod_df.head(20), use_container_width=True)
    f1 = baseline.get("f1_ecod_vs_zscore")
    if f1 is not None:
        # F1 cao (~1) nghĩa là ECOD đa biến và Z-Score đơn biến phát hiện trùng khớp nhau
        st.info(f"F1-Score (ECOD so với nhãn giả Z-Score): **{float(f1):.4f}** — "
                "càng gần 1 càng nhất quán.")

# ------------------------- TAB 2: LIVE & FILE INSPECTOR -------------------------
with tab2:
    inspector = LogInspector(BASELINE_PATH)  # Nạp 1 lần, tái dùng cho cả upload + test 1 dòng
    st.subheader("Tải file log mới để quét cảnh báo")
    uploaded = st.file_uploader("Chọn file .log / .txt (mỗi dòng 1 bản ghi log)", type=["log", "txt"])
    if uploaded is not None:
        # Đọc bytes -> decode từng dòng (errors="ignore" để 1 ký tự lạ không làm hỏng cả file)
        lines = uploaded.read().decode("utf-8", errors="ignore").splitlines()
        st.write(f"Đã đọc **{len(lines)}** dòng, đang kiểm tra theo 3 rule (Z-Score / P99 / Scanner)...")
        alerts = inspector.check_file(lines)
        if alerts:
            # Bảng cảnh báo các IP vi phạm ngay lập tức, host nguy hiểm nhất lên đầu
            st.error(f"Phát hiện {len(alerts)} host vi phạm!")
            st.dataframe(pd.DataFrame(alerts), use_container_width=True)
        else:
            st.success("Không phát hiện vi phạm nào — file log sạch.")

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
