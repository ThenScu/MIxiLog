# -*- coding: utf-8 -*-
"""
TẦNG 1 — BATCH PROCESSING (chạy Offline bằng PySpark).

Chức năng: đọc log thô -> làm sạch -> tính các giải thuật thống kê
(Mean, P50/P90/P99, Moving Average 3 ngày, Z-Score, mô hình cốt lõi duy nhất
HYBRID (IForest + COPOD) đo bằng F1-Score và thời gian chạy)
-> xuất artifacts CSV + file ngưỡng chuẩn `baseline_rules.json`.

Cách chạy local (không cần Docker):
    spark-submit pipeline/spark_pipeline.py
    spark-submit pipeline/spark_pipeline.py --input data/raw/access.log --output data/processed

Cách chạy trên cụm Docker (đứng từ thư mục log_analytics_project/):
    docker compose up -d
    docker exec -it spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        --executor-memory 2G --total-executor-cores 4 \
        /pipeline/spark_pipeline.py --input /data/access.log --output /data/output
"""

import argparse  # Đọc tham số dòng lệnh (--input, --output) để không phải sửa code khi đổi đường dẫn
import json      # Ghi file baseline_rules.json (các ngưỡng mu/sigma/P99 cho tầng dashboard dùng lại)
import os        # Tạo thư mục output nếu chưa tồn tại
import sys       # Thoát với mã lỗi rõ ràng khi input không tồn tại
import time      # Bấm giờ tổng toàn pipeline ([TỔNG]) để báo cáo + dashboard hiển thị

from pyspark.sql import SparkSession, Window
import pyspark.sql.functions as F


# ============================================================================
# REGEX DÙNG CHUNG — tại sao viết như vậy?
# ----------------------------------------------------------------------------
# Cần bóc 1 dòng log thành 6 trường: host, timestamp, method, resource, status, bytes.
# Ví dụ dòng NASA (Common Log Format):
#   in24.inetnebr.com - - [01/Aug/1995:00:00:01 -0400] "GET /x.html HTTP/1.0" 200 1839
# Ví dụ dòng E-commerce (Combined Log Format — có thêm "..." "..." ở đuôi):
#   31.56.96.51 - - [22/Jan/2019:03:56:16 +0330] "GET /image/1 HTTP/1.1" 200 5667 "https://..." "Mozilla/5.0..." "-"
# Vì phần Combined chỉ NỐI THÊM ở cuối dòng, regex dưới (không neo `$` ở cuối)
# sẽ parse được CẢ HAI định dạng trong cùng một file.
# ----------------------------------------------------------------------------
# Điểm khác so với bản đầu: phần request dùng `(\S+)\s*(\S*)\s*(\S*)` thay vì
# `(\S+) (\S+) \S+` để CHỊU BẨN tốt hơn với file 3.3GB ngoài thực tế:
#   - Dòng thiếu resource/protocol (vd: "GET" cụt, request "-" khi client ngắt sớm)
#     vẫn khớp regex (group 4/5 rỗng) thay vì rớt cả dòng.
#   - Group 5 (protocol, vd: HTTP/1.1) không dùng tới nên bỏ qua.
# ----------------------------------------------------------------------------
#   group 1 = host (chuỗi không chứa khoảng trắng ở đầu dòng)
#   group 2 = timestamp nằm trong [ ... ]
#   group 3 = method (GET/POST/...; "-" nếu request hỏng)
#   group 4 = resource (đường dẫn được request; có thể rỗng với dòng hỏng)
#   group 5 = protocol (HTTP/1.0...) — bỏ qua, không dùng
#   group 6 = status gồm đúng 3 chữ số (200, 304, 404...)
#   group 7 = bytes (số, hoặc "-" khi không có nội dung trả về)
# ============================================================================
LOG_PATTERN = r'^(\S+)\s+\S+\s+\S+\s+\[([^\]]+)\]\s+"(\S+)\s*(\S*)\s*(\S*)"\s+(\d{3})\s+(\S+)'


def parse_args():
    """Đọc tham số dòng lệnh để pipeline linh hoạt với mọi vị trí file log.

    - Mỗi default đều đọc biến môi trường trước (INPUT_PATH/OUTPUT_DIR/BASELINE_PATH/SPARK_MASTER)
      để khi chạy trong container Docker chỉ cần set env, không cần sửa code.
      (Trong container, đường dẫn là /data/access.log và /data/output do docker-compose mount.)
    """
    p = argparse.ArgumentParser(description="Web Access Log Analytics — Spark batch pipeline")
    p.add_argument("--input", default=os.environ.get("INPUT_PATH", "data/raw/access.log"),
                   help="Đường dẫn file log thô, thư mục chứa log, hoặc glob (vd: data/raw/*.log)")
    p.add_argument("--output", default=os.environ.get("OUTPUT_DIR", "data/processed"),
                   help="Thư mục xuất các file CSV tóm tắt")
    p.add_argument("--baseline", default=os.environ.get("BASELINE_PATH"),
                   help="Đường dẫn file JSON ngưỡng chuẩn. Bỏ trống = tự đặt: local (output data/processed) "
                        "-> data/baseline_rules.json (đúng chỗ dashboard đọc); output khác (vd /data/output "
                        "trong Docker) -> nằm cùng thư mục output.")
    p.add_argument("--master", default=os.environ.get("SPARK_MASTER"),
                   help='None (mặc định): KHÔNG ép trong code để tôn trọng flag --master của spark-submit '
                        '(config trong code luôn thắng flag submit nên không được hardcode local[*]). '
                        'Truyền tường minh để ép chế độ chạy, vd: "local[*]", "spark://spark-master:7077"')
    return p.parse_args()


def resolve_inputs(input_path):
    """Chuẩn hoá --input thành danh sách đường dẫn Spark có thể đọc.

    - Nếu là file -> trả về nguyên.
    - Nếu là thư mục -> đọc đệ quy mọi file bên trong (phục vụ data/raw/ có nhiều file log).
    """
    if os.path.isdir(input_path):
        # Thêm "/*" để Spark đọc toàn bộ file trong thư mục (kể cả thư mục lồng nhau vẫn đọc được file trực tiếp)
        return os.path.join(input_path, "*")
    if not os.path.exists(input_path) and "*" not in input_path:
        print(f"[LỖI] Không tìm thấy input: {input_path}", file=sys.stderr)
        print("       Hãy bỏ file access.log vào data/raw/ hoặc truyền --input <đường-dẫn-log>", file=sys.stderr)
        sys.exit(1)
    return input_path


def build_spark(master=None):
    """Khởi tạo SparkSession.

    - master=None (mặc định): KHÔNG gọi .master() trong code để tôn trọng flag `--master`
      của spark-submit (vì config set trong code luôn thắng flag submit — đây chính là bug
      khiến job trước chạy local[*] dù đã truyền spark://spark-master:7077).
      Chạy `spark-submit` không flag -> Spark tự default local[*] (dùng hết CPU máy).
      Chạy `spark-submit --master spark://spark-master:7077` -> task phân tán cho 2 worker.
    - master="local[*]" / "spark://...": ép chế độ chạy tường minh từ CLI/env.
    """
    builder = (SparkSession.builder
               .appName("WebLogAnalytics")   # Tên job hiển thị trên Spark UI (Master :8080, local :4040)
               .config("spark.sql.shuffle.partitions", "8")  # Ít partition cho dữ liệu tóm tắt, chạy nhanh hơn default 200
               .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")  # Parse timestamp sai format -> NULL thay vì crash job
               # Chịu tải lớn (total.log 105M dòng / ~3.4M host): nới task size + result size
               # để createDataFrame(labels) và toPandas() không sập ở 128MB/1g mặc định.
               # Vẫn tôn trọng --conf của spark-submit khi user ép tường minh? Không:
               # config trong code thắng flag submit nên đặt mức vừa phải (256m/2g).
               .config("spark.rpc.message.maxSize", "256")
               .config("spark.driver.maxResultSize", "2g"))
    if master:
        builder = builder.master(master)  # Chỉ ép khi user yêu cầu rõ ràng
    try:
        spark = builder.getOrCreate()
    except Exception as e:
        # Fallback cuối: môi trường thiếu cluster/Spark đầy đủ thì chạy local cho đỡ crash
        print(f"[CẢNH BÁO] Không tạo được SparkSession ({e}), thử lại với local[*]...")
        spark = builder.master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")  # Bớt log INFO gây nhiễu, chỉ hiện cảnh báo/lỗi
    return spark


def parse_logs(spark, input_path):
    """Đọc text thô + dùng Regex bóc tách 6 trường, trả về DataFrame đã làm sạch."""
    # Đọc mỗi dòng log thành 1 row cột `value` (kiểu text, chưa cấu trúc gì cả)
    raw = spark.read.text(input_path)

    # Áp regex để trích từng group; regexp_extract(value, pattern, group_index).
    # Lưu ý index theo pattern chịu-bẩn 7 group: status=6, bytes=7 (group 5 là protocol, bỏ qua).
    df = raw.select(
        F.regexp_extract("value", LOG_PATTERN, 1).alias("host"),
        F.regexp_extract("value", LOG_PATTERN, 2).alias("ts_raw"),
        F.regexp_extract("value", LOG_PATTERN, 3).alias("method"),
        F.regexp_extract("value", LOG_PATTERN, 4).alias("resource"),
        F.regexp_extract("value", LOG_PATTERN, 6).alias("status_raw"),
        F.regexp_extract("value", LOG_PATTERN, 7).alias("bytes_raw"),
    )

    # ---- LÀM SẠCH DỮ LIỆU (ép kiểu + lọc bản ghi lỗi) ----
    df = (df
          # Ép status về số nguyên; dòng nào không khớp regex sẽ cho chuỗi rỗng -> cast ra NULL
          .withColumn("status", F.col("status_raw").cast("int"))
          # Cột bytes có thể là "-" (vd: response 304 không có body) -> thay "-" thành 0 rồi ép kiểu long.
          # Dùng when/otherwise thay vì cast trực tiếp để tránh NULL lan tràn.
          .withColumn("bytes", F.when(F.col("bytes_raw") == "-", 0)
                      .otherwise(F.col("bytes_raw").cast("long")))
          # Chuyển "01/Aug/1995:00:00:01 -0400" thành kiểu timestamp thật để group theo ngày được.
          # Format: dd/MMM/yyyy:HH:mm:ss Z (vd: Z = -0400 là múi giờ).
          .withColumn("timestamp", F.to_timestamp("ts_raw", "dd/MMM/yyyy:HH:mm:ss Z"))
          # Lọc bỏ bản ghi lỗi: không parse được host/status/timestamp, hoặc bytes âm.
          .filter((F.col("host") != "") & F.col("status").isNotNull()
                  & F.col("timestamp").isNotNull() & (F.col("bytes") >= 0))
          .select("host", "timestamp", "method", "resource", "status", "bytes"))

    df.cache()  # Cache vì DF sạch này được dùng lại ở cả 4 bước thống kê bên dưới
    return df


def descriptive_stats(df):
    """1) THỐNG KÊ MÔ TẢ dung lượng response (cột `bytes`).

    - Mean: giá trị trung bình (nhạy với outlier — sẽ so sánh với Median để thấy lệch phải).
    - P50 (Median), P90, P99: các phân vị — cho biết 50/90/99% response nhỏ hơn ngưỡng nào.
    - Dùng `approxQuantile(..., 0.01)` thay vì percentile chính xác vì:
        + Thuật toán xấp xỉ (Greenwald-Khanna) chỉ cần 1 lần duyệt, O(n), không sort toàn bộ 11.8M dòng.
        + Tránh cảnh báo WindowExec / tràn bộ nhớ của hàm percentile_exact trên dữ liệu lớn.
        + Sai số tương đối 1% là chấp nhận được cho mục đích đặt ngưỡng cảnh báo.
    """
    mean_bytes = df.agg(F.mean("bytes")).first()[0] or 0.0
    # approxQuantile trả về list theo đúng thứ tự probabilities yêu cầu
    p50, p90, p99 = df.approxQuantile("bytes", [0.5, 0.9, 0.99], 0.01)
    print(f"[STATS] mean={mean_bytes:.1f} | P50={p50} | P90={p90} | P99={p99}")
    return {"mean_bytes": float(mean_bytes), "p50": float(p50), "p90": float(p90), "p99": float(p99)}


def daily_traffic(df):
    """2) CHUỖI THỜI GIAN: gom nhóm theo ngày + Moving Average 3 ngày.

    - requests: tổng lượt truy cập mỗi ngày.
    - moving_avg_3d: trung bình trượt 3 ngày gần nhất (làm mượt nhiễu ngày, lộ xu hướng tăng/giảm).
    - Công thức tại ngày t: MA3(t) = (requests(t-2) + requests(t-1) + requests(t)) / 3.
    - Dùng Window orderBy(date).rowsBetween(-2, 0): lấy khung 2 ngày trước + hiện tại.
    """
    daily = (df.withColumn("date", F.to_date("timestamp"))
               .groupBy("date")
               .agg(F.count("*").alias("requests"),           # Đếm số dòng log mỗi ngày
                    F.sum("bytes").alias("total_bytes"),      # Tổng dung lượng phục vụ mỗi ngày
                    F.avg("bytes").alias("avg_bytes")))       # Dung lượng trung bình mỗi request
    # Bảng ngày sau groupBy chỉ còn vài chục dòng: partitionBy(lit(1)) gom toàn bộ về ĐÚNG 1
    # partition để Window orderBy toàn cục tính MA3 chính xác trên cả chuỗi thời gian, đồng thời
    # dập WARN "No Partition Defined for Window operation" (Spark xét logical plan, repartition
    # thông thường không dập được WARN này). An toàn vì làm trên bảng TÓM TẮT — tuyệt đối không
    # áp chiêu này lên bảng log thô 11.8M dòng.
    daily = daily.withColumn("_one", F.lit(1))
    w = Window.partitionBy("_one").orderBy("date").rowsBetween(-2, 0)  # Khung trượt: 2 ngày trước + hiện tại
    daily = daily.withColumn("moving_avg_3d", F.avg("requests").over(w)).drop("_one")
    return daily.orderBy("date")


def zscore_anomalies(df):
    """3) PHÁT HIỆN BẤT THƯỜNG BẰNG Z-SCORE theo từng Host (IP).

    - Ý tưởng: host nào gửi số request vượt xa mặt bằng chung thì nghi vấn (crawl, DDoS, scanner).
    - Bước 1: đếm total_requests cho mỗi host.
    - Bước 2: tính trung bình mu và độ lệch chuẩn sigma của total_requests trên TOÀN BỘ host.
    - Bước 3: chuẩn hoá mỗi host:  Z = (x - mu) / sigma.
      (Z cho biết host đó lệch bao nhiêu "đơn vị độ lệch chuẩn" khỏi trung bình.)
    - Bước 4: lọc Z > 3. Vì với phân phối chuẩn, P(|Z| > 3) ≈ 0.3%, nên ngưỡng 3 giữ lại
      đúng các ca cực đoan mà ít báo động giả.
    - Trả về (bảng bất thường, mu, sigma) để tái sử dụng cho baseline + so sánh với ECOD.
    """
    per_host = df.groupBy("host").agg(F.count("*").alias("total_requests"))
    stats = per_host.agg(F.mean("total_requests").alias("mu"),
                         F.stddev("total_requests").alias("sigma")).first()
    mu, sigma = float(stats["mu"] or 0.0), float(stats["sigma"] or 0.0)
    # Tránh chia cho 0 khi mọi host có số request bằng nhau (sigma = 0)
    sigma_safe = sigma if sigma and sigma > 0 else 1.0
    anomalies = (per_host
                 .withColumn("z_score", (F.col("total_requests") - mu) / sigma_safe)
                 .filter(F.col("z_score") > 3)      # Ngưỡng cảnh báo Traffic cao
                 .orderBy(F.col("z_score").desc()))
    print(f"[ZSCORE] mu={mu:.2f} sigma={sigma:.2f} -> {anomalies.count()} host có Z > 3")
    return anomalies, mu, sigma


def core_model(df, anomalies_z, mu, sigma):
    """4) TRÍCH XUẤT ĐẶC TRƯNG ĐA BIẾN + CHẠY MÔ HÌNH CỐT LÕI DUY NHẤT.

    Mô hình production chốt: HYBRID (IForest + COPOD) — fusion trung bình
    điểm số đã min-max của 2 họ trực giao:
      - IForest (pyod): rừng cây cắt ngẫu nhiên — điểm bất thường bị "cô lập"
        sau vài nhát cắt (mạnh với dị biệt toàn cục).
      - COPOD (pyod): copula thực nghiệm, không tham số — đo độ lệch phân phối
        đuôi đa chiều (mạnh với dị biệt thống kê).
    Hai họ ít tương quan sai số nên cộng hưởng: F1 cao nhất thực nghiệm (0.6348)
    mà runtime fusion chỉ ~0.2s. (Chi tiết so sánh 8 model xem phụ lục
    BAO_CAO_THUC_NGHIEM.md — pipeline production chỉ chạy model này.)

    - Vì log thô KHÔNG có nhãn thật, dùng nhãn GIẢ từ Z-Score (host Z > 3 coi
      như "bất thường thật") để đo F1 = độ nhất quán với phương pháp đơn biến.
    - 4 đặc trưng mỗi host (đã chuẩn hoá StandardScaler vì khác thang đo):
        total_requests  = số request (độ "ồn ào" của host)
        error_rate      = tỉ lệ response 4xx/5xx (cao -> nghi rà quét lỗ hổng)
        unique_endpoints= số resource khác nhau (cao -> nghi crawl toàn site)
        avg_bytes       = dung lượng TB mỗi request (cao -> nghi leech tài nguyên)
    - Ngưỡng cắt fusion = tỉ lệ bất thường quan sát từ Z-Score (top-rate),
      luôn gắn cờ ít nhất 1 host để tránh bảng rỗng.
    """
    from pyspark.sql.functions import approx_count_distinct  # noqa: F401 (giữ import tường minh cho dễ đọc)

    FEATURES = ["total_requests", "error_rate", "unique_endpoints", "avg_bytes"]

    # Gom 4 đặc trưng về 1 bảng mỗi-host-1-dòng (toàn bộ phép nặng chạy phân tán trên Spark)
    feats = (df.groupBy("host").agg(
        F.count("*").alias("total_requests"),
        # avg(CASE WHEN status>=400 THEN 1 ELSE 0) chính là tỉ lệ request lỗi của host
        F.avg(F.when(F.col("status") >= 400, 1).otherwise(0)).alias("error_rate"),
        # Đếm gần đúng số endpoint distinct (HyperLogLog) — nhanh và nhẹ RAM hơn countDistinct chính xác
        F.approx_count_distinct("resource").alias("unique_endpoints"),
        F.avg("bytes").alias("avg_bytes"),
    ))

    # Gắn nhãn giả từ Z-Score: join với bảng anomalies (host nào có mặt -> label 1, còn lại 0)
    bad_hosts = anomalies_z.select("host").withColumn("true_label", F.lit(1))
    feats = feats.join(bad_hosts, on="host", how="left").fillna({"true_label": 0})

    f1_scores = {}
    runtimes = {}
    try:
        # toPandas() đòi pandas trên driver — image Docker gốc KHÔNG có sẵn nên phải nằm
        # trong try cùng với các import dưới. Sập ở đây là bình thường, pipeline vẫn chạy tiếp.
        pdf = feats.toPandas()  # Chỉ collect bảng host (vài trăm nghìn dòng là cùng) — nhẹ hơn nhiều so với 11.8M dòng log
        # Chuẩn hoá vì 4 đặc trưng có thang đo khác nhau
        # (request đếm bằng nghìn, error_rate chỉ 0..1 — không scale thì model bị lệch).
        import math
        from sklearn.preprocessing import StandardScaler
        from sklearn.metrics import f1_score
        from pyod.models.iforest import IForest
        from pyod.models.copod import COPOD

        X = pdf[FEATURES].fillna(0).to_numpy(dtype=float)
        Xs = StandardScaler().fit_transform(X)
        y_true = pdf["true_label"].to_numpy(dtype=int)

        # contamination cho pyod PHẢI là float (bản cũ dùng "auto" chỉ hợp lệ với
        # sklearn IsolationForest cũ; pyod gọi contamination.eval() nên chuỗi gây
        # AttributeError). Dùng tỉ lệ bất thường quan sát từ nhãn giả Z-Score.
        # Kẹp [0.001, 0.4]: đủ nhỏ để không gắn cờ tràn lan, đủ lớn để pyod không
        # suy biến khi rate ~ 0.0003 (115/333k host như log thật).
        rate_observed = float(sum(y_true)) / len(y_true) if len(y_true) else 0.01
        contamination = max(0.001, min(0.4, rate_observed if rate_observed > 0 else 0.01))

        # ---- Fit 2 thành phần của hybrid (giữ decision_scores_ để fusion) ----
        t0 = time.time()
        iforest = IForest(n_estimators=100, contamination=contamination, random_state=42)
        iforest.fit(Xs)
        # COPOD: không tham số, không cần random_state
        copod = COPOD(contamination=contamination)
        copod.fit(Xs)
        fit_time = time.time() - t0
        # IForest/COPOD (pyod): decision_scores_ càng cao càng bất thường — dùng
        # trực tiếp, KHÔNG đảo dấu (chỉ khi dùng sklearn score_samples gốc mới lấy âm).
        iso_score = list(iforest.decision_scores_)
        copod_score = list(copod.decision_scores_)

        def _minmax(a):
            """Chuẩn hoá mảng về [0,1] (cao = càng bất thường); mảng hằng -> toàn 0 để khỏi chia cho 0."""
            lo, hi = float(min(a)), float(max(a))
            return [(v - lo) / (hi - lo) for v in a] if hi > lo else [0.0] * len(a)

        def _fuse_and_cut(score_a, score_b, label_name):
            """Fusion trung bình 2 điểm đã min-max + ngưỡng top-rate theo Z-Score.

            - Ngưỡng cắt = tỉ lệ bất thường quan sát từ Z-Score (vd: Z bắt 5% host
              thì hybrid cũng lấy top 5% điểm cao nhất) — luôn có ít nhất 1 host
              bị gắn cờ để tránh bảng rỗng.
            - Công thức: k = ceil(rate*n) host điểm cao nhất;
              cutoff = phần tử đứng thứ (n-k) sau khi sort tăng dần.
              (Bản đầu dùng int(n*(1-rate))-1 bị lệch 1 khiến gắn cờ thừa.)
            """
            t0 = time.time()
            fused = [0.5 * a + 0.5 * b for a, b in zip(_minmax(score_a), _minmax(score_b))]
            rate = max(float(sum(y_true)) / len(y_true), 1.0 / len(y_true))
            n = len(fused)
            k = max(1, math.ceil(rate * n))
            cutoff = sorted(fused)[n - k]
            labels = [1 if s >= cutoff else 0 for s in fused]
            dt = time.time() - t0
            f1 = float(f1_score(y_true, labels, zero_division=0))
            return labels, f1, dt, rate

        # ---- Fusion duy nhất: IForest + COPOD (trung bình min-max + top-rate) ----
        labels, f1, dt_fuse, rate = _fuse_and_cut(iso_score, copod_score, "hybrid_iforest_copod")
        pdf["hybrid_label"] = labels
        f1_scores["hybrid_iforest_copod"] = f1
        runtimes["hybrid_iforest_copod"] = round(fit_time + dt_fuse, 3)
        print(f"[HYBRID_IFOREST_COPOD] F1(vs Z-Score pseudo-label) = {f1:.4f} "
              f"(IForest + COPOD, ngưỡng top {rate:.1%}) | {fit_time + dt_fuse:.2f}s")

        # Trả về DataFrame Spark để ghi CSV.
        # FIX sập "Serialized task ... exceeds max allowed 128MB" với total.log
        # (105M dòng / ~3.4M host): bản cũ createDataFrame(pdf_full 7 cột ~151MB)
        # ship nguyên bảng qua closure 1 task -> vượt giới hạn RPC.
        # Bản mới chỉ ship 2 cột (host, hybrid_label) rồi join phân tán với `feats`
        # (đang nằm trên executor), giảm ~5x task size. Chia chunk 500k dòng + union
        # để mỗi task chỉ ~vài MB, an toàn dù host lên tới chục triệu.
        print(f"[HYBRID] Tổng số host đưa vào model: {len(pdf):,}")
        spark = df.sparkSession
        label_pdf = pdf[["host", "hybrid_label"]]
        chunk = 500_000
        labels_sdf = None
        for i in range(0, len(label_pdf), chunk):
            part = spark.createDataFrame(label_pdf.iloc[i:i + chunk])
            labels_sdf = part if labels_sdf is None else labels_sdf.union(part)
        result = feats.join(labels_sdf, on="host", how="left").fillna({"hybrid_label": 0})
        return result, f1_scores, runtimes
    except ImportError as e:
        # Thiếu pandas/pyod/sklearn (đúng tình trạng image Docker gốc): bỏ qua model nhưng
        # VẪN TRẢ bảng features Spark nguyên thủy để pipeline ghi CSV + baseline bình thường.
        print(f"[MODELS] Bỏ qua (thiếu thư viện: {e}). Muốn F1-Score: pip install pandas pyod scikit-learn rồi chạy lại.")
        return feats, {}, {}


def write_single_csv(df, path, partitions=1):
    """Ghi DataFrame thành CSV có header.

    - partitions=1 (mặc định): coalesce(1) -> ĐÚNG 1 file duy nhất (tiện Excel/Streamlit).
      Chỉ dùng cho các bảng TÓM TẮT nhỏ (theo ngày / theo host bất thường vài trăm dòng).
    - partitions>1: repartition(N) -> thư mục chứa N file part-*.csv.
      BẮT BUỘC cho bảng lớn (host_features_hybrid với total.log ~3.4M host):
      coalesce(1) dồn hết về 1 executor gây task ~150MB vượt
      spark.rpc.message.maxSize + OOM. Dashboard (`app/app.py:_read_spark_csv`)
      đã tự nối mọi part-*.csv nên đọc multi-part bình thường.
    """
    if partitions and partitions > 1:
        (df.repartition(partitions).write.mode("overwrite").option("header", True).csv(path))
    else:
        (df.coalesce(1).write.mode("overwrite").option("header", True).csv(path))
    print(f"[XUẤT] {path} (partitions={partitions})")


def fmt_hms(seconds):
    """Định dạng giây thành chuỗi gọn để in log + dashboard (vd: 754.3 -> "12p34s")."""
    s = int(round(seconds))
    if s < 60:
        return f"{s}s"
    m, sec = divmod(s, 60)
    if m < 60:
        return f"{m}p{sec:02d}s"
    h, m = divmod(m, 60)
    return f"{h}h{m:02d}p{sec:02d}s"


def main():
    args = parse_args()
    t_start = time.time()  # Bấm giờ tổng từ đầu job (bao cả dựng SparkSession) để đo wall-clock thật
    input_path = resolve_inputs(args.input)
    os.makedirs(args.output, exist_ok=True)  # Tạo data/processed (hoặc /data/output) nếu chưa có

    # Resolve đường dẫn baseline: user truyền tường minh thì dùng; không thì suy từ --output.
    # (Fix bug FileNotFoundError trong container: trước đây default cứng "data/baseline_rules.json"
    # là đường dẫn TƯƠNG ĐỐI, trong container thư mục làm việc không có data/ nên ghi file sập.)
    if args.baseline:
        baseline_path = args.baseline
    elif os.path.normpath(args.output) == os.path.normpath("data/processed"):
        baseline_path = os.path.join("data", "baseline_rules.json")  # Local: đúng chỗ dashboard đọc
    else:
        baseline_path = os.path.join(args.output, "baseline_rules.json")  # Docker: nằm cùng 3 CSV trong output
    if os.path.dirname(baseline_path):
        os.makedirs(os.path.dirname(baseline_path), exist_ok=True)  # Tạo thư mục cha nếu chưa có

    spark = build_spark(args.master)
    try:
        print(f"[MASTER] yêu cầu={args.master} | thực tế={spark.sparkContext.master}")
        print(f"[ĐỌC] {input_path}")
        df = parse_logs(spark, input_path)
        total = df.count()  # Đếm tổng dòng hợp lệ (action đầu tiên, đồng thời materialize cache)
        print(f"[SẠCH] {total} bản ghi hợp lệ")

        n_hosts = df.select("host").distinct().count()
        success_rate = df.filter(F.col("status") < 400).count() / total if total else 0.0

        desc = descriptive_stats(df)          # Mean, P50/P90/P99 của bytes
        daily = daily_traffic(df)             # Requests theo ngày + MA3
        anomalies, mu, sigma = zscore_anomalies(df)  # Z-Score theo host
        host_models, f1_scores, runtimes = core_model(df, anomalies, mu, sigma)  # Model cốt lõi duy nhất + timing

        # ---- XUẤT ARTIFACTS: 3 file CSV tóm tắt ----
        write_single_csv(daily, os.path.join(args.output, "daily_traffic.csv"))
        write_single_csv(anomalies, os.path.join(args.output, "anomalies_zscore.csv"))
        # Bảng host lớn (~3.4M dòng với total.log): ghi 8 part để tránh
        # sập "Serialized task ... exceeds max allowed" của coalesce(1).
        write_single_csv(host_models, os.path.join(args.output, "host_features_hybrid.csv"), partitions=8)

        # ---- XUẤT NGƯỠNG CHUẨN cho tầng dashboard realtime dùng lại ----
        # Ghi SUPERSET 2 bộ key để tương thích cả hai phía:
        #   + Bộ key "mu/sigma/p99..." do detector.py và app.py đọc.
        #   + Bộ key "mu_requests/p99_bytes..." của script Docker thuần (log_analysis.py).
        # Nhờ đó chạy pipeline nào thì dashboard cũng đọc được, không phải sửa code.
        baseline = {
            "mu": mu, "sigma": sigma,                       # Tham số phân phối số request/host
            "mean_bytes": desc["mean_bytes"],
            "p50": desc["p50"], "p90": desc["p90"], "p99": desc["p99"],  # Phân vị dung lượng
            "z_threshold": 3,                                # Ngưỡng Z-Score gắn cờ Traffic cao
            "error_rate_threshold": 0.5,                     # Ngưỡng error_rate gắn cờ nghi Scanner
            "core_model": {                                  # Mô hình production duy nhất (dashboard Tab 1 đọc khối này)
                "name": "HYBRID (IForest+COPOD)",
                "f1": f1_scores.get("hybrid_iforest_copod"),
                "runtime_s": runtimes.get("hybrid_iforest_copod"),
            },
            "f1_scores": f1_scores,                     # Giữ dict 1 key để dashboard/baseline cũ vẫn đọc được
            "runtimes": runtimes,                        # Thời gian fit + fusion của core model (giây)
            "total_requests": total, "n_hosts": n_hosts,     # Quy mô dữ liệu lịch sử
            "success_rate": success_rate,                    # Tỉ lệ response < 400 (KPI dashboard)
            "total_records": total,                           # Alias tương thích script Docker
            "p50_bytes": desc["p50"], "p90_bytes": desc["p90"], "p99_bytes": desc["p99"],
            "mu_requests": mu, "sigma_requests": sigma, "threshold_z": 3.0,
        }
        total_runtime = time.time() - t_start  # Tổng giờ job (đo tới sau khi ghi xong artifacts)
        baseline["total_runtime_s"] = round(total_runtime, 1)  # Dashboard Tab 1 đọc key này
        baseline["total_runtime_hms"] = fmt_hms(total_runtime)
        with open(baseline_path, "w", encoding="utf-8") as f:
            json.dump(baseline, f, indent=2, ensure_ascii=False)
        print(f"[XUẤT] {baseline_path}")
        print(f"[TỔNG] Thời gian chạy pipeline: {total_runtime:.1f}s "
              f"({fmt_hms(total_runtime)}) | {total:,} dòng hợp lệ")
        print("[XONG] Pipeline hoàn tất.")
    finally:
        spark.stop()  # Luôn giải phóng Spark, tránh treo tiến trình Java


if __name__ == "__main__":
    main()
