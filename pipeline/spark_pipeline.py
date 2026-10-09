# -*- coding: utf-8 -*-
"""
TẦNG 1 — BATCH PROCESSING (chạy Offline bằng PySpark).

Chức năng: đọc log thô -> làm sạch -> tính các giải thuật thống kê
(Mean, P50/P90/P99, Moving Average 3 ngày, Z-Score, so sánh 8 mô hình
ECOD + IForest + CBLOF + LOF + COPOD + 3 HYBRID(KMeans+IForest, KMeans+LOF, IForest+COPOD)
bằng F1-Score / Precision / Recall và thời gian chạy)
-> xuất artifacts CSV + file ngưỡng chuẩn `baseline_rules.json`.

ĐÁNH GIÁ (quan trọng, xem docstring của compare_models):
  - Chuẩn: CẮT TOP-K cho CẢ 8 model bằng đúng tỉ lệ rate của nhãn giả Z-Score
    -> mọi model dùng chung 1 ngưỡng, bảng F1 mới công bằng.
  - Đường kiểu cũ (model đơn để pyod cắt ở contamination bị kẹp 0.001) vẫn được
    xuất song song vào `f1_scores_contamination` để tái lập bảng cũ và đối chiếu.
  - Ablation `f1_scores_ablate`: bỏ feature `total_requests` (chính là feature sinh
    ra nhãn giả) để đo mức độ rò rỉ nhãn (label leakage).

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
    p.add_argument("--no-ablate", action="store_true",
                   help="Bỏ bước ablation (chạy lại 8 model trên 3 feature đã bỏ total_requests) để tiết kiệm thời gian")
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
               .config("spark.sql.legacy.timeParserPolicy", "CORRECTED"))  # Parse timestamp sai format -> NULL thay vì crash job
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


def compare_models(df, anomalies_z, ablate=True):
    """4) TRÍCH XUẤT ĐẶC TRƯNG ĐA BIẾN + SO SÁNH 8 MÔ HÌNH, đo F1/Precision/Recall & runtime.

    - Vì log thô KHÔNG có nhãn thật (không ai gán sẵn "host này là tấn công"), ta dùng
      nhãn GIẢ (pseudo-ground-truth) từ Z-Score: host nào Z > 3 coi như "bất thường thật".
      Mục đích KHÔNG phải chứng minh model đúng tuyệt đối, mà để ĐO ĐỘ NHẤT QUÁN
      giữa phương pháp đơn biến (Z-Score) và các phương pháp đa biến.
    - 4 đặc trưng mỗi host:
        total_requests  = số request (độ "ồn ào" của host)
        error_rate      = tỉ lệ response 4xx/5xx (cao -> nghi rà quét lỗ hổng)
        unique_endpoints= số resource khác nhau (cao -> nghi crawl toàn site)
        avg_bytes       = dung lượng TB mỗi request (cao -> nghi leech tài nguyên)
    - 5 mô hình đơn so sánh trên CÙNG đặc trưng đã chuẩn hoá (StandardScaler):
        ECOD   (pyod): phân phối thực nghiệm ECDF từng chiều, cộng điểm -log 2 đuôi.
        IForest(pyod): rừng cây cắt ngẫu nhiên — điểm bất thường bị "cô lập" sau vài nhát cắt.
        CBLOF  (pyod): họ KMeans — cụm host trước, host xa centroid cụm mình thì bất thường.
        LOF    (pyod): mật độ cục bộ — host thưa hơn hẳn K láng giềng thì bất thường.
          Bổ sung điểm mù của IForest (IForest kém với cụm dày đặc, LOF mạnh).
        COPOD  (pyod): bản kế nhiệm của ECOD (2020), không tham số, dùng copula thực nghiệm.
          Cặp thống kê hiện đại để đi cùng IForest trong hybrid mới.
    - 3 HYBRID (score fusion): chuẩn hoá 2 điểm số về [0,1] rồi lấy trung bình cộng.
        hybrid (KMeans + IForest): baseline cũ — cụm toàn cục + cô lập cục bộ.
        hybrid_kmeans_lof (KMeans + LOF): cụm toàn cục + mật độ cục bộ.
          KMeans bắt nhóm hành vi, LOF bắt điểm thưa trong/cạnh cụm.
        hybrid_iforest_copod (IForest + COPOD): cô lập + thống kê copula.
          Hai họ trực giao nên cộng hưởng mạnh, ít tương quan sai số.
      Fusion trung bình thay vì vote cứng AND/OR vốn giòn khi 1 model sai.
    - Runtime: đo bằng time.time() quanh từng fit/fusion để chứng minh
      model mạnh hơn đánh đổi thời gian tính (trả lời câu hỏi "sao job chạy lâu").

    =========================================================================
    CÁCH ĐO ĐƯỢC CHUẨN HÓA (điểm quan trọng nhất của bảng F1)
    -------------------------------------------------------------------------
    rate = tỉ lệ host bị Z-Score gắn cờ (vd 115/333.498 ≈ 0,0345%).

    * CHUẨN MỚI (`f1_scores`): CẢ 8 model đều cắt top-k theo đúng `rate`
      -> mỗi model gắn cờ đúng ~115 host = bằng đúng số host của nhãn giả.
      Khi mọi model có cùng số cờ thì F1 đo đúng CHẤT LƯỢNG XẾP HẠNG.

    * ĐƯỜNG KIỂU CŨ (`f1_scores_contamination`, giữ để tái lập bảng cũ):
      5 model đơn để pyod tự cắt ở `contamination` bị KẸP xuống 0.001
      (vì rate thật 0.000345 < 0.001) -> mỗi model gắn ~333 host = GẤP 3 lần 115.
      Khi đó trần F1 của model đơn dù xếp hạng hoàn hảo cũng chỉ
          F1_max = 2*115/(333+115) ≈ 0,5135
      còn hybrid cắt top-k có trần ≈ 0,99.
      => Bảng cũ nghiêng về hybrid là do NGƯỠNG CẮT, không hẳn do model đơn yếu.

    * ABLATION (`f1_scores_ablate`, `ablate=True`): nhãn giả sinh từ `total_requests`
      mà feature đó cũng nằm trong vector đầu vào -> model nào weight vào nó sẽ
      "thắng sẵn" (label leakage). Chạy lần 2 với 3 feature CÒN LẠI để đo mức độ
      rò rỉ: F1 còn cao nghĩa là 3 feature khác cũng tái hiện được nhãn.

    * Precision/Recall xuất kèm F1 để trả lời "F1 thấp là do P hay do R".
    =========================================================================
    """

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

    # Kết quả cho 4 bộ đo (xem docstring): top-k / contamination kiểu cũ / ablation / P-R
    f1_topk, f1_contam, f1_ablate = {}, {}, {}
    precision_scores, recall_scores = {}, {}
    runtimes, runtimes_ablate = {}, {}
    try:
        # toPandas() đòi pandas trên driver — image Docker gốc KHÔNG có sẵn nên phải nằm
        # trong try cùng với các import dưới. Sập ở đây là bình thường, pipeline vẫn chạy tiếp.
        import math
        import time
        from sklearn.preprocessing import StandardScaler
        from sklearn.cluster import KMeans
        from sklearn.metrics import f1_score, precision_score, recall_score
        from pyod.models.ecod import ECOD
        from pyod.models.iforest import IForest
        from pyod.models.cblof import CBLOF
        from pyod.models.lof import LOF
        from pyod.models.copod import COPOD

        # Chỉ collect bảng host (vài trăm nghìn dòng là cùng) — nhẹ hơn nhiều so với 11.8M dòng log
        pdf = feats.toPandas()
        n = len(pdf)
        if n == 0:
            return feats, {}, {}, {}, {}, {}, {}, {}
        y_true = pdf["true_label"].to_numpy(dtype=int)

        # Chuẩn hoá vì 4 đặc trưng có thang đo khác nhau
        # (request đếm bằng nghìn, error_rate chỉ 0..1 — không scale thì model bị lệch).
        Xs = StandardScaler().fit_transform(pdf[FEATURES].fillna(0).to_numpy(dtype=float))

        # ---- rate: NGƯỠNG DÙNG CHUNG cho CẢ 8 model (cắt top-k) ----
        rate = max(float(y_true.sum()) / n, 1.0 / n)
        n_flag = max(1, math.ceil(rate * n))
        print(f"[EVAL] nhãn giả Z-Score: {int(y_true.sum())}/{n} host = {rate:.6%} "
              f"-> top-k mỗi model = {n_flag} cờ")

        # contamination CHỈ còn dùng cho đường kiểu cũ: pyod tự cắt ở percentile
        # (1-contamination) của decision_scores_.
        # Kẹp [0.001, 0.4] vì pyod không chịu rate ~0.0003 (115/333k host):
        # hệ quả là mỗi model đơn gắn ~333 cờ (gấp 3 lần 115) — xem docstring.
        contamination = max(0.001, min(0.4, rate if rate > 0 else 0.01))

        def _minmax(a):
            """Chuẩn hoá mảng về [0,1] (cao = càng bất thường); mảng hằng -> toàn 0 để khỏi chia cho 0."""
            lo, hi = float(min(a)), float(max(a))
            return [(v - lo) / (hi - lo) for v in a] if hi > lo else [0.0] * len(a)

        def _topk(scores, rate_):
            """Gắn cờ đúng k = ceil(rate*n) host có điểm cao nhất (điểm hoà bằng cutoff cũng dính).

            Công thức: cutoff = phần tử đứng thứ (n-k) sau khi sort tăng dần.
            (Bản đầu dùng int(n*(1-rate))-1 bị lệch 1 khiến gắn cờ thừa.)
            """
            if not scores:
                return []
            k = max(1, math.ceil(rate_ * len(scores)))
            cutoff = sorted(scores)[len(scores) - k]
            return [1 if s >= cutoff else 0 for s in scores]

        def _metrics(labels):
            """Trả (F1, Precision, Recall) giữa labels và nhãn giả Z-Score."""
            p = float(precision_score(y_true, labels, zero_division=0))
            r = float(recall_score(y_true, labels, zero_division=0))
            f = float(f1_score(y_true, labels, zero_division=0))
            return f, p, r

        def _fit_singles(X, write_cols):
            """Fit 5 model đơn trên ma trận ĐÃ scale rồi cắt top-k.

            - write_cols=True (bộ chính): ghi `*_label` (đường pyod contamination kiểu cũ)
              và `*_label_topk` (đường top-k công bằng) vào pdf để ghi CSV.
            - Trả (điểm số theo host, {f1 top-k}, {f1 contamination}, {runtime}).
            """
            factories = {
                "ecod": lambda: ECOD(contamination=contamination),
                # random_state cố định để chạy lại ra cùng kết quả (tái lập được cho báo cáo)
                "iforest": lambda: IForest(n_estimators=100, contamination=contamination, random_state=42),
                "cblof": lambda: CBLOF(n_clusters=8, contamination=contamination, random_state=42),
                # LOF: mật độ cục bộ, n_neighbors=20 là default chuẩn pyod/sklearn
                "lof": lambda: LOF(n_neighbors=20, contamination=contamination),
                # COPOD: không tham số, không cần random_state
                "copod": lambda: COPOD(contamination=contamination),
            }
            scores, f1t, f1c, rt = {}, {}, {}, {}
            for name, ctor in factories.items():
                t0 = time.time()
                model = ctor()
                model.fit(X)  # fit() + .labels_ (fit_predict đã deprecated ở pyod 2.x)
                dt = time.time() - t0
                rt[name] = round(dt, 3)
                # IForest/ECOD/COPOD/...: decision_scores_ càng cao càng bất thường — dùng trực tiếp,
                # KHÔNG đảo dấu (chỉ khi dùng sklearn score_samples gốc mới phải lấy âm).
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
            """Fusion trung bình 2 điểm đã min-max rồi cắt top-k (bước tính toán — không đo thời gian fit)."""
            # KMeans: khoảng cách tới centroid gần nhất (xa = bất thường toàn cục).
            t0 = time.time()
            n_clusters = max(2, min(8, n))  # Kẹp số cụm: đủ chia nhóm hành vi, không vượt số host
            km_dist = KMeans(n_clusters=n_clusters, n_init=10, random_state=42).fit(X).transform(X).min(axis=1)
            kmeans_dt = round(time.time() - t0, 3)
            pairs = {
                # Baseline cũ giữ lại để so sánh công bằng với 2 hybrid mới.
                "hybrid": (list(km_dist), scores["iforest"], f"KMeans k={n_clusters} + IForest"),
                # MỚI 1 (KMeans + Mới): cụm toàn cục + mật độ cục bộ.
                "hybrid_kmeans_lof": (list(km_dist), scores["lof"], f"KMeans k={n_clusters} + LOF"),
                # MỚI 2 (Isolation + Mới): cô lập + thống kê copula hiện đại.
                "hybrid_iforest_copod": (scores["iforest"], scores["copod"], "IForest + COPOD"),
            }
            out = {}
            for hname, (sa, sb, desc) in pairs.items():
                t0 = time.time()
                fused = [0.5 * a + 0.5 * b for a, b in zip(_minmax(sa), _minmax(sb))]
                labels = _topk(fused, rate)  # ngưỡng top-rate theo Z-Score — luôn có >= 1 host bị cờ
                dt = time.time() - t0
                if write_cols:
                    pdf[hname + "_label"] = labels
                f, p_, r_ = _metrics(labels)
                rt_out[hname] = round(dt, 3)
                out[hname] = (f, p_, r_, dt, desc)
            return out, kmeans_dt

        # ---- BỘ CHÍNH: 4 feature, 8 model, cắt top-k ----
        scores, f1_topk, f1_contam, rt = _fit_singles(Xs, write_cols=True)
        runtimes.update(rt)
        hybrids_out, kmeans_dt = _eval_hybrids(scores, Xs, write_cols=True, rt_out=runtimes)
        runtimes["kmeans_dist"] = kmeans_dt
        for hname, (f, p_, r_, dt, desc) in hybrids_out.items():
            f1_topk[hname] = f
            precision_scores[hname] = p_
            recall_scores[hname] = r_
            # Hybrid NGAY TỪ ĐẦU đã cắt top-rate theo Z-Score (giống chuẩn mới),
            # nên giá trị kiểu cũ == giá trị top-k -> tái lập đúng bảng cũ.
            f1_contam[hname] = f
            print(f"[{hname.upper()}] F1(top-k={n_flag} cờ) = {f:.4f} P = {p_:.4f} R = {r_:.4f} "
                  f"({desc}, ngưỡng top {rate:.4%}) | {dt:.2f}s")

        # Precision/Recall của 5 model đơn theo chuẩn top-k (hybrid đã ghi ở trên)
        for name in ("ecod", "iforest", "cblof", "lof", "copod"):
            labels_topk = _topk(scores[name], rate)
            _, precision_scores[name], recall_scores[name] = _metrics(labels_topk)

        # ---- ABLATION: bỏ total_requests (feature sinh nhãn) để đo label leakage ----
        if ablate:
            FEATURES_ABLATE = ["error_rate", "unique_endpoints", "avg_bytes"]
            print("[ABLATION] bỏ feature `total_requests` -> chạy lại 8 model trên 3 feature còn lại")
            Xa = StandardScaler().fit_transform(pdf[FEATURES_ABLATE].fillna(0).to_numpy(dtype=float))
            scores_a, f1_ablate, _, rt_a = _fit_singles(Xa, write_cols=False)
            runtimes_ablate.update(rt_a)
            hy_a, kmeans_dt_a = _eval_hybrids(scores_a, Xa, write_cols=False, rt_out=runtimes_ablate)
            runtimes_ablate["kmeans_dist"] = kmeans_dt_a
            for hname, (f, p_, r_, dt, desc) in hy_a.items():
                f1_ablate[hname] = f
            print("[ABLATION] " + " ".join(f"{k.upper()}={v:.4f}" for k, v in sorted(f1_ablate.items())))

        # Trả về DataFrame Spark để ghi CSV (chuyển ngược từ pandas sang Spark cho đồng nhất)
        return (df.sparkSession.createDataFrame(pdf),
                f1_topk, f1_contam, f1_ablate,
                precision_scores, recall_scores,
                runtimes, runtimes_ablate)
    except ImportError as e:
        # Thiếu pandas/pyod/sklearn (đúng tình trạng image Docker gốc): bỏ qua so sánh model nhưng
        # VẪN TRẢ bảng features Spark nguyên thủy để pipeline ghi CSV + baseline bình thường.
        print(f"[MODELS] Bỏ qua (thiếu thư viện: {e}). Muốn F1-Score: pip install pandas pyod scikit-learn rồi chạy lại.")
        return feats, {}, {}, {}, {}, {}, {}, {}


def write_single_csv(df, path):
    """Ghi DataFrame thành ĐÚNG 1 file CSV có header.

    - coalesce(1): gộp về 1 partition để ra 1 file duy nhất (tiện mở bằng Excel/Streamlit).
    - Chỉ dùng cho các bảng TÓM TẮT (theo ngày / theo host), tuyệt đối không dùng cho dữ liệu thô 11.8M dòng.
    """
    (df.coalesce(1).write.mode("overwrite").option("header", True).csv(path))
    print(f"[XUẤT] {path}")


def main():
    args = parse_args()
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
        # 8 model (5 đơn + 3 hybrid): F1 top-k công bằng + đường contamination kiểu cũ + ablation
        (host_models, f1_topk, f1_contam, f1_ablate,
         precision_scores, recall_scores, runtimes, runtimes_ablate) = compare_models(
             df, anomalies, ablate=not args.no_ablate)

        # ---- XUẤT ARTIFACTS: 3 file CSV tóm tắt ----
        write_single_csv(daily, os.path.join(args.output, "daily_traffic.csv"))
        write_single_csv(anomalies, os.path.join(args.output, "anomalies_zscore.csv"))
        write_single_csv(host_models, os.path.join(args.output, "host_features_ecod.csv"))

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
            "f1_ecod_vs_zscore": f1_topk.get("ecod"),        # Giữ key cũ để dashboard cũ vẫn đọc được
            # ---- 4 bộ kết quả mô hình (cùng 8 key: 5 đơn + 3 hybrid) ----
            "f1_scores": f1_topk,            # CHUẨN MỚI: cùng cắt top-k với nhãn giả -> so sánh công bằng
            "f1_scores_contamination": f1_contam,  # Bảng kiểu cũ: model đơn kẹp contamination=0.001 (~333 cờ)
            "f1_scores_ablate": f1_ablate,   # Ablation: bỏ feature total_requests (chính feature sinh nhãn)
            "precision_scores": precision_scores,  # Precision theo chuẩn top-k
            "recall_scores": recall_scores,        # Recall theo chuẩn top-k
            "eval_cutoff": "top-k",
            "eval_note": "f1_scores = top-k dùng chung tỉ lệ rate của nhãn giả Z-Score (công bằng cho cả 8 model); "
                         "f1_scores_contamination = đường cũ, model đơn để pyod cắt ở contamination bị kẹp 0.001 "
                         "nên gắn ~3x số cờ -> trần F1 chỉ ~0.51; f1_scores_ablate = bỏ feature total_requests "
                         "để đo label leakage.",
            "runtimes": runtimes,                        # Thời gian chạy (giây) từng model/fusion
            "runtimes_ablate": runtimes_ablate,          # Thời gian chạy lần ablation
            "total_requests": total, "n_hosts": n_hosts,     # Quy mô dữ liệu lịch sử
            "success_rate": success_rate,                    # Tỉ lệ response < 400 (KPI dashboard)
            "total_records": total,                           # Alias tương thích script Docker
            "p50_bytes": desc["p50"], "p90_bytes": desc["p90"], "p99_bytes": desc["p99"],
            "mu_requests": mu, "sigma_requests": sigma, "threshold_z": 3.0,
        }
        with open(baseline_path, "w", encoding="utf-8") as f:
            json.dump(baseline, f, indent=2, ensure_ascii=False)
        print(f"[XUẤT] {baseline_path}")
        print("[XONG] Pipeline hoàn tất.")
    finally:
        spark.stop()  # Luôn giải phóng Spark, tránh treo tiến trình Java


if __name__ == "__main__":
    main()
