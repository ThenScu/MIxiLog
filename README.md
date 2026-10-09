# Phân tích Web Access Logs — Spark + HYBRID (IForest + COPOD)

Hệ thống 2 tầng: **Tầng 1 (PySpark, offline)** tính thống kê lịch sử và huấn luyện
mô hình cốt lõi → **Tầng 2 (Streamlit, online)** trực quan hoá + quét log realtime
bằng ngưỡng học được.

## Mô hình cốt lõi duy nhất: HYBRID (IForest + COPOD)

- **Isolation Forest**: cô lập điểm dị biệt trên không gian đặc trưng đa chiều.
- **COPOD**: đo độ lệch phân phối đuôi bằng copula thực nghiệm (lý thuyết Copula thống kê).
- **Fusion**: chuẩn hoá 2 điểm số về [0,1] rồi lấy trung bình, cắt theo ngưỡng
  top-rate từ nhãn giả Z-Score. Kết quả thực nghiệm: **F1 = 0.6348**, runtime **0.216s**
  trên 333k host (chi tiết so sánh xem phụ lục `BAO_CAO_THUC_NGHIEM.md`).
- 4 đặc trưng/host: `total_requests`, `error_rate`, `unique_endpoints`, `avg_bytes`
  (chuẩn hoá StandardScaler).

## Chạy dự án

```bash
pip install -r requirements.txt
spark-submit pipeline/spark_pipeline.py --input "data/*.log" --output data/processed
streamlit run app/app.py
```

## Chạy trên cụm Docker (khuyến nghị cho dữ liệu lớn)

```bash
docker compose up -d
# mở http://localhost:8080, đủ 2 Worker ALIVE mới chạy tiếp
docker exec -u root spark-master pip install pandas pyod scikit-learn
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --executor-memory 2G --total-executor-cores 4 \
  /pipeline/spark_pipeline.py --input /data/training_2020.log --output /data/output
copy data\output\baseline_rules.json data\baseline_rules.json
streamlit run app/app.py
```

> - File log trong container nằm ở `/data/` (mount từ `./data/` cục bộ).
> - Chạy file lớn (~GB) thì truyền `--input` tường minh tới đúng file,
>   không dùng glob `/data/*.log` (glob gộp cả file demo).
> - Image gốc thiếu `pandas/pyod/scikit-learn` nên core model sẽ tự skip
>   (log `[MODELS] Bỏ qua...`) — cài trước rồi bắn lại job.

## Yêu cầu môi trường

- Python **3.10** (khuyến nghị cho `pyspark==3.5.1`) và Java **17**.
- Kiểm tra: `python --version`, `java -version`, Spark UI tại `localhost:4040` khi job chạy.

## Kết quả sau khi chạy pipeline

- `data/processed/daily_traffic.csv` — requests theo ngày + Moving Average 3 ngày
- `data/processed/anomalies_zscore.csv` — các host có Z-Score > 3
- `data/processed/host_features_hybrid.csv` — đặc trưng đa biến + `true_label` + `hybrid_label`
- `data/baseline_rules.json` — ngưỡng chuẩn (mu, sigma, P99) + khối `core_model`
  (tên, F1, runtime) + `total_runtime_s`/`total_runtime_hms` cho dashboard dùng lại

## Dashboard (2 tab)

- **Tab 1 "Báo cáo Lịch sử"**: 4 KPI + biểu đồ MA3 lọc theo kỳ + P50/P90/P99 +
  bảng host bất thường/bình thường + thẻ mô hình cốt lõi + tổng giờ chạy Spark.
- **Tab 2 "Kiểm tra Trực tiếp"**: upload file / demo 1 chạm / test 1 dòng,
  quét bằng 3 rule kế thừa từ core model (Z-Score / P99 / Scanner).
