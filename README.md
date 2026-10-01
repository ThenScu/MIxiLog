# Ứng dụng các giải thuật thống kê trong xử lý & phân tích Web Access Logs

Hệ thống 2 tầng: **Tầng 1 (PySpark, offline)** tính toán thống kê lịch sử →
**Tầng 2 (Streamlit, online)** trực quan hoá + kiểm tra log realtime.

## Chạy dự án bằng 2 dòng lệnh

```bash
pip install -r requirements.txt
spark-submit pipeline/spark_pipeline.py && streamlit run app/app.py
```

> Chạy từng tầng riêng:
> - Chỉ batch: `spark-submit pipeline/spark_pipeline.py --input data/raw/access.log`
> - Chỉ dashboard (dùng dữ liệu demo nếu chưa chạy batch): `streamlit run app/app.py`

## Chuẩn bị dữ liệu

Bỏ file log thô vào `data/raw/` (ví dụ `data/raw/access.log`).
Pipeline hỗ trợ cùng lúc 2 định dạng NASA Common Log và E-commerce Combined Log,
đọc được cả file đơn, thư mục và glob:

```bash
spark-submit pipeline/spark_pipeline.py --input "data/raw/access.log (1)/access.log"
spark-submit pipeline/spark_pipeline.py --input "data/raw"   # đọc mọi file trong thư mục
```

## Chạy trên cụm Docker (khuyến nghị cho dữ liệu lớn)

```bash
docker compose up -d
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --executor-memory 2G --total-executor-cores 4 \
  /pipeline/spark_pipeline.py --input /data/access.log --output /data/output
```

> - Kiểm tra cụm: mở `http://localhost:8080`, đủ 2 Worker `ALIVE` mới bắn job.
> - File log trong container nằm ở `/data/` (mount từ `./data/` cục bộ — copy `access.log` vào đó trước).
> - Sau khi xong, copy artifacts về chỗ dashboard đọc:
>   `cp data/output/baseline_rules.json data/baseline_rules.json` (CSV thì app đọc trực tiếp từ `data/output/*` hoặc `data/processed/*`).
> - ECOD chạy trên image gốc sẽ tự skip (thiếu pyod) và pipeline vẫn xuất đủ CSV; muốn F1 thì `docker exec spark-master pip install pyod scikit-learn` rồi chạy lại.

## Yêu cầu môi trường

- Python **3.10** (khuyến nghị cho `pyspark==3.5.1`) và Java **17**.
- Kiểm tra: `python --version`, `java -version`, xem Spark UI tại `localhost:4040` khi pipeline chạy.

## Kết quả sau khi chạy pipeline

- `data/processed/daily_traffic.csv` — requests theo ngày + Moving Average 3 ngày
- `data/processed/anomalies_zscore.csv` — các host có Z-Score > 3
- `data/processed/host_features_ecod.csv` — đặc trưng đa biến + nhãn ECOD
- `data/baseline_rules.json` — ngưỡng chuẩn (mu, sigma, P99) cho dashboard dùng lại
