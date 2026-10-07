# Chạy nhanh — Web Log Analytics (core model duy nhất: HYBRID IForest+COPOD)

## 0. Yêu cầu
- Python 3.10 + Java 17 (`python --version`, `java -version`)
- Đứng từ thư mục `log_analytics_project/` khi chạy mọi lệnh dưới.

## 1. Local (khuyến nghị chạy đầu tiên)
```bash
pip install -r requirements.txt
spark-submit pipeline/spark_pipeline.py --input "data/*.log" --output data/processed
streamlit run app/app.py
```
- File log hiện nằm ở `data/*.log` (`data/raw/` đang trống), nên dùng glob trên.
  Lưu ý: `data/` giờ còn `training_2020.log` (1,8GB) + file demo — glob sẽ gộp
  tất cả. Muốn chạy riêng file nào thì truyền tường minh, vd training:
  `spark-submit pipeline/spark_pipeline.py --input data/training_2020.log --output data/output_training`.
  Chỉ batch 1 file: `spark-submit pipeline/spark_pipeline.py --input data/nasa_access.log`
- Chỉ dashboard (demo nếu chưa chạy batch): `streamlit run app/app.py`

## 2. Docker (dữ liệu lớn)
```bash
docker compose up -d
# mở http://localhost:8080, đủ 2 Worker ALIVE mới chạy tiếp
# Cài deps cho core model (image gốc thiếu pandas/pyod/sklearn -> model skip nếu bỏ qua).
# Dùng -u root vì user spark mặc định không ghi được /home/spark (lỗi Permission denied).
docker exec -u root spark-master pip install pandas pyod scikit-learn
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --executor-memory 2G --total-executor-cores 4 \
  /pipeline/spark_pipeline.py --input "/data/*.log" --output /data/output
cp data/output/baseline_rules.json data/baseline_rules.json
streamlit run app/app.py
```

> File `data/training_2020.log` (1,8GB, mốc Jan/2020, sinh bởi
> `scripts/gen_training_2020.py`) phải chạy RIÊNG bằng `--input` tường minh,
> KHÔNG dùng glob `/data/*.log` (glob sẽ gộp cả demo + training):
> `... /pipeline/spark_pipeline.py --input /data/training_2020.log --output /data/output_training`
> rồi `copy data\output_training\baseline_rules.json data\baseline_rules.json`
> nếu muốn dashboard hiện số 2020.

> Windows CMD: không dùng `\` xuống dòng (CMD hiểu `\` là file JAR -> lỗi
> `Failed to get main class ... work-dir/\`). Gộp spark-submit thành 1 dòng,
> chạy từng lệnh riêng (lệnh `docker exec` trong container, `copy` + `streamlit` ở máy local):
```cmd
python -m pip install -r requirements.txt
docker exec -u root spark-master pip install pandas pyod scikit-learn
docker exec -it spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --executor-memory 2G --total-executor-cores 4 /pipeline/spark_pipeline.py --input "/data/*.log" --output /data/output
copy data\output\baseline_rules.json data\baseline_rules.json
streamlit run app/app.py
```
```cmd
docker exec -it spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --executor-memory 2G --total-executor-cores 4 /pipeline/spark_pipeline.py --input /data/training_2020.log --output /data/output_training
copy data\output_training\baseline_rules.json data\baseline_rules.json
```

## 3. Kiểm tra chạy đúng
- Log batch in đúng 1 dòng model: `[HYBRID_IFOREST_COPOD]` kèm `F1=... | ...s`,
  rồi `[TỔNG] Thời gian chạy pipeline: ...`.
- `data/baseline_rules.json` có khối `core_model` (name/f1/runtime_s) + `total_runtime_s`.
- Dashboard Tab 1 hiện thẻ "Mô hình Phát hiện Cốt lõi" thay vì bảng so sánh.
- Spark UI local: `http://localhost:4040` khi job chạy.
