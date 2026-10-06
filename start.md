# Chạy nhanh — Web Log Analytics (8 model: 5 đơn + 3 hybrid)

## 0. Yêu cầu
- Python 3.10 + Java 17 (`python --version`, `java -version`)
- Đứng từ thư mục `log_analytics_project/` khi chạy mọi lệnh dưới.

## 1. Local (đủ F1 8 model, khuyến nghị chạy đầu tiên)
```bash
pip install -r requirements.txt
spark-submit pipeline/spark_pipeline.py --input "data/*.log" --output data/processed
streamlit run app/app.py
```
- File log hiện nằm ở `data/*.log` (`data/raw/` đang trống), nên dùng glob trên.
  Chỉ batch 1 file: `spark-submit pipeline/spark_pipeline.py --input data/nasa_access.log`
- Chỉ dashboard (demo nếu chưa chạy batch): `streamlit run app/app.py`

## 2. Docker (dữ liệu lớn)
```bash
docker compose up -d
# mở http://localhost:8080, đủ 2 Worker ALIVE mới chạy tiếp
# Cài deps cho 8 model (image gốc thiếu pandas/pyod/sklearn -> F1=null nếu bỏ qua).
# Dùng -u root vì user spark mặc định không ghi được /home/spark (lỗi Permission denied).
docker exec -u root spark-master pip install pandas pyod scikit-learn
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --executor-memory 2G --total-executor-cores 4 \
  /pipeline/spark_pipeline.py --input "/data/*.log" --output /data/output
cp data/output/baseline_rules.json data/baseline_rules.json
streamlit run app/app.py
```

> Windows CMD: không dùng `\` xuống dòng (CMD hiểu `\` là file JAR -> lỗi
> `Failed to get main class ... work-dir/\`). Gộp spark-submit thành 1 dòng,
> chạy từng lệnh riêng (lệnh `docker exec` trong container, `copy` + `streamlit` ở máy local):
```cmd
docker exec -u root spark-master pip install pandas pyod scikit-learn
docker exec -it spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --executor-memory 2G --total-executor-cores 4 /pipeline/spark_pipeline.py --input "/data/*.log" --output /data/output
copy data\output\baseline_rules.json data\baseline_rules.json
streamlit run app/app.py
```

## 3. Kiểm tra chạy đúng
- Log batch phải in: `[ECOD]`, `[IFOREST]`, `[CBLOF]`, `[LOF]`, `[COPOD]`,
  `[HYBRID]`, `[HYBRID_KMEANS_LOF]`, `[HYBRID_IFOREST_COPOD]` kèm `F1=... | ...s`.
- `data/baseline_rules.json` có `f1_scores` đủ 8 key + `runtimes` (không `null`).
- Dashboard Tab 1 hiện bảng 8 model + highlight model F1 cao nhất.
- Spark UI local: `http://localhost:4040` khi job chạy.
