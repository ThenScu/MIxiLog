# Chạy nhanh — Web Log Analytics (8 model: 5 đơn + 3 hybrid)

Bản đầy đủ → `README.md`; số liệu & slide → `BAO_CAO_THUC_NGHIEM.md`.

## 0. Yêu cầu
- Dashboard: Python 3.10–3.11 (`pip install -r requirements.txt`).
- Pipeline local: thêm **Java 17**. Không có Java → dùng Docker (mục 2).
- Đứng từ thư mục gốc repo khi chạy mọi lệnh dưới.

## 1. Xem báo cáo ngay (không cần chạy Spark)
```bash
streamlit run app/app.py
```
- Dashboard đọc sẵn `data/baseline_rules.json` + CSV của lần chạy 3,3GB → mở là có số liệu.
- Thiếu CSV thật → hiện cảnh báo `st.error` và chạy dữ liệu demo (Tab 1 vẫn mở được).
- Mới chạy lại pipeline mà chưa thấy đổi → bấm **"Tải lại dữ liệu (xóa cache)"** ở sidebar.

## 2. Docker (dữ liệu 3,3GB — đường đã chạy thành công)
```bash
docker compose up -d
# mở http://localhost:8081 (port host đổi từ 8080) → phải thấy 2 Worker ALIVE
docker exec spark-master pip install pandas pyod scikit-learn
docker exec -it spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --executor-memory 2G --total-executor-cores 4 /pipeline/spark_pipeline.py --input "/data/*.log" --output /data/output
copy data\output\baseline_rules.json data\baseline_rules.json
streamlit run app/app.py
```

> - **Không** dùng `-u root` cho `spark-submit` (user `spark` ghi không được thư mục root tạo ra
>   → `Mkdirs failed to create file:/data/...`). `-u root` chỉ cho lệnh `pip install`.
> - File demo nằm ở `data/demo/` để glob `/data/*.log` không nuốt nhầm demo vào thống kê.

## 3. Local (cần Java 17)
```bash
spark-submit pipeline/spark_pipeline.py --input "data/*.log" --output data/processed
streamlit run app/app.py
```
- `data/*.log` = `data/NASA.log` (161MB) + `data/E_Commerce.log` (3,3GB). Chỉ 1 file: `--input data/NASA.log`
- Local ghi CSV vào `data/processed/` (baseline về `data/baseline_rules.json`); Docker ghi `data/output/`.
  Dashboard tự quét **cả 2 chỗ** và lấy bản mới nhất theo mtime.
- Windows CMD: gộp `docker exec ... spark-submit` thành 1 dòng (CMD hiểu `\` là JAR), chạy từng lệnh riêng.

## 4. Kiểm tra chạy đúng
- Log batch in đủ: `[ECOD]`, `[IFOREST]`, `[CBLOF]`, `[LOF]`, `[COPOD]`,
  `[HYBRID]`, `[HYBRID_KMEANS_LOF]`, `[HYBRID_IFOREST_COPOD]` kèm `F1=... | ...s`,
  cộng lượt chạy ablation (chạy lại với `--no-ablate` thì bỏ bước này).
- `data/baseline_rules.json` có `f1_scores` + `f1_scores_contamination` + `f1_scores_ablate`
  đủ 8 key, `runtimes`/`runtimes_ablate`, `eval_cutoff` (top-k) — không `null`.
- Dashboard Tab 1: bảng 8 dòng × 8 cột (F1 top-k, P, R, F1 ablation, F1 kiểu cũ, runtime, xếp hạng)
  + badge `🏆 Best Model` (lần chạy mới nhất: **ECOD 0,6957**).
- Tab 2: bấm nút demo → bảng 3 host vi phạm + 10 host sạch, không lỗi.
- Spark UI local: `http://localhost:4040` khi job chạy; Docker Master UI: `http://localhost:8081`.

## 5. Demo file (Tab 2)
```bash
python app/demo_log_gen.py     # sinh data/demo/demo_attack.log (3.507 dòng) + giải nén file LỚN 500.050 dòng
```
Thường dashboard tự làm khi bấm nút; chạy tay khi muốn test riêng detector.
