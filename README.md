# Ứng dụng các giải thuật thống kê trong xử lý & phân tích Web Access Logs

Hệ thống 2 tầng:
- **Tầng 1 (PySpark, offline)** — đọc 11,9 triệu log (3,5GB) trên cụm phân tán, sinh thống kê lịch sử + chạy 8 mô hình phát hiện bất thường.
- **Tầng 2 (Streamlit, online)** — dashboard báo cáo + kiểm tra log realtime (upload / demo).

> Toàn bộ số liệu của lần chạy mới nhất nằm trong `data/baseline_rules.json`
> và đang được dashboard đọc trực tiếp — không cần chạy lại pipeline để xem báo cáo.

## Cấu trúc repo

```
pipeline/spark_pipeline.py   # Tầng 1: ETL + thống kê + 8 mô hình (spark-submit)
app/app.py                   # Tầng 2: dashboard Streamlit (2 tab)
app/detector.py              # Quét log 1 file kiểu realtime (dùng chung ngưỡng baseline)
app/demo_log_gen.py          # Sinh/giải nén file demo vào data/demo/
docker-compose.yml           # Cụm Spark: 1 master + 2 worker
data/NASA.log, E_Commerce.log# 2 bộ log thô (gitignore, tự copy vào)
data/baseline_rules.json     # Ngưỡng + kết quả 8 model (dashboard đọc file này)
data/demo/                   # File demo (gitignore, tự sinh khi bấm nút)
data/output|processed/       # CSV do Spark xuất (gitignore)
BAO_CAO_THUC_NGHIEM.md       # Số liệu, slide, biện luận thuyết trình
start.md                     # Quickstart rút gọn
```

## 0. Yêu cầu

| Đường chạy | Cần gì |
|---|---|
| **Docker (khuyến nghị, không cần Java)** | Docker Desktop + Python 3.10–3.11 cho `streamlit` |
| Local | Python **3.11** (khuyến nghị, pyspark 3.5.1 chưa hỗ trợ 3.12+ ổn định) + **Java 17** |

```bash
python --version && java -version     # kiểm tra local
pip install -r requirements.txt
```

> `streamlit`/`python -m streamlit` đều được; nếu gõ `streamlit` không thấy lệnh thì dùng `python -m streamlit run app/app.py`.

## 1. Chạy dashboard (xem báo cáo ngay)

```bash
streamlit run app/app.py
```

- Chưa chạy batch vẫn mở được (dashboard tự cảnh báo `st.error` + chạy số liệu demo khi thiếu CSV thật).
- Đã chạy xong batch mà dữ liệu chưa cập nhật → bấm nút **"Tải lại dữ liệu (xóa cache)"** ở sidebar
  (4 bảng CSV + baseline đang cache `ttl=300s`).

Dashboard gồm 2 tab:
- **Tab 1 "Báo cáo Lịch sử"**: 4 thẻ KPI → biểu đồ lưu lượng theo ngày + MA3 → phân vị P50/P90/P99 →
  bảng host Z > 3 → bảng đặc trưng đa biến (4 feature + `true_label` + nhãn 8 model) →
  bảng & biểu đồ F1 8 mô hình kèm badge `🏆 Best Model` → radio chọn kỳ dữ liệu và **nguồn ngưỡng Z**
  (`Baseline lịch sử` / `Tính từ chính file này`).
- **Tab 2 "Kiểm tra Phân tích Trực tiếp"**: 2 nút demo (nhỏ/LỚN) hoặc upload file log → bảng host vi phạm
  + bảng host sạch + test 1 dòng.

## 2. Chạy pipeline

### 2a. Trên Docker (đã dùng cho lần chạy 3,3GB — khuyến nghị)

```bash
docker compose up -d
# mở http://localhost:8081  → phải thấy 2 Worker ALIVE (port host đổi 8081 vì 8080 bị dịch vụ khác chiếm)
docker exec spark-master pip install pandas pyod scikit-learn
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --executor-memory 2G --total-executor-cores 4 \
  /pipeline/spark_pipeline.py --input "/data/*.log" --output /data/output
copy data\output\baseline_rules.json data\baseline_rules.json   # PowerShell/CMD ở máy local
streamlit run app/app.py
```

> **2 lưu ý đã gặp thực tế:**
> - **Không** thêm `-u root` vào lệnh `spark-submit`. User `spark` chạy job, `root` tạo thư mục output
>   → executor báo `Mkdirs failed to create file:/data/smoke_out/...`. Chỉ dùng `-u root` cho lệnh `pip install`.
> - File demo phải nằm trong `data/demo/` (không phải `data/`) để glob `/data/*.log` không nuốt nhầm
>   503.557 dòng demo vào số liệu thống kê.

### 2b. Local (cần Java 17)

```bash
spark-submit pipeline/spark_pipeline.py --input "data/*.log" --output data/processed
streamlit run app/app.py
```

- Glob `data/*.log` đọc 2 file thật: `data/NASA.log` (161MB) + `data/E_Commerce.log` (3,3GB).
- Chỉ chạy 1 file: `spark-submit pipeline/spark_pipeline.py --input data/NASA.log`
- Dashboard tự quét **cả** `data/processed/` (local) và `data/output/` (Docker), luôn lấy bản **mới nhất theo mtime**.
- Local mode ghi `data/baseline_rules.json` ở gốc; Docker mode ghi cùng 3 CSV trong `data/output/` → phải `copy` về `data/`.

### Các option của `spark_pipeline.py`

| Option | Mặc định | Ý nghĩa |
|---|---|---|
| `--input` | `data/raw/access.log` (env `INPUT_PATH`) | File, thư mục **hoặc glob** (`"data/*.log"`) |
| `--output` | `data/processed` (env `OUTPUT_DIR`) | Nơi ghi 3 file CSV |
| `--baseline` | tự suy từ `--output` (env `BASELINE_PATH`) | Ghi `baseline_rules.json` ở đâu; bỏ trống → local về `data/`, Docker về `data/output/` |
| `--master` | để trống (env `SPARK_MASTER`) | Chỉ truyền khi muốn ép `local[*]`; **không hardcode trong code** để tôn trọng `--master` của `spark-submit` |
| `--no-ablate` | tắt | Bỏ lượt chạy ablation (tiết kiệm ~18s); bật lại thì JSON thiếu `f1_scores_ablate` |

## 3. Kết quả đầu ra

| File | Nội dung |
|---|---|
| `data/processed/daily_traffic.csv` (hoặc `data/output/`) | requests/ngày + Moving Average 3 ngày |
| `data/processed/anomalies_zscore.csv` | các host có Z-Score > 3 (115 host) |
| `data/processed/host_features_ecod.csv` | 333.498 host × 4 đặc trưng + `true_label` + nhãn 8 mô hình |
| `data/baseline_rules.json` | ngưỡng mu/sigma/P99 + `f1_scores` (top-k), `f1_scores_contamination`, `f1_scores_ablate`, `precision_scores`, `recall_scores`, `runtimes`, `runtimes_ablate`, `eval_cutoff`, `eval_note` |

### Kết quả chính (lần chạy 3,3GB, chuẩn top-k công bằng)

Cả 8 mô hình cùng cắt **top-115 điểm cao nhất** = đúng bằng 115 host thật →
$Precision = Recall = F_1$ (hệ quả của top-k, không phải lỗi hiển thị).

| Hạng | Mô hình | F1 (top-k) | F1 (bỏ `total_requests`) | F1 (contamination kiểu cũ) | Runtime |
|:---:|---|:---:|:---:|:---:|:---:|
| 🥇 | ECOD | **0,6957** | 0,4435 | 0,4944 | 0,554s |
| 🥇 | COPOD | **0,6957** | **0,4522** | 0,4900 | 0,288s |
| 🥉 | HYBRID (IForest + COPOD) | 0,6348 | 0,3826 | 0,6348 | 0,136s |
| 4 | HYBRID (KMeans + IForest) | 0,5913 | 0,3154 | 0,5913 | 0,233s |
| 5 | Isolation Forest | 0,4261 | 0,2522 | 0,4719 | 1,571s |
| 6 | HYBRID (KMeans + LOF) | 0,4087 | 0,3565 | 0,4087 | 0,213s |
| 7 | CBLOF | 0,1826 | 0,1645 | 0,1393 | 3,732s |
| 8 | LOF | 0,0000 | 0,0000 | 0,0000 | 15,090s |

- **Cột `contamination kiểu cũ`**: đường từng dùng (5 mô hình đơn bị kẹp `contamination = 0.001`
  → gắn ≈334 cờ, gấp 3 lần 115 host thật → trần F1 ≈ 0,5122). Giữ lại để đối chiếu; bảng cũ trong
  báo cáo tái lập **100%**.
- **Cột `bỏ total_requests`**: bước ablation — feature này chính là thứ sinh nhãn giả Z-Score,
  bỏ ra để đo mức **label leakage**.

## 4. Demo (Tab 2 dashboard)

Hai file demo (đã gitignore, dashboard tự sinh/giải nén khi bấm nút, hoặc chạy tay `python app/demo_log_gen.py`):

| File | Quy mô | Nội dung |
|---|---|---|
| `data/demo/demo_attack.log` | 3.507 dòng | Flood (Z=3,38) + Scanner (81% lỗi 404) + Leech (5.000.000 bytes) + 10 host sạch |
| `data/demo/demo_attack_big.log` | 500.050 dòng (~45MB) | Cùng 3 kịch bản phóng to, test sức chịu đường upload (350.000 req / 100.000 endpoint / 50×5MB) |

Cách demo: mở Tab 2 → bấm nút demo (hoặc upload file) → hiện bảng host vi phạm + bảng host sạch;
test nhanh 1 dòng bằng textbox bên dưới.

> **Hai tầng dùng chung 1 regex** (`pipeline/spark_pipeline.py` ↔ `app/detector.py`): pattern chịu-bẩn
> (request thiếu method/resource/protocol vẫn khớp). Trước đây detector bắt buộc đủ 3 phần → bỏ lặng lẽ
> 2.603 dòng NASA mà Spark vẫn đọc được; sau khi sửa, 2 tầng parse trùng khớp tuyệt đối và các dòng bị loại
> được báo qua cột `n_dropped` của summary.
> Detector trả thêm cột `z_hist` (ngưỡng từ baseline) và `z_local` (tính từ chính file đang quét)
> để đối chiếu khi upload file có phân phối khác.

## 5. Tài nguyên & thời gian tham khảo (lần chạy 3,3GB thực tế)

| Hạng mục | Số đo thực tế |
|---|---|
| Dữ liệu đầu vào | 3,5GB / 11.933.998 dòng hợp lệ (`NASA.log` 161MB + `E_Commerce.log` 3,3GB) |
| Cụm Docker | 1 master + 2 worker × (2 core / 2GB) → Docker Desktop cần **~6GB RAM** để trống |
| Dĩa cần trống | ~8GB (3,5GB log + CSV output + file demo 45MB) |
| Thời gian pipeline | **Vài phút**, phần lớn là đọc 3,5GB I/O; khối 8 model trên driver **~41s** (bộ chính 24s + ablation 18s) |
| Dashboard | Mở < 5s (đã cache `ttl=300s`, bấm nút xóa cache nếu vừa chạy lại pipeline) |

> Vì sao nhanh vậy trong khi thầy nói "Spark chạy vài tiếng"? Chi phí khởi động job Spark
> (JVM, DAG, schedule) là hằng số ~10–30s, phần còn lại **tỉ lệ tuyến tính với số byte**.
> 3,5GB chia 4 core đọc local SSD thì chỉ vài chục giây; "vài tiếng" là mức **hàng trăm GB → TB**
> hoặc bài toán có nhiều shuffle/join trung gian. Xem `BAO_CAO_THUC_NGHIEM.md` §1.1 khi bị hỏi.

## 6. Chi tiết thuyết trình

Xem `BAO_CAO_THUC_NGHIEM.md` — bảng số liệu đầy đủ, slide bullet, biện luận Word, kịch bản demo và
phụ lục khái niệm trả lời GV. `start.md` là bản quickstart rút gọn.
