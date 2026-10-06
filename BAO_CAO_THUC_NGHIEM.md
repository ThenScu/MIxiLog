# Báo cáo thực nghiệm — Đánh giá các giải thuật thống kê & Mô hình phát hiện bất thường Web Access Log

## 1. Số liệu thực nghiệm & Hạ tầng tính toán

### 1.1. Hạ tầng phân tán Apache Spark (ETL & Feature Extraction)
- **Kiến trúc cụm:** Docker Standalone Cluster (1 Spark Master + 2 Spark Workers, mỗi Worker cấp phát 2 Cores & 2GB RAM).
- **Quy mô xử lý:** **11.933.998 bản ghi log** (log thô ~3,5GB: `ecommerce_access.log` 3,3GB + `nasa_access.log` 161MB).
- **Thời gian chạy:** job hoàn tất trong vài phút trên cụm (đo từ log console, mốc `[ĐỌC]` tới `[XONG]`); riêng khối 8 model trên driver tốn ~20 giây (cộng các `runtimes` trong `baseline_rules.json`). Khi thuyết trình, thay "vài phút" bằng con số chính xác đọc từ log lần chạy của mình.
- **Thiết kế chống tràn bộ nhớ:** toàn bộ phép nặng (parse regex, groupBy theo ngày/host) chạy phân tán trên Spark; chỉ bảng host tóm tắt (~333k dòng) được `toPandas()` về driver chạy pyod — không bao giờ collect 11,9M dòng thô về driver.

### 1.2. Thống kê tham số Baseline toàn cục
| Chỉ số | Giá trị | Ý nghĩa thực tế |
|---|---|---|
| Tổng requests hợp lệ | 11.933.998 | Tập mẫu sau tiền xử lý |
| Tổng số Host duy nhất | 333.498 | Dữ liệu được nén đặc trưng gấp ~35 lần |
| Kỳ vọng $\mu$ (TB request/host) | 35,78 | Mức lưu lượng trung bình của một máy khách |
| Độ lệch chuẩn $\sigma$ | 877,52 | Độ phân tán cực lớn (biến động lưu lượng mạnh) |
| Ngưỡng Z-Score ($Z > 3$) | 115 host | Nhãn giả định dị biệt ($~0,03\%$ tổng host) |
| Phân vị dung lượng ($P_{50} / P_{90} / P_{99}$) | 4.077 / 34.449 / 3.421.948 bytes | Phân phối lệch phải cực đoan ($P_{50} \ll P_{99}$) |
| Tỷ lệ phản hồi thành công (2xx/3xx) | 98,43% | Tỷ lệ vận hành bình thường của máy chủ |

> Lưu ý nhất quán số liệu: dashboard Tab 1 đếm KPI "IP bất thường" từ file `anomalies_zscore.csv` của **lần chạy mới nhất**
> (115 dòng dữ liệu). Trong repo từng tồn tại một bản artifacts cũ (414 dòng) của lần chạy khác phạm vi dữ liệu —
> code dashboard đã được sửa để luôn ưu tiên bản mới nhất theo mtime (`app.py:_read_spark_csv`), nên toàn bài
> dùng thống nhất **115 host (~0,03%)**.

---

## 2. Bảng xếp hạng 8 Mô hình Đa biến (F1-Score & Runtime Benchmark)

- **Vector đặc trưng (4 chiều chuẩn hóa StandardScaler):**
  1. `total_requests`: Khối lượng truy vấn tổng thể.
  2. `error_rate`: Tỷ lệ mã phản hồi lỗi HTTP ($4\text{xx}, 5\text{xx}$).
  3. `unique_endpoints`: Mức độ phân tán tài nguyên duyệt (phát hiện hành vi rà quét).
  4. `avg_bytes`: Dung lượng truyền tải trung bình trên mỗi request.
- **Cơ chế Fusion:** Chuẩn hóa điểm dị biệt Min-Max và tính điểm trung bình trực giao:
  $$S_{\text{hybrid}} = \frac{1}{2} \left( \tilde{S}_{\text{Model}_1} + \tilde{S}_{\text{Model}_2} \right)$$
- **Contamination cho pyod:** tỉ lệ bất thường quan sát từ nhãn giả Z-Score, kẹp `[0.001, 0.4]`
  (115/333.498 ≈ 0,03% → kẹp lên 0,001 để pyod không suy biến).
- **Runtime:** thời gian `fit` + fusion đo trên driver (khối host 333k dòng), **không** phải thời gian suy luận realtime.

| Hạng | Giải thuật / Mô hình | Nhóm giải thuật | F1-Score | Runtime (s) | Đánh giá & Nhận xét |
|:---:|---|---|:---:|:---:|---|
| 🥇 | **HYBRID (IForest + COPOD)** | **Cây cô lập + Thống kê Copula** | **0,6348** | **0,216** | **Tối ưu nhất: F1 cao nhất, fit nhanh nhất nhóm.** |
| 🥈 | HYBRID (KMeans + IForest) | Phân cụm + Cây cô lập | 0,5913 | 0,290 | Baseline lai cũ, ổn định nhưng kém bao quát |
| 🥉 | ECOD | Thống kê phi tham số (Empirical CDF) | 0,4944 | 0,557 | Mô hình đơn lẻ đạt độ chính xác cao nhất |
| 4 | COPOD | Thống kê phi tham số (Copula) | 0,4900 | 0,297 | Kế nhiệm ECOD, parameter-free |
| 5 | Isolation Forest | Phân hoạch ngẫu nhiên | 0,4719 | 1,789 | Tốt ở dị biệt toàn cục, yếu ở cụm dày đặc |
| 6 | HYBRID (KMeans + LOF) | Phân cụm + Mật độ cục bộ | 0,4087 | 0,227 | Cải thiện so với LOF đơn nhưng chưa tối ưu |
| 7 | CBLOF | Mật độ dựa trên cụm | 0,1393 | 3,002 | Sai số lớn do giả định hình thái cụm |
| 8 | LOF (Local Outlier Factor) | Mật độ lân cận ($k=20$) | 0,0000 | 11,345 | Thất bại: Chậm nhất, không hợp với dữ liệu thưa |

---

## 3. Nội dung trình bày Slide Thuyết trình (Bản A - Dạng Bullet Points)

* **Phương pháp luận & Dữ liệu:**
  * Thực nghiệm trên **333.498 host** (trích xuất từ 11,9 triệu logs trên cụm Apache Spark).
  * Ứng dụng nhãn chuẩn giả định thống kê ($Z\text{-Score} > 3$, 115 host ≈ 0,03%) để đánh giá độ đồng thuận của 8 mô hình đa biến.
* **Kết quả đối sánh nổi bật:**
  * **Mô hình vượt trội:** **HYBRID (IForest + COPOD)** đạt **F1 = 0,6348**, vượt baseline cũ ($0,5913$) và toàn bộ các mô hình đơn lẻ.
  * **Hiệu năng thực thi:** Đạt thời gian fit nhanh nhất nhóm (**0,216 giây** trên 333k host).
* **Kết luận khoa học:**
  * Phép kết hợp trực giao giữa **Cô lập không gian (IForest)** và **Mô hình hóa xác suất đuôi Copula (COPOD)** giúp triệt tiêu tương quan sai số, tối ưu hóa phát hiện bất thường.
  * Thuật toán mật độ cục bộ (LOF) hoàn toàn không phù hợp với không gian log web quy mô lớn và tỷ lệ ô nhiễm cực thấp ($\sim 0,03\%$).

---

## 4. Biện luận Thực nghiệm Chuyên sâu (Bản B - Cho Thuyết minh Word)

> Trong các tập dữ liệu nhật ký máy chủ web thực tế, việc thiếu hụt nhãn tấn công được kiểm định là một rào cản lớn đối với việc đánh giá thuật toán. Do đó, nghiên cứu thiết lập nhãn chuẩn giả định (Pseudo-Ground Truth) dựa trên phân phối thống kê $Z$-Score theo từng Host ($\mu = 35,78$; $\sigma = 877,52$; ngưỡng $Z > 3$ xác định 115 host dị biệt trên tổng số 333.498 host) nhằm định lượng độ nhất quán và chất lượng phát hiện của các phương pháp đa biến qua chỉ số $F_1$-Score.
>
> Thực nghiệm trên không gian 4 đặc trưng chuẩn hóa (`total_requests`, `error_rate`, `unique_endpoints`, `avg_bytes`) ghi nhận kết quả: các mô hình đơn lẻ đạt hiệu năng trung bình (ECOD: 0,4944; COPOD: 0,4900; IForest: 0,4719; CBLOF: 0,1393 và LOF: 0,0000). Khi áp dụng kỹ thuật kết hợp theo hàm trung bình Min-Max, mô hình **HYBRID (IForest + COPOD)** thiết lập hiệu năng cao nhất toàn diện với **$F_1 = 0,6348$**.
>
> Sự vượt trội của HYBRID (IForest + COPOD) xuất phát từ bản chất trực giao của hai giải thuật: Isolation Forest cô lập hiệu quả các điểm dữ liệu dị biệt trên không gian hình học đa chiều, trong khi COPOD đo lường độ lệch phân phối tích lũy thông qua hàm Copula phi tham số mà không phụ thuộc vào giả định phân phối chuẩn. Sự kết hợp này giảm thiểu tối đa báo động giả (False Positives), đồng thời duy trì thời gian fit tối ưu ở mức **0,216 giây** trên 333k host. Ngược lại, việc LOF mất tới 11,345 giây nhưng chỉ đạt $F_1 = 0$ là minh chứng thực nghiệm rõ ràng cho thấy giả định mật độ lân cận cục bộ ($k=20$) bị vô hiệu hóa khi đối mặt với dữ liệu thưa và tỷ lệ dị biệt cực vi mô trong các hệ thống nhật ký máy chủ.

---

## 5. Kịch bản Kiểm thử & Demo Trực tiếp

### 5a. File demo nhanh (`data/demo_attack.log` — 3.507 dòng)

- **Bộ quy tắc kiểm định:**
  1. **Lưu lượng:** $Z > 3.0$ (tương đương $\ge 2.669$ requests/host).
  2. **Tài nguyên:** Bytes response $> P_{99}$ ($3.421.948$ bytes).
  3. **Rà quét:** Tỷ lệ mã lỗi HTTP $\ge 50\%$.

| # | Kịch bản mô phỏng | Host nhận diện | Hành vi thực nghiệm | Kết quả phân tích & Cảnh báo |
|:---:|---|---|---|---|
| 1 | **HTTP Flood / DoS** | `attacker-flood.bot` | Gửi liên tiếp 3.000 requests | **Cảnh báo Traffic cao** ($Z = 3,38 > 3,0$) |
| 2 | **Web Vulnerability Scan** | `scanner-99.bot` | 300 requests, 81% lỗi 404 trên 250 URI `/admin*` | **Cảnh báo Scanner** (`error_rate` = 81% > 50%) |
| 3 | **Data Leeching / Exfiltration** | `leech-big.bot` | 5 requests tải file nhạy cảm $5.000.000$ bytes | **Cảnh báo Tài nguyên lớn** ($\text{Bytes} > P_{99}$) |
| — | **Người dùng hợp lệ (Baseline)** | `user-00..09.home.vn` | 10 hosts duyệt web bình thường (kèm mã 304, bytes `-`) | **Hợp lệ** (Không có cảnh báo giả - FPR = 0%) |

### 5b. File demo LỚN (`data/demo_attack_big.log` — 500.050 dòng, ~45MB)

Cùng 3 kịch bản nhưng phóng to để test sức chịu của **đường upload web** (Tab 2):

| # | Kịch bản | Host | Quy mô | Rule bị dính (đã verify) |
|---|---|---|---|---|
| 1 | Flood / DDoS | `attacker-flood.bot` | 350.000 req (Z ≈ 398,81) | Traffic cao (Z=398.81 > 3.0) |
| 2 | Rà quét lỗ hổng | `scanner-99.bot` | 100.000 req, ~80% lỗi 404, ~2.000 endpoint lạ (Z ≈ 113,92) | Traffic cao + Nghi vấn scanner (2 flags) |
| 3 | Leech tài nguyên | `leech-big.bot` | 50 req × 5.000.000 bytes | Tài nguyên lớn (max_bytes=5000000 > P99=3421948) |
| — | Nền bình thường | `user-000..199.home.vn` | 200 host × 250 req | Không flag |

Kết quả verify bằng đúng `detector.check_file()`: đọc file 0,2s + quét 0,7s → **3 host vi phạm**. Trên dashboard bấm nút **"Dùng file demo LỚN"** (có spinner chờ).

> Điểm kiến trúc để trả lời GV: đường upload Tab 2 xử lý bằng **Python thuần** (`app/detector.py:check_file`, vòng lặp regex + dict theo host), **KHÔNG qua Apache Spark**. Spark chỉ chạy offline trong `pipeline/spark_pipeline.py` qua `spark-submit`. Hai đường độc lập, chung mỗi `baseline_rules.json` (mu/sigma/P99).

### 5c. Các bước demo trên dashboard (Tab 2 "Kiểm tra Phân tích Trực tiếp")

1. Khởi chạy: `streamlit run app/app.py` (đứng từ `log_analytics_project/`).
2. Nhấn nút **"Dùng ngay file demo_attack.log mẫu"** (hoặc nút file LỚN) → hiện ngay bảng **3 host vi phạm** (sắp xếp theo Z giảm dần). Hoặc upload thủ công → chọn file log.
3. Thuyết minh từng dòng: flood = Z-Score, scanner = error_rate, leech = P99.
4. Test nhanh 1 dòng: dán `leech-big.bot - - [01/Aug/1995:00:00:01 -0400] "GET /videos/bigfile.zip HTTP/1.0" 200 5000000` → flag Tài nguyên lớn tức thì.

---

## 6. Giải thích Dashboard (đọc từng phần trên trang web)

### 6.1. Bốn thẻ KPI đầu trang
| Thẻ | Giá trị | Lấy từ đâu |
|---|---|---|
| Tổng lượt truy cập | 11.933.998 | `total_requests` trong `baseline_rules.json` |
| Tỷ lệ thành công (2xx/3xx) | 98,43% | `success_rate` (response có status < 400) |
| Dung lượng P99 | 3.421.948 bytes | `p99` — ngưỡng cảnh báo tài nguyên của Tab 2 |
| IP bất thường (Z > 3) | 115 | Số dòng file `anomalies_zscore.csv` mới nhất |
| Host bình thường (đối chứng) | 333.383 / 333.498 (99,97%) | `n_hosts - anomalies`, kèm bảng mẫu 10 host gần mu nhất |

### 6.2. Biểu đồ Lưu lượng theo ngày & MA3
- Trục x: ngày; trục xanh: requests/ngày; trục cam: trung bình trượt 3 ngày $MA3(t) = (r_{t-2}+r_{t-1}+r_t)/3$.
- MA3 làm mượt nhiễu ngày — đọc xu hướng tăng/giảm và các cú sập/đỉnh (cuối tháng 8) để nói về tính mùa vụ của traffic.
- Dashboard có nút chọn kỳ **NASA 1995 / E-commerce 2019 / Tất cả** (mặc định 1995): dữ liệu gộp 2 nguồn
  cách nhau 24 năm (31 ngày 1995-08 + 5 ngày 2019-01, thiếu 1995-08-02 trong log gốc) nên vẽ chung sẽ
  thành đường thẳng do trục thời gian bị kéo giãn.
- MA3 được **tính lại trong đúng kỳ đang xem** (pandas rolling 3 ngày): cột MA3 lưu sẵn trong CSV bị lẫn
  số kỳ kia ở điểm giáp ranh (vd: MA3 của 2019-01-22 lưu sẵn là 812.530 vì kéo theo số 1995-09-01,
  tính lại đúng là 2.333.945) — dashboard không dùng cột lưu sẵn cho biểu đồ này.

### 6.3. Biểu đồ Phân vị P50/P90/P99
- Cột P50/P90 bẹp dí so với P99 → phân phối lệch phải: đa số response nhỏ, thiểu số khổng lồ.
- Liên hệ Mean (13.046) >> Median/P50 (4.077): Mean bị outlier kéo lên — lý do dùng P99 thay vì Mean làm ngưỡng.

### 6.4. Bảng Top Host Z > 3 + bảng đặc trưng đa biến
- Bảng 1: `host / total_requests / z_score` — top là các crawler/proxy thật của NASA 1995.
- Bảng 2: mỗi host 1 dòng 4 đặc trưng + `true_label` (nhãn giả từ Z-Score) + 8 cột nhãn model — chính là đầu vào của bảng F1.

### 6.5. Bảng + biểu đồ Top 4 F1 và badge Best Model
- Bảng đủ 8 dòng + cột "Xếp hạng" gắn `🏆 Best Model` cho F1 cao nhất (tự động theo dữ liệu).
- Biểu đồ chỉ vẽ **Top 4 F1** cho gọn slide; cột Best tô màu riêng.
- F1 ở đây đo **độ nhất quán với nhãn giả Z-Score**, không phải độ đúng tuyệt đối — câu này bắt buộc phải nói khi GV hỏi "sao F1 thấp vậy (0,63)?".

### 6.6. Tab 2 Kiểm tra Trực tiếp
- Nút demo nhanh / demo LỚN / upload tay / test 1 dòng (xem 5c).
- Mỗi lần quét hiện cả 2 phía: bảng host vi phạm + counter/bảng mẫu host bình thường
  (`detector.check_file` trả `(alerts, summary)`; file nhỏ: 10 sạch/13 host, file LỚN: 200 sạch/203 host).
- 3 rule detector dùng lại đúng ngưỡng lịch sử: $Z = (requests - \mu)/\sigma > 3$; `max_bytes > P99`; `error_rate > 50\%$.

### Phụ lục khái niệm (trả lời GV hỏi vặn)
- **Dữ liệu:** 2 định dạng (NASA Common + E-commerce Combined) parse chung 1 regex vì phần Combined chỉ nối thêm ở cuối dòng; làm sạch: bytes `-`→0, lọc dòng NULL/sai format.
- **Thuật toán:** Mean/P50/P90/P99 (`approxQuantile`, 1 pass, sai số 1%); MA3 (Window 3 ngày); Z-Score ($P(|Z|>3)\approx 0,3\%$); 5 model đơn + 3 hybrid fusion min-max avg + ngưỡng top-rate theo Z-Score; contamination = rate quan sát kẹp `[0.001, 0.4]`.
- **Apache Spark:** tầng batch đọc phân tán → groupBy → chỉ collect bảng host tóm tắt về driver chạy pyod; cụm 1 master + 2 worker (`:8080`/`:4040`); `coalesce(1)` chỉ dùng cho bảng tóm tắt; job chậm vài phút là bình thường.
