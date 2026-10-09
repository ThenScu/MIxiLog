# Báo cáo thực nghiệm — Đánh giá các giải thuật thống kê & Mô hình phát hiện bất thường Web Access Log

## 1. Số liệu thực nghiệm & Hạ tầng tính toán

### 1.1. Hạ tầng phân tán Apache Spark (ETL & Feature Extraction)
- **Kiến trúc cụm:** Docker Standalone Cluster (1 Spark Master + 2 Spark Workers, mỗi Worker cấp phát 2 Cores & 2GB RAM). Master UI chạy ở **`http://localhost:8081`** (host port đổi từ 8080 vì 8080 đang bị một dịch vụ hệ thống chiếm; port trong container vẫn là 8080, `7077` giữ nguyên).
- **File log:** `data/NASA.log` (161MB, NASA Common Log Format) + `data/E_Commerce.log` (3,3GB, E-commerce Combined Log Format) — glob `--input "/data/*.log"`.
- **Quy mô xử lý:** **11.933.998 bản ghi log** hợp lệ sau làm sạch (~3,5GB log thô).
- **Thời gian chạy:** job hoàn tất trong vài phút trên cụm; riêng **khối mô hình trên driver tốn ~41 giây** (bộ chính ~24s + lần ablation ~18s = tổng các giá trị `runtimes` + `runtimes_ablate` trong `baseline_rules.json`). Khi thuyết trình, thay "vài phút" bằng con số chính xác đọc từ log lần chạy của mình.
- **Thiết kế chống tràn bộ nhớ:** toàn bộ phép nặng (parse regex, groupBy theo ngày/host) chạy phân tán trên Spark; chỉ bảng host tóm tắt (~333k dòng) được `toPandas()` về driver chạy pyod — không bao giờ collect 11,9M dòng thô về driver.

### 1.2. Thống kê tham số Baseline toàn cục
| Chỉ số | Giá trị | Ý nghĩa thực tế |
|---|---|---|
| Tổng requests hợp lệ | 11.933.998 | Tập mẫu sau tiền xử lý |
| Tổng số Host duy nhất | 333.498 | Dữ liệu được nén đặc trưng gấp ~35 lần |
| Kỳ vọng $\mu$ (TB request/host) | 35,78 | Mức lưu lượng trung bình của một máy khách |
| Độ lệch chuẩn $\sigma$ | 877,52 | Độ phân tán cực lớn (biến động lưu lượng mạnh) |
| Ngưỡng Z-Score ($Z > 3$) | 115 host | Nhãn giả định dị biệt ($\approx 0,0345\%$ tổng host) |
| Phân vị dung lượng ($P_{50} / P_{90} / P_{99}$) | 4.069 / 34.449 / 3.421.948 bytes | Phân phối lệch phải cực đoan ($P_{50} \ll P_{99}$) |
| Dung lượng trung bình (Mean) | 13.046 bytes | Mean $\gg$ Median -> bị outlier kéo lên (lý do dùng P99 làm ngưỡng) |
| Tỷ lệ phản hồi thành công (2xx/3xx) | 98,43% | Tỷ lệ vận hành bình thường của máy chủ |

> **Vì sao $P_{50}$ có thể lệch vài byte giữa các lần chạy?** Pipeline dùng `approxQuantile`
> (thuật toán xấp xỉ Greenwald-Khanna, sai số tương đối 1%) để không phải sort 11,9 triệu dòng.
> $P_{50}$ từng đo được 4.077 ở lần chạy trước và 4.069 ở lần này — độ lệch nằm trong dung sai
> cho phép của phép xấp xỉ, không ảnh hưởng kết luận (điểm mấu chốt là $P_{50} \ll P_{99}$).
> Các con số dùng cho ngưỡng cảnh báo ($\mu, \sigma, P_{99}$) lấy đúng từ `baseline_rules.json`
> của lần chạy đang trình bày.

> Lưu ý nhất quán số liệu: dashboard Tab 1 đếm KPI "IP bất thường" từ file `anomalies_zscore.csv` của **lần chạy mới nhất**
> (115 dòng dữ liệu). Code dashboard đã được sửa để luôn ưu tiên bản mới nhất theo mtime
> (`app.py:_read_spark_csv`), nên toàn bài dùng thống nhất **115 host ($\approx 0,0345\%$)**.

---

## 2. Bảng xếp hạng 8 Mô hình Đa biến (F1-Score & Runtime Benchmark)

- **Vector đặc trưng (4 chiều chuẩn hóa StandardScaler):**
  1. `total_requests`: Khối lượng truy vấn tổng thể.
  2. `error_rate`: Tỷ lệ mã phản hồi lỗi HTTP ($4\text{xx}, 5\text{xx}$).
  3. `unique_endpoints`: Mức độ phân tán tài nguyên duyệt (phát hiện hành vi rà quét).
  4. `avg_bytes`: Dung lượng truyền tải trung bình trên mỗi request.
- **Cơ chế Fusion:** Chuẩn hóa điểm dị biệt Min-Max và tính điểm trung bình trực giao:
  $$S_{\text{hybrid}} = \frac{1}{2} \left( \tilde{S}_{\text{Model}_1} + \tilde{S}_{\text{Model}_2} \right)$$

### 2.1. Chuẩn đo: **cắt TOP-K dùng chung** cho cả 8 mô hình (điểm quan trọng nhất)

Nhãn giả $Z\text{-Score} > 3$ bắt đúng **115 host** trên 333.498 host
$\Rightarrow$ tỉ lệ $rate = 115/333.498 \approx 0,0345\%$.

- **Chuẩn mới (bảng chính):** cả 8 mô hình đều cắt **top-115 điểm cao nhất**
  (k = $\lceil rate \cdot n \rceil$). Cùng số cờ = cùng số host thật nên **F1 phản ánh đúng chất lượng XẾP HẠNG** (trần tối đa 1,0000).
- **Hệ quả tất yếu của top-k:** vì số cờ = số host thật nên
  $Precision = Recall = F_1$ ở mọi dòng (đều bằng $TP/115$) — đây là **hệ quả toán học, không phải lỗi hiển thị**.
- **Đường kiểu cũ (giữ lại để đối chiếu, cột `F1 (contamination kiểu cũ)`):** 5 mô hình đơn
  để pyod tự cắt ngưỡng tại percentile $1 - \text{contamination}$, nhưng tỉ lệ thật
  $0,000345$ bị **kẹp lên `contamination = 0.001`** (pyod không chịu tỉ lệ quá nhỏ)
  $\Rightarrow$ mỗi mô hình gắn $\approx 334$ cờ, **gấp 3 lần 115 host thật**.

Khi đó trần $F_1$ của mô hình đơn, kể cả khi xếp hạng **hoàn hảo**, chỉ đạt
$$F_{1,\max} = \frac{2 \cdot 115}{334 + 115} \approx 0{,}5122$$
trong khi mô hình cắt top-k có trần {,}0000$ (chọn đúng 115 cờ = 115 host thật).
$\Rightarrow$ **Bảng kết luận trước đây nghiêng về hybrid là do NGƯỠNG CẮT bất công,
không phải do các mô hình đơn yếu.** Thực nghiệm bên dưới đã xác nhận điều này.

- **Runtime:** thời gian `fit` + fusion đo trên driver (khối host 333k dòng), **không** phải thời gian suy luận realtime.
- **Contamination cho pyod** (chỉ dùng cho đường kiểu cũ): tỉ lệ quan sát từ nhãn giả, kẹp $[0.001, 0.4]$.

### 2.2. Bảng chính — **Top-K công bằng** (số liệu lần chạy mới nhất)

| Hạng | Giải thuật / Mô hình | Nhóm giải thuật | **F1 (top-k)** | Precision | Recall | F1 (bỏ `total_requests`) | Runtime (s) |
|:---:|---|---|:---:|:---:|:---:|:---:|:---:|
| 🥇 | **ECOD** | **Thống kê phi tham số (Empirical CDF)** | **0,6957** | 0,6957 | 0,6957 | 0,4435 | 0,554 |
| 🥇 | **COPOD** | **Thống kê phi tham số (Copula)** | **0,6957** | 0,6957 | 0,6957 | **0,4522** | 0,288 |
| 🥉 | HYBRID (IForest + COPOD) | Cây cô lập + Thống kê Copula | 0,6348 | 0,6348 | 0,6348 | 0,3826 | **0,136** |
| 4 | HYBRID (KMeans + IForest) | Phân cụm + Cây cô lập | 0,5913 | 0,5913 | 0,5913 | 0,3154 | 0,233 |
| 5 | Isolation Forest | Phân hoạch ngẫu nhiên | 0,4261 | 0,4261 | 0,4261 | 0,2522 | 1,571 |
| 6 | HYBRID (KMeans + LOF) | Phân cụm + Mật độ cục bộ | 0,4087 | 0,4087 | 0,4087 | 0,3565 | 0,213 |
| 7 | CBLOF | Mật độ dựa trên cụm | 0,1826 | 0,1826 | 0,1826 | 0,1645 | 3,732 |
| 8 | LOF (Local Outlier Factor) | Mật độ lân cận ($k=20$) | 0,0000 | 0,0000 | 0,0000 | 0,0000 | **15,090** |

> Cột **F1 (bỏ `total_requests`)** là bước **ablation**: ném hẳn feature
> `total_requests` — vốn là feature **dùng để sinh nhãn giả** — rồi chạy lại cả 8 mô hình
> trên 3 feature còn lại. Mục đích đo mức độ **label leakage** (xem §4).

### 2.3. Bảng đối chiếu — **đường kiểu cũ (contamination bị kẹp 0,001)**

Đây chính là bảng từng kết luận "HYBRID (IForest + COPOD) thắng" — **giữ nguyên để đối chiếu**:

| Giải thuật / Mô hình | F1 (contamination kiểu cũ) | Số cờ thực tế | Trần F1 có thể đạt |
|---|:---:|:---:|:---:|
| HYBRID (IForest + COPOD) | **0,6348** | 115 (cắt top-rate) | 1,0000 |
| HYBRID (KMeans + IForest) | 0,5913 | 115 (cắt top-rate) | 1,0000 |
| ECOD | 0,4944 | ≈ 334 | ≈ 0,5122 |
| COPOD | 0,4900 | ≈ 334 | ≈ 0,5122 |
| Isolation Forest | 0,4719 | ≈ 334 | ≈ 0,5122 |
| HYBRID (KMeans + LOF) | 0,4087 | 115 (cắt top-rate) | 1,0000 |
| CBLOF | 0,1393 | ≈ 334 | ≈ 0,5122 |
| LOF | 0,0000 | ≈ 334 | ≈ 0,5122 |

**Đọc bảng đối chiếu:** ECOD đạt 0,4944 trong khi trần chỉ có 0,5122 → xếp hạng của ECOD
**gần như hoàn hảo** ( đạt 96,5% trần ), nhưng bị hình phạt do gắn 334 cờ thay vì 115.
Chỉ cần đổi cách cắt ngưỡng, thứ hạng đảo ngược hoàn toàn (xem §2.2).

### 2.4. Kết luận thực nghiệm (đã cập nhật theo bảng công bằng)

1. **ECOD và COPOD đồng giải nhất với $F_1 = 0{,}6957$**, vượt HYBRID (IForest + COPOD) 0,6348
   và toàn bộ mô hình đơn khác — trái với kết luận của bảng kiểu cũ.
2. **Hai họ thống kê phi tham số (Empirical CDF / Copula) phù hợp nhất** với dữ liệu log web:
   không giả định phân phối, chịu được phân phối lệch phải cực đoan ($P_{50} \ll P_{99}$) và
   tỉ lệ dị biệt siêu thấp ($0{,}0345\%$).
3. **COPOD là lựa chọn tối ưu về tổng thể:** ngang bằng ECOD về $F_1$, fit nhanh hơn (0,288s vs 0,554s),
   và là mô hình **mạnh nhất ở lần ablation** ($F_1 = 0{,}4522$ khi bỏ feature sinh nhãn).
4. **LOF hoàn toàn thất bại** ($F_1 = 0$, chậm nhất 15,09s): giả định mật độ lân cận cục bộ
   bị vô hiệu hóa khi dữ liệu thưa và tỉ lệ ô nhiễm cực vi mô.
5. **Kết hợp (hybrid) không tự động tốt hơn:** fusion 2 mô hình chỉ thắng khi 2 thành phần
   cùng mạnh và trực giao; KMeans+LOF (0,4087) còn thua chính ECOD/COPOD đơn lẻ.

---

## 3. Nội dung trình bày Slide Thuyết trình (Bản A - Dạng Bullet Points)

* **Phương pháp luận & Dữ liệu:**
  * Thực nghiệm trên **333.498 host** (trích xuất từ **11,9 triệu logs** trên cụm Apache Spark).
  * Nhãn chuẩn giả định thống kê ($Z\text{-Score} > 3$: **115 host $\approx$ 0,0345%**) để đo độ đồng thuận của 8 mô hình đa biến.
  * **Điều kiện công bằng:** cả 8 mô hình cùng cắt **top-115 điểm bất thường cao nhất** = đúng bằng số host thật, nên $F_1$ đo chất lượng **xếp hạng** (và khi đó $P = R = F_1$).
* **Kết quả đối sánh nổi bật:**
  * **Mô hình vượt trội: ECOD và COPOD đồng giải nhất với $F_1 = 0{,}6957$**, vượt HYBRID (IForest + COPOD) 0,6348.
  * **COPOD tối ưu tổng thể:** ngang ECOD về $F_1$, fit nhanh gấp ~2 lần (0,288s), và **mạnh nhất khi bỏ feature sinh nhãn** ($F_1 = 0{,}4522$).
  * **Phát hiện methodological (điểm ấn tượng nhất):** bảng trước kết luận "hybrid thắng" là do **ngưỡng cắt bất công** — mô hình đơn bị kẹp `contamination = 0.001` (gắn ≈334 cờ, gấp 3 lần 115) nên trần $F_1$ chỉ ≈ 0,51, trong khi cắt top-k có trần 1,0000. **Chỉ đổi cách cắt ngưỡng là thứ hạng đảo ngược.**
* **Kết luận khoa học:**
  * Hai họ **thống kê phi tham số (Empirical CDF / Copula)** phù hợp nhất với log web: không giả định phân phối, chịu được phân phối lệch phải cực đoan và tỉ lệ dị biệt siêu thấp.
  * **Ablation xác nhận có rò rỉ nhãn:** bỏ `total_requests` (feature sinh nhãn) thì ECOD rơi từ 0,6957 → 0,4435; 3 feature còn lại vẫn giữ được phần lớn tín hiệu.
  * Thuật toán mật độ cục bộ (LOF) hoàn toàn không phù hợp: $F_1 = 0$, chậm nhất (15,09s).
  * **Kết hợp không tự động tốt hơn:** KMeans+LOF (0,4087) còn thua ECOD/COPOD đơn lẻ.

---

## 4. Biện luận Thực nghiệm Chuyên sâu (Bản B - Cho Thuyết minh Word)

> Trong các tập dữ liệu nhật ký máy chủ web thực tế, việc thiếu hụt nhãn tấn công được kiểm định là một rào cản lớn đối với việc đánh giá thuật toán. Do đó, nghiên cứu thiết lập nhãn chuẩn giả định (Pseudo-Ground Truth) dựa trên phân phối thống kê $Z$-Score theo từng Host ($\mu = 35,78$; $\sigma = 877,52$; ngưỡng $Z > 3$ xác định 115 host dị biệt trên tổng số 333.498 host, tương ứng tỉ lệ $rate \approx 0,0345\%$) nhằm định lượng độ nhất quán và chất lượng phát hiện của các phương pháp đa biến qua chỉ số $F_1$-Score.
>
> **Vấn đề ngưỡng cắt và cách chuẩn hoá đo lường.** Một điểm then chốt cần được minh bạch khi so sánh: nhãn giả chỉ chứa 115 host, trong khi phương pháp mặc định của thư viện PyOD yêu cầu tham số `contamination` không nhỏ hơn $0{,}001$. Với tập dữ liệu này, `contamination` thực tế là $0{,}000345$ nên bị kẹp lên $0{,}001$, khiến mỗi mô hình đơn gắn cờ khoảng 334 host — gấp 3 lần số host thật. Hậu quả là trần $F_1$ lý thuyết của nhóm mô hình đơn, kể cả khi xếp hạng hoàn hảo, chỉ đạt $F_{1,\max} = \frac{2 \times 115}{334 + 115} \approx 0{,}5122$, trong khi nhóm cắt theo tỉ lệ $rate$ lại có trần $1{,}0000$. Để loại bỏ bất công này, toàn bộ 8 mô hình được chuẩn hoá về **cùng một quy tắc cắt top-$k$** với $k = \lceil rate \cdot n \rceil = 115$ cờ. Khi số cờ bằng đúng số host thật thì $Precision = Recall = F_1$ (đều bằng $TP/115$) và chỉ số này phản ánh trực tiếp chất lượng **xếp hạng** bất thường.
>
> **Kết quả thực nghiệm.** Trên chuẩn top-$k$, hai mô hình thống kê phi tham số **ECOD và COPOD đồng dẫn đầu với $F_1 = 0{,}6957$**, vượt mô hình hybrid từng được xếp nhất là HYBRID (IForest + COPOD) đạt $0{,}6348$; tiếp theo là HYBRID (KMeans + IForest) $0{,}5913$; Isolation Forest $0{,}4261$; HYBRID (KMeans + LOF) $0{,}4087$; CBLOF $0{,}1826$ và LOF $0{,}0000$. Bảng kiểu cũ (contamination = 0.001) vẫn được xuất song song vào `f1_scores_contamination` để tái lập kết quả công bố trước đây (ECOD $0{,}4944$; COPOD $0{,}4900$; IForest $0{,}4719$; CBLOF $0{,}1393$; LOF $0$), và chính bảng này cho thấy ECOD đã đạt $96{,}5\%$ của trần $0{,}5122$ — nghĩa là xếp hạng của nó gần như hoàn hảo, chỉ bị hình phạt về số cờ. Sự vượt trội của ECOD/COPOD xuất phát từ bản chất phi tham số: ECOD ước lượng hàm phân phối thực nghiệm (ECDF) từng chiều rồi cộng điểm biên $-\log 2$, COPOD kế nhiệm bằng hàm Copula thực nghiệm — cả hai đều không giả định phân phối chuẩn, do đó phù hợp với phân phối dung lượng lệch phải cực đoan ($P_{50} = 4{,}069$ byte trong khi $P_{99} = 3{,}421{,}948$ byte) và với tỉ lệ dị biệt siêu thấp của dữ liệu log. Ngược lại, LOF đạt $F_1 = 0$ dù tốn 15,09 giây là minh chứng rõ ràng rằng giả định mật độ lân cận cục bộ ($k = 20$) bị vô hiệu hóa khi dữ liệu thưa và tỉ lệ ô nhiễm ở mức $0{,}03\%$.
>
> **Kiểm chứng rò rỉ nhãn (Ablation).** Vì nhãn giả được sinh từ `total_requests` trong khi chính đặc trưng này cũng nằm trong vector đầu vào, nghiên cứu bổ sung bước ablation: loại hẳn `total_requests` và chạy lại cả 8 mô hình trên 3 đặc trưng còn lại (`error_rate`, `unique_endpoints`, `avg_bytes`). Kết quả: ECOD giảm từ $0{,}6957$ xuống $0{,}4435$, COPOD từ $0{,}6957$ xuống $0{,}4522$ (vẫn là mức cao nhất trong nhóm), HYBRID (IForest + COPOD) từ $0{,}6348$ xuống $0{,}3826$. Mức sụt giảm khoảng $0{,}25$ điểm $F_1$ là ước lượng định lượng về mức độ rò rỉ nhãn, đồng thời chứng minh 3 đặc trưng còn lại vẫn độc lập mang tín hiệu bất thường (nếu hoàn toàn phụ thuộc vào số request thì $F_1$ ablation sẽ về $0$). Về chi phí tính toán, tổng thời gian `fit` trên driver đạt khoảng **41 giây** cho cả hai lượt đánh giá (bộ chính 24s + ablation 18s), trong đó COPOD 0,288s và hybrid IForest+COPOD 0,136s là các phương án rẻ nhất về mặt tính toán.
>
> **Giới hạn của nghiên cứu.** (i) Nhãn giả là tập con của chính quy tắc $Z$-Score đơn biến nên $F_1$ đo *độ nhất quán* chứ không phải *độ đúng tuyệt đối*; để có kết luận mạnh hơn cần bộ dữ liệu có nhãn tấn công thật (ví dụ CSIC 2010, CICIDS). (ii) Bộ siêu tham số của các mô hình chưa được tối ưu (chỉ cố định `random_state = 42` và dùng default của PyOD), do đó bảng xếp hạng phản ánh "khả năng mặc định" của từng giải thuật. (iii) Việc gán nhãn quy mô host (aggregate theo IP) làm mất thông tin theo thời điểm, nên một tấn công phân tán dưới ngưỡng Z-Score vẫn có thể bị bỏ sót.

---

## 5. Kịch bản Kiểm thử & Demo Trực tiếp

> **Chuẩn bị file demo:** 2 file `.log` bị `.gitignore` nên bản clone mới không có sẵn.
> Dashboard **tự sinh/giải nén** khi bấm nút (xem `app/demo_log_gen.py`), hoặc chạy tay
> `python app/demo_log_gen.py`. File nằm trong **`data/demo/`** (tách khỏi `data/`
> để glob `data/*.log` của pipeline không nuốt nhầm file demo vào số liệu thống kê).

### 5a. File demo nhanh (`data/demo/demo_attack.log` — 3.507 dòng)

- **Bộ quy tắc kiểm định:**
  1. **Lưu lượng:** $Z > 3.0$ (tương đương $\ge 2.669$ requests/host).
  2. **Tài nguyên:** Bytes response $> P_{99}$ ($3.421.948$ bytes).
  3. **Rà quét:** Tỷ lệ mã lỗi HTTP $\ge 50\%$.

| # | Kịch bản mô phỏng | Host nhận diện | Hành vi thực nghiệm | Kết quả phân tích & Cảnh báo |
|:---:|---|---|---|---|
| 1 | **HTTP Flood / DoS** | `attacker-flood.bot` | Gửi liên tiếp 3.000 requests | **Cảnh báo Traffic cao** ($Z = 3,38 > 3,0$) |
| 2 | **Web Vulnerability Scan** | `scanner-99.bot` | 300 requests, 243 lỗi 404 (81%) trên 250 URI `/admin*` | **Cảnh báo Scanner** (`error_rate` = 81% > 50%) |
| 3 | **Data Leeching / Exfiltration** | `leech-big.bot` | 5 requests tải file nhạy cảm 5.000.000 bytes | **Cảnh báo Tài nguyên lớn** ($\text{Bytes} > P_{99}$) |
| — | **Người dùng hợp lệ (Baseline)** | `user-00..09.home.vn` | 10 hosts duyệt web bình thường (kèm mã 304, bytes `-`) | **Hợp lệ** (Không có cảnh báo giả - FPR = 0%) |

**Kết quả đo thực tế trên dashboard:** 13 host → 3 vi phạm + 10 host sạch, `n_dropped = 0`
(mọi dòng đều parse được), cột `z_hist` / `z_local` hiển thị cùng lúc để đối chiếu.

### 5b. File demo LỚN (`data/demo/demo_attack_big.log` — 500.050 dòng, ~45MB)

Cùng 3 kịch bản nhưng phóng to để test sức chịu của **đường upload web** (Tab 2):

| # | Kịch bản | Host | Quy mô | Rule bị dính (đã verify) |
|---|---|---|---|---|
| 1 | Flood / DDoS | `attacker-flood.bot` | 350.000 req (Z ≈ 398,81) | Traffic cao (Z=398.81 > 3.0) |
| 2 | Rà quét lỗ hổng | `scanner-99.bot` | 100.000 req, 79,8% lỗi 404, **100.000 endpoint khác nhau** (Z ≈ 113,92) | Traffic cao + Nghi vấn scanner (2 flags) |
| 3 | Leech tài nguyên | `leech-big.bot` | 50 req × 5.000.000 bytes | Tài nguyên lớn (max_bytes=5000000 > P99=3421948) |
| — | Nền bình thường | `user-000..199.home.vn` | 200 host × 250 req | Không flag |

Kết quả verify bằng đúng `detector.check_file()`: đọc file 0,1s + quét 1,0s → **3 host vi phạm**
(200 host sạch / 203 host). Trên dashboard bấm nút **"Dùng file demo LỚN"** (có spinner chờ).

> Điểm kiến trúc để trả lời GV: đường upload Tab 2 xử lý bằng **Python thuần** (`app/detector.py:check_file`, vòng lặp regex + dict theo host), **KHÔNG qua Apache Spark**. Spark chỉ chạy offline trong `pipeline/spark_pipeline.py` qua `spark-submit`. Hai đường độc lập, chung mỗi `baseline_rules.json` (mu/sigma/P99).

> **Regex dùng chung 2 tầng:** `detector.py` giờ dùng **cùng một pattern chịu-bẩn** với
> `spark_pipeline.py` (request thiếu method/resource/protocol vẫn khớp thay vì rớt dòng).
> Trước đây detector bắt buộc `"method resource protocol"` nên **bỏ lặng lẽ 2.603 dòng NASA**
> mà Spark vẫn đọc được → Z-Score / error_rate bị thấp hơn thực tế. Sau khi sửa,
> số dòng parse được của 2 tầng **trùng khớp tuyệt đối** (NASA: 1.569.064/1.569.898 dòng),
> các dòng còn lại là dòng hỏng bị **cả 2 tầng** loại và được báo qua cột `n_dropped`.

### 5c. Các bước demo trên dashboard (Tab 2 "Kiểm tra Phân tích Trực tiếp")

1. Khởi chạy: `streamlit run app/app.py` (đứng từ thư mục dự án).
2. (Tuỳ chọn) Chọn **nguồn ngưỡng Z**: `Baseline lịch sử` (mặc định — đúng số liệu báo cáo) hoặc `Tính từ chính file này` (hợp lý khi file chỉ bao phủ vài phút).
3. Nhấn nút **"Dùng ngay file demo_attack.log mẫu"** (hoặc nút file LỚN) → hiện ngay bảng **3 host vi phạm** (sắp xếp theo Z giảm dần) + bảng 10 host sạch. Hoặc upload thủ công → chọn file log.
4. Thuyết minh từng dòng: flood = Z-Score, scanner = error_rate, leech = P99.
5. Test nhanh 1 dòng: dán `leech-big.bot - - [01/Aug/1995:00:00:01 -0400] "GET /videos/bigfile.zip HTTP/1.0" 200 5000000` → flag Tài nguyên lớn tức thì.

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
- Liên hệ Mean (13.046) >> Median/P50 (4.069): Mean bị outlier kéo lên — lý do dùng P99 thay vì Mean làm ngưỡng.

### 6.4. Bảng Top Host Z > 3 + bảng đặc trưng đa biến
- Bảng 1: `host / total_requests / z_score` — top là các crawler/proxy thật của NASA 1995.
- Bảng 2: mỗi host 1 dòng 4 đặc trưng + `true_label` (nhãn giả từ Z-Score) + 8 cột nhãn model — chính là đầu vào của bảng F1.

### 6.5. Bảng + biểu đồ Top 4 F1 và badge Best Model
- Bảng **8 dòng × 8 cột**: `Xếp hạng | Mô hình | F1 (top-k) | Precision | Recall | F1 (bỏ total_requests) | F1 (contamination kiểu cũ) | Runtime (s)`.
  Dòng cao nhất gắn `🏆 Best Model` (lần chạy mới nhất: **ECOD — 0.6957**), cột F1 top-k tô màu riêng.
- 2 dòng caption bắt buộc phải đọc khi GV hỏi:
  1. *Vì sao P = R = F1?* — vì chuẩn top-k cắt **đúng 115 cờ = 115 host thật**, nên $|C| = |T|$ suy ra $P = R = F_1$ (không phải lỗi hiển thị).
  2. *Bỏ `total_requests` để làm gì?* — đo **label leakage**: feature sinh nhãn đang nằm trong input.
- Biểu đồ chỉ vẽ **Top 4 F1** cho gọn slide.
- F1 đo **độ nhất quán với nhãn giả Z-Score**, không phải độ đúng tuyệt đối — câu này bắt buộc phải nói khi GV hỏi "sao F1 thấp vậy?".
- Nút **"Tải lại dữ liệu (xóa cache)"** ở sidebar: 4 bảng CSV + baseline được `@st.cache_data(ttl=300)`; sau khi chạy lại pipeline (file mới nằm ở thư mục khác) bấm nút này để lấy bản mới nhất.

### 6.6. Tab 2 Kiểm tra Trực tiếp
- Nút demo nhanh / demo LỚN / upload tay / test 1 dòng (xem 5c).
- Mỗi lần quét hiện cả 2 phía: bảng host vi phạm + counter/bảng mẫu host bình thường
  (`detector.check_file` trả `(alerts, summary)`; file nhỏ: 10 sạch/13 host, file LỚN: 200 sạch/203 host).
- 3 rule detector dùng lại đúng ngưỡng lịch sử: $Z = (requests - \mu)/\sigma > 3$; `max_bytes > P99`; `error_rate > 50\%$.

### Phụ lục khái niệm (trả lời GV hỏi vặn)
- **Dữ liệu:** 2 định dạng (NASA Common + E-commerce Combined) parse chung 1 regex vì phần Combined chỉ nối thêm ở cuối dòng; làm sạch: bytes `-`→0, lọc dòng NULL/sai format.
- **Thuật toán:** Mean/P50/P90/P99 (`approxQuantile`, 1 pass, sai số 1%); MA3 (Window 3 ngày); Z-Score ($P(|Z|>3)\approx 0,3\%$); 5 model đơn + 3 hybrid fusion min-max avg; **chuẩn đo top-k** ($k = \lceil rate \cdot n \rceil = 115$) cho cả 8 mô hình + đường đối chiếu `contamination = rate` kẹp `[0.001, 0.4]`.
- **Apache Spark:** tầng batch đọc phân tán → groupBy → chỉ collect bảng host tóm tắt về driver chạy pyod; cụm 1 master + 2 worker (master UI `:8081`, Spark UI `:4040`); `coalesce(1)` chỉ dùng cho bảng tóm tắt; job chậm vài phút là bình thường. Chạy trên Docker image `apache/spark:3.5.1-python3` (không cần Java trên máy host), dữ liệu mount `./data:/data`.
- **Vì sao không dùng nhãn thật?** Bộ log này không đi kèm nhãn tấn công → nhãn giả Z-Score là tiêu chuẩn chấp nhận được; độ mạnh của kết luận nằm ở chỗ **cả 8 mô hình dùng chung một quy tắc cắt** nên so sánh là công bằng, và mức rò rỉ được đo định lượng bằng ablation.
