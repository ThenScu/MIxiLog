# -*- coding: utf-8 -*-
"""Logic kiểm tra log realtime / upload file dựa trên ngưỡng baseline có sẵn.

- Chỉ dùng thư viện chuẩn (re, json, os) để module nhẹ, import nhanh (<0.1s),
  Streamlit gọi không bị trễ.
- Đọc ngưỡng từ `data/baseline_rules.json` do pipeline Spark xuất ra.
  Nếu file chưa tồn tại (chưa chạy pipeline), tự dùng ngưỡng mặc định để không crash.
"""

import json
import math
import os
import re

# --- Regex bóc tách 1 dòng log ---
# DÙNG CHUNG 1 pattern với spark_pipeline.py (LOG_PATTERN ở đó) để 2 tầng parse ra
# CÙNG KẾT QUẢ. Pattern chịu-bẩn: request thiếu method/resource/protocol
# (vd NASA: `"GET /ksc.html" 200 7280`) vẫn khớp với group 4/5 rỗng thay vì rớt dòng.
# (Bug cũ: pattern cũ bắt buộc `"method resource protocol"` làm DETECTOR BỎ SILENT
#  2.603 dòng NASA mà Spark vẫn đọc được -> Z-Score / error_rate bị thấp hơn thực tế.)
# Kết hợp được NASA Common Log lẫn E-commerce Combined Log vì phần mở rộng của
# Combined chỉ nối thêm ở cuối dòng (không neo `$`).
#   group 1 = host | 2 = timestamp | 3 = method | 4 = resource | 5 = protocol (bỏ qua)
#   group 6 = status (3 chữ số) | 7 = bytes
LOG_PATTERN = re.compile(r'^(\S+)\s+\S+\s+\S+\s+\[([^\]]+)\]\s+"(\S+)\s*(\S*)\s*(\S*)"\s+(\d{3})\s+(\S+)')

# --- Ngưỡng mặc định khi chưa có baseline_rules.json (để demo / chạy thử vẫn mượt) ---
DEFAULT_BASELINE = {
    "mu": 5.0,                  # Trung bình số request/host trong dữ liệu lịch sử
    "sigma": 4.0,               # Độ lệch chuẩn số request/host
    "p99": 50000.0,             # 99% response nhỏ hơn ngưỡng này (bytes)
    "z_threshold": 3,           # Z > 3 -> gắn cờ Traffic cao (xác suất ngẫu nhiên chỉ ~0.3%)
    "error_rate_threshold": 0.5,  # error_rate > 50% -> nghi vấn rà quét lỗ hổng
}


class LogInspector:
    """Bộ kiểm tra log dựa trên baseline. Dùng chung cho cả test 1 dòng và upload file."""

    def __init__(self, baseline_path="data/baseline_rules.json"):
        # Ưu tiên đọc baseline thật do Spark sinh ra; nếu chưa có thì fallback về default.
        # Tìm file theo 2 vị trí: đường dẫn truyền vào, và cùng thư mục project (khi chạy từ app/).
        candidates = [baseline_path,
                      os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                                   "data", "baseline_rules.json")]
        self.baseline = dict(DEFAULT_BASELINE)
        for path in candidates:
            if path and os.path.exists(path):
                try:
                    with open(path, encoding="utf-8") as f:
                        self.baseline.update(json.load(f))
                    self.baseline_path = path
                    break
                except (json.JSONDecodeError, OSError):
                    continue  # File hỏng -> thử ứng viên tiếp theo, cuối cùng vẫn còn default
        else:
            self.baseline_path = None

    # ------------------------------------------------------------------
    def parse_line(self, line):
        """Bóc 1 dòng log thành dict. Trả về None nếu dòng không đúng định dạng."""
        m = LOG_PATTERN.match(line.strip())
        if not m:
            return None
        host, ts_raw, method, resource, _proto, status_raw, bytes_raw = m.groups()
        # bytes "-" (vd: response 304) nghĩa là không có body -> quy về 0 để so sánh số học được
        try:
            status = int(status_raw)
        except ValueError:
            return None
        nbytes = 0 if bytes_raw == "-" else int(bytes_raw) if bytes_raw.isdigit() else 0
        return {"host": host, "timestamp": ts_raw, "method": method,
                "resource": resource or "-",  # dòng hỏng thiếu resource -> gộp chung 1 endpoint "-"
                "status": status, "bytes": nbytes,
                "is_error": status >= 400}  # Response 4xx/5xx coi là lỗi (client/server error)

    # ------------------------------------------------------------------
    def check_line(self, line):
        """Kiểm tra TỨC THÌ 1 dòng log. Trả về dict {parsed, flags} để app hiển thị <0.1s.

        2 rule áp dụng được ở mức 1 dòng:
        - bytes > P99            -> cảnh báo tài nguyên lớn (response to bất thường).
        - status >= 400          -> ghi nhận 1 hit lỗi (nghi vấn scanner khi lặp lại nhiều lần).
        Rule Z-Score cần aggregate theo host nên chỉ áp dụng ở check_file().
        """
        parsed = self.parse_line(line)
        if parsed is None:
            return {"parsed": None, "flags": ["Sai định dạng log (không khớp Regex)"]}
        flags = []
        # Rule 1: response lớn hơn 99% lịch sử -> bất thường về tài nguyên
        if parsed["bytes"] > self.baseline.get("p99", float("inf")):
            flags.append(f"Tài nguyên lớn: bytes={parsed['bytes']} vượt P99={self.baseline['p99']:.0f}")
        # Rule 2: status lỗi -> có thể là dò quét; cần nhiều hit lỗi mới kết luận (xem check_file)
        if parsed["is_error"]:
            flags.append(f"Response lỗi {parsed['status']} trên {parsed['resource']} (theo dõi scanner)")
        if not flags:
            flags.append("Bình thường (không vi phạm ngưỡng nào)")
        return {"parsed": parsed, "flags": flags}

    # ------------------------------------------------------------------
    def check_file(self, lines, z_source="baseline"):
        """Kiểm tra HÀNG LOẠT dòng log (file upload). Gom theo host rồi áp cả 3 rule.

        - z_source="baseline" (mặc định): dùng mu/sigma HỌC TỪ DỮ LIỆU LỊCH SỬ
          (11,9 triệu dòng / ~35 ngày) -> giữ nguyên kết quả demo đã verify.
        - z_source="local": dùng mu/sigma TÍNH TỪ CHÍNH FILE này upload lên.
          Dùng khi file không cùng thang thời gian với baseline (baseline được tính
          trên toàn bộ lịch sử nên số request/host của 1 file ngắn sẽ lệch_bias).

        Công thức: Z = (số request của host - mu) / sigma, gắn cờ nếu Z > z_threshold.

        Trả về tuple (alerts, summary):
        - alerts: list host vi phạm, host nguy hiểm nhất (Z cao nhất) lên đầu.
          Mỗi dòng có `z_score` (ngưỡng ĐANG DÙNG) + `z_hist` (baseline) + `z_local` (file).
        - summary: {"total_hosts", "n_alert", "n_clean", "top_clean",
                    "n_lines", "n_dropped", "z_source", "mu", "sigma"}
          - n_lines: số dòng có dữ liệu; n_dropped: số dòng không parse được
            (cần báo ra vì 1 dòng rớt = mất 1 lượt đếm request).
        """
        mu_hist = float(self.baseline.get("mu", 0.0))
        sigma_hist = float(self.baseline.get("sigma", 1.0)) or 1.0  # Tránh chia cho 0
        z_thr = float(self.baseline.get("z_threshold", 3))
        err_thr = float(self.baseline.get("error_rate_threshold", 0.5))
        p99 = float(self.baseline.get("p99", float("inf")))

        # Gom thống kê theo host: đếm request, đếm lỗi, bytes lớn nhất, tập endpoint
        per_host = {}
        n_lines = 0     # dòng parse được (đã bỏ dòng trống)
        n_dropped = 0   # dòng KHÔNG parse được (regex không khớp) — phải báo cho user
        for line in lines:
            if not line.strip():
                continue  # Bỏ qua dòng trống trong file upload
            p = self.parse_line(line)
            if p is None:
                n_dropped += 1
                continue  # Bỏ qua dòng sai format, không để 1 dòng hỏng làm hỏng cả file
            n_lines += 1
            h = per_host.setdefault(p["host"], {"requests": 0, "errors": 0, "max_bytes": 0,
                                                "endpoints": set(), "samples": []})
            h["requests"] += 1
            h["errors"] += 1 if p["is_error"] else 0
            h["max_bytes"] = max(h["max_bytes"], p["bytes"])
            h["endpoints"].add(p["resource"])
            if len(h["samples"]) < 3:
                h["samples"].append(line.strip()[:120])  # Giữ vài dòng mẫu để hiển thị

        # mu/sigma TÍNH TỪ FILE (dùng cho z_source="local" và luôn hiển thị để đối chiếu)
        reqs = [h["requests"] for h in per_host.values()]
        if len(reqs) >= 2:
            mu_loc = sum(reqs) / len(reqs)
            sigma_loc = math.sqrt(sum((r - mu_loc) ** 2 for r in reqs) / (len(reqs) - 1))
        else:
            mu_loc, sigma_loc = 0.0, 1.0
        sigma_loc = sigma_loc if sigma_loc > 0 else 1.0
        use_local = (z_source == "local")
        mu, sigma = (mu_loc, sigma_loc) if use_local else (mu_hist, sigma_hist)

        # Áp 3 rule trên mỗi host đã gom
        alerts = []
        clean = []
        for host, h in per_host.items():
            error_rate = h["errors"] / h["requests"] if h["requests"] else 0.0
            z_hist = (h["requests"] - mu_hist) / sigma_hist   # ngưỡng từ baseline lịch sử
            z_local = (h["requests"] - mu_loc) / sigma_loc    # ngưỡng tính từ chính file này
            z = (h["requests"] - mu) / sigma                  # ngưỡng ĐANG DÙNG (theo z_source)
            flags = []
            # Rule 1 — Traffic cao: số request vượt xa mặt bằng chung (Z > 3)
            if z > z_thr:
                flags.append(f"Traffic cao (Z={z:.2f} > {z_thr}, {h['requests']} requests)")
            # Rule 2 — Tài nguyên lớn: response lớn nhất của host vượt P99 lịch sử
            if h["max_bytes"] > p99:
                flags.append(f"Tài nguyên lớn (max_bytes={h['max_bytes']} > P99={p99:.0f})")
            # Rule 3 — Nghi scanner: hơn 50% request trả về lỗi (thử sai đường dẫn / lỗ hổng)
            if error_rate > err_thr:
                flags.append(f"Nghi vấn scanner (error_rate={error_rate:.0%} > {err_thr:.0%})")
            row = {"host": host, "requests": h["requests"],
                   "z_score": round(z, 2), "z_hist": round(z_hist, 2), "z_local": round(z_local, 2),
                   "error_rate": round(error_rate, 3),
                   "max_bytes": h["max_bytes"],
                   "unique_endpoints": len(h["endpoints"])}
            if flags:
                row["flags"] = "; ".join(flags)
                alerts.append(row)
            else:
                # Host sạch: giữ lại để đối chứng với bảng vi phạm
                clean.append(row)
        # Sắp xếp host nguy hiểm nhất (Z cao nhất) lên đầu bảng
        alerts.sort(key=lambda r: r["z_score"], reverse=True)
        # Host sạch sort requests giảm dần (host "ồn ào" nhất mà vẫn sạch lên đầu)
        clean.sort(key=lambda r: r["requests"], reverse=True)
        summary = {"total_hosts": len(per_host), "n_alert": len(alerts),
                   "n_clean": len(clean), "top_clean": clean[:10],
                   "n_lines": n_lines, "n_dropped": n_dropped,
                   "z_source": "local" if use_local else "baseline",
                   "mu": round(mu, 3), "sigma": round(sigma, 3)}
        return alerts, summary
