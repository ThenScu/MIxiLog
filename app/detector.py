# -*- coding: utf-8 -*-
"""Logic kiểm tra log realtime / upload file dựa trên ngưỡng baseline có sẵn.

- Chỉ dùng thư viện chuẩn (re, json, os) để module nhẹ, import nhanh (<0.1s),
  Streamlit gọi không bị trễ.
- Đọc ngưỡng từ `data/baseline_rules.json` do pipeline Spark xuất ra.
  Nếu file chưa tồn tại (chưa chạy pipeline), tự dùng ngưỡng mặc định để không crash.
"""

import json
import os
import re

# --- Regex bóc tách 1 dòng log (giải thích chi tiết từng group trong spark_pipeline.py) ---
# Dùng chung 1 pattern cho cả 2 định dạng: NASA Common Log và E-commerce Combined Log,
# vì phần mở rộng của Combined Log chỉ nối thêm ở cuối dòng nên regex vẫn khớp.
LOG_PATTERN = re.compile(r'^(\S+) \S+ \S+ \[([^\]]+)\] "(\S+) (\S+) \S+" (\d{3}) (\S+)')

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
        host, ts_raw, method, resource, status_raw, bytes_raw = m.groups()
        # bytes "-" (vd: response 304) nghĩa là không có body -> quy về 0 để so sánh số học được
        try:
            status = int(status_raw)
        except ValueError:
            return None
        nbytes = 0 if bytes_raw == "-" else int(bytes_raw) if bytes_raw.isdigit() else 0
        return {"host": host, "timestamp": ts_raw, "method": method,
                "resource": resource, "status": status, "bytes": nbytes,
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
    def check_file(self, lines):
        """Kiểm tra HÀNG LOẠT dòng log (file upload). Gom theo host rồi áp cả 3 rule.

        Công thức Z-Score dùng lại đúng ngưỡng học từ lịch sử:
            Z = (số request của host trong file - mu) / sigma, gắn cờ nếu Z > 3.

        Trả về tuple (alerts, summary):
        - alerts: list host vi phạm (như cũ) — host nguy hiểm nhất (Z cao nhất) lên đầu.
        - summary: dict {"total_hosts", "n_alert", "n_clean", "top_clean"} với top_clean
          là 10 host SẠCH (không vi phạm rule nào), sort requests giảm dần.
        """
        mu = float(self.baseline.get("mu", 0.0))
        sigma = float(self.baseline.get("sigma", 1.0)) or 1.0  # Tránh chia cho 0
        z_thr = float(self.baseline.get("z_threshold", 3))
        err_thr = float(self.baseline.get("error_rate_threshold", 0.5))
        p99 = float(self.baseline.get("p99", float("inf")))

        # Gom thống kê theo host: đếm request, đếm lỗi, bytes lớn nhất, tập endpoint
        per_host = {}
        for line in lines:
            if not line.strip():
                continue  # Bỏ qua dòng trống trong file upload
            p = self.parse_line(line)
            if p is None:
                continue  # Bỏ qua dòng sai format, không để 1 dòng hỏng làm hỏng cả file
            h = per_host.setdefault(p["host"], {"requests": 0, "errors": 0, "max_bytes": 0,
                                                "endpoints": set(), "samples": []})
            h["requests"] += 1
            h["errors"] += 1 if p["is_error"] else 0
            h["max_bytes"] = max(h["max_bytes"], p["bytes"])
            h["endpoints"].add(p["resource"])
            if len(h["samples"]) < 3:
                h["samples"].append(line.strip()[:120])  # Giữ vài dòng mẫu để hiển thị

        # Áp 3 rule trên mỗi host đã gom
        alerts = []
        clean = []
        for host, h in per_host.items():
            error_rate = h["errors"] / h["requests"] if h["requests"] else 0.0
            z = (h["requests"] - mu) / sigma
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
            if flags:
                alerts.append({"host": host, "requests": h["requests"],
                               "z_score": round(z, 2), "error_rate": round(error_rate, 3),
                               "max_bytes": h["max_bytes"],
                               "unique_endpoints": len(h["endpoints"]),
                               "flags": "; ".join(flags)})
            else:
                # Host sạch: giữ lại để đối chứng với bảng vi phạm
                clean.append({"host": host, "requests": h["requests"],
                              "z_score": round(z, 2), "error_rate": round(error_rate, 3),
                              "max_bytes": h["max_bytes"],
                              "unique_endpoints": len(h["endpoints"])})
        # Sắp xếp host nguy hiểm nhất (Z cao nhất) lên đầu bảng
        alerts.sort(key=lambda r: r["z_score"], reverse=True)
        # Host sạch sort requests giảm dần (host "ồn ào" nhất mà vẫn sạch lên đầu)
        clean.sort(key=lambda r: r["requests"], reverse=True)
        summary = {"total_hosts": len(per_host), "n_alert": len(alerts),
                   "n_clean": len(clean), "top_clean": clean[:10]}
        return alerts, summary
