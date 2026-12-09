#!/usr/bin/env python3
"""Tong hop ket qua thu nghiem thanh bang CSV va bieu do PNG cho Chuong 4.

Cach dung:
    python3 experiments/summarize.py                 # doc ~/prj2-ketqua
    python3 experiments/summarize.py /duong/dan/khac
Ket qua ghi vao <thu-muc-ket-qua>/tong-hop/.
Can matplotlib: sudo apt install -y python3-matplotlib

Ban 4 (17/11): them nhom 5 (sau mo hinh deploy): bang-mo-hinh.csv va hinh-sau-mo-hinh.png.
"""
import csv
import gzip
import json
import statistics
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.ticker import MaxNLocator  # noqa: E402

RESULTS = Path(sys.argv[1]) if len(sys.argv) > 1 else Path.home() / "prj2-ketqua"
OUT = RESULTS / "tong-hop"
SLOW_MS = 500          # request cham hon nguong nay tinh la bi anh huong
BEFORE, AFTER = 5, 30  # cua so dem: tu T1 - 5 giay den Tket-thuc + 30 giay
HIGH_LOAD = (240, 540)  # p1: giay tinh tu luc bat k6, doan tai gap 5 lan

# Mau: canary/ban moi la doi tuong chinh (xanh), rolling/ban cu la doi chung (xam)
BLUE, GREY = "#2a78d6", "#898781"
INK, INK2, GRID, AXIS = "#0b0b0b", "#52514e", "#e1e0d9", "#c3c2b7"
plt.rcParams.update({
    "font.family": "DejaVu Sans", "font.size": 10, "axes.edgecolor": AXIS, "axes.labelcolor": INK2,
    "xtick.color": INK2, "ytick.color": INK2, "axes.spines.top": False, "axes.spines.right": False,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.8, "axes.axisbelow": True,
    "figure.dpi": 200, "savefig.bbox": "tight", "text.color": INK,
})

NAMES = {
    "c1-tot": "Canary, bản tốt", "c2-5xx": "Canary, lỗi 5xx", "c3-cham": "Canary, bản chậm",
    "c4-code": "Canary, lỗi qua CI", "c5-nhe": "Canary, lỗi nhẹ 3%", "c6-khongtai": "Canary, không tải",
    "c6b-khongtai-cu": "Canary, không tải, template cũ", "r1-tot": "Rolling, bản tốt",
    "r2-5xx": "Rolling, lỗi 5xx", "r3-cham": "Rolling, bản chậm",
    "p1-tai-cao": "Canary, tải tăng gấp 5", "c7-cpu": "Canary, bản ngốn CPU", "c8-ram": "Canary, bản ngốn RAM",
    "d1-strict": "Dữ liệu: v2 không đọc được v1", "d2-v2": "Dữ liệu: v2 đổi định dạng",
    "d0-expand": "Dữ liệu: bước expand", "d3-expand-v2": "Dữ liệu: v2 sau expand",
    "e1-xoa-pod": "Resilience: xoá pod canary", "e2-restart-controller": "Resilience: restart controller",
    "e3-mat-prometheus": "Resilience: mất Prometheus", "e4-rollback-tay": "Rollback tay ở 60%",
    "rc1-tot": "Recreate, bản tốt", "rc2-5xx": "Recreate, lỗi 5xx",
    "bg1-tot": "Blue-Green, bản tốt", "bg2-5xx": "Blue-Green, lỗi 5xx",
    "ab1-tot": "A/B, bản tốt ở nhánh B", "ab2-5xx": "A/B, lỗi 5xx ở nhánh B",
    "sh1-tot": "Shadow, bản tốt nhận bản sao", "sh2-5xx": "Shadow, lỗi 5xx nhận bản sao",
}
# Nhom 5: moi mo hinh mot cap kich ban (ban tot, ban loi 5xx); canary va Rolling lay tu nhom 1
MODELS = [("Canary", "c1-tot", "c2-5xx"), ("Rolling Update", "r1-tot", "r2-5xx"),
          ("Recreate", "rc1-tot", "rc2-5xx"), ("Blue-Green", "bg1-tot", "bg2-5xx"),
          ("A/B testing", "ab1-tot", "ab2-5xx"), ("Shadow", "sh1-tot", "sh2-5xx")]
DEFAULT_HASH_LABEL = {"canary": "rollouts_pod_template_hash", "bluegreen": "rollouts_pod_template_hash"}


def diff(m, a, b):
    return round(m[b] - m[a], 1) if m.get(a) and m.get(b) else None


def read_k6(run_dir):
    """Tra ve (request, du_lieu_sai). Request: (thoi diem giay, ms, that bai?, nhan name)."""
    path = run_dir / "k6.csv.gz"
    reqs, wrong = [], []
    if not path.exists():
        return reqs, wrong
    with gzip.open(path, "rt", newline="") as f:
        for r in csv.DictReader(f):
            if r["metric_name"] == "http_req_duration":
                reqs.append((int(r["timestamp"]) / 1000, float(r["metric_value"]),
                             r["expected_response"] != "true", r.get("name", "")))
            elif r["metric_name"] == "du_lieu_sai":
                wrong.append(int(r["timestamp"]) / 1000)
    return reqs, wrong


def prom_avg(prom, name, label, value, lo, hi):
    """Trung binh mot chuoi Prometheus (theo nhan phien ban) trong khoang [lo, hi]."""
    for s in prom.get(name, []):
        if s["metric"].get(label) == value:
            v = [float(y) for x, y in s["values"] if lo <= float(x) <= hi and y not in ("NaN", "+Inf")]
            return statistics.mean(v) if v else None
    return None


def prom_series(prom, name, label, value):
    for s in prom.get(name, []):
        if s["metric"].get(label) == value:
            return [(float(x), float(y)) for x, y in s["values"] if y not in ("NaN", "+Inf")]
    return []


def prom_values(prom, name):
    """Chuoi Prometheus khong co nhan (cac truy van tong cua namespace)."""
    series = prom.get(name) or []
    if not series:
        return []
    return [(float(x), float(y)) for x, y in series[0]["values"] if y not in ("NaN", "+Inf")]


def longest_outage(win):
    """So giay lien tiep dai nhat ma moi request deu loi. Khoang trong toi 5 giay
    (request treo den timeout) giua hai giay loi duoc tinh vao cung mot dot."""
    per = {}
    for t, _, bad, _ in win:
        tot, hit = per.get(int(t), (0, 0))
        per[int(t)] = (tot + 1, hit + (1 if bad else 0))
    best = cur = 0
    prev = None
    for sec in sorted(per):
        tot, hit = per[sec]
        if hit == tot:
            cur = cur + (sec - prev) if prev is not None and sec - prev <= 5 else 1
            prev = sec
            best = max(best, cur)
        else:
            cur, prev = 0, None
    return best


def analyse(run_dir):
    m = json.loads((run_dir / "meta.json").read_text())
    end = m.get("t_restore") or m.get("t_done") or m.get("t_pause") or m.get("t_k6_stop")
    row = {
        "kich_ban": m["kich_ban"], "lan": m["lan"], "ket_qua": m.get("ket_qua"),
        "tag_moi": m.get("tag_moi"),
        "ci_s": diff(m, "t0", "t_bot"),
        "gitops_s": diff(m, "t_bot", "t1") if m.get("t_bot") else diff(m, "t0", "t1"),
        "phat_hien_s": diff(m, "t1", "t_detect"),
        "khoi_phuc_s": diff(m, "t1", "t_restore"),
        "tam_dung_s": diff(m, "t1", "t_pause"),
        "trien_khai_s": diff(m, "t0", "t_done"),
        "len_100_s": diff(m, "t0", "t_full") if m.get("t_full") else diff(m, "t0", "t_done"),
        "pod_toi_da": m.get("pod_toi_da"),
        "tiem_loi_s": diff(m, "t1", "t_fault"),
    }
    reqs, wrong = read_k6(run_dir)
    series = []
    if reqs and m.get("t1") and end:
        lo, hi = m["t1"] - BEFORE, end + AFTER
        win = [r for r in reqs if lo <= r[0] <= hi]
        failed = sum(1 for r in win if r[2])
        slow = sum(1 for r in win if not r[2] and r[1] > SLOW_MS)
        row.update({
            "request_cua_so": len(win), "request_loi": failed, "request_cham": slow,
            "ti_le_anh_huong_pct": round(100 * (failed + slow) / len(win), 2) if win else None,
            "loi_truoc_T1": sum(1 for r in reqs if r[0] < lo and (r[2] or r[1] > SLOW_MS)),
            "mat_dich_vu_s": longest_outage(win),
        })
        if m.get("header_pct"):
            grp = [r for r in win if r[3] == "root-b"]
            row["request_nhom_b"] = len(grp)
            row["loi_nhom_b"] = sum(1 for r in grp if r[2] or r[1] > SLOW_MS)
        bins = {}
        for t, ms, bad, _ in reqs:
            k = int((t - m["t1"]) // 5) * 5
            tot, hit = bins.get(k, (0, 0))
            bins[k] = (tot + 1, hit + (1 if bad or ms > SLOW_MS else 0))
        series = [(k, 100 * h / n) for k, (n, h) in sorted(bins.items())]
    if m["kich_ban"].startswith("d") and m.get("t1"):
        cut = m.get("t_rb") or (m.get("t_restore") if m.get("ket_qua") == "abort" else None)
        row["du_lieu_sai"] = len(wrong)
        row["sai_truoc_rollback"] = sum(1 for t in wrong if cut is None or t < cut)
        row["sai_sau_rollback"] = sum(1 for t in wrong if cut is not None and t >= cut)
    prom_file = run_dir / "prom.json"
    if prom_file.exists() and m.get("t1"):
        prom = json.loads(prom_file.read_text())
        k_lo = m.get("t_k6_start") or m["t1"] - 60
        k_hi = m.get("t_k6_stop") or (end or m["t1"]) + 60
        for key, metric, scale in (("cpu", "ns_cpu", 1000), ("ram", "ns_ram", 1 / 1048576)):
            vals = prom_values(prom, metric)
            base = [y for x, y in vals if k_lo <= x <= m["t1"]]
            peak = [y for x, y in vals if k_lo <= x <= k_hi]
            if base:
                row[f"{key}_nen_{'m' if key == 'cpu' else 'mib'}"] = round(statistics.median(base) * scale, 1)
            if peak:
                row[f"{key}_dinh_{'m' if key == 'cpu' else 'mib'}"] = round(max(peak) * scale, 1)
        if row.get("ram_dinh_mib") is not None and row.get("ram_nen_mib") is not None:
            row["ram_them_mib"] = round(row["ram_dinh_mib"] - row["ram_nen_mib"], 1)
        if row.get("pod_toi_da") is None:
            pods = [y for x, y in prom_values(prom, "ns_pod") if k_lo <= x <= k_hi]
            row["pod_toi_da"] = int(max(pods)) if pods else None
        # Loi 5xx cua ban moi nhin tu phia he thong (Shadow: nguoi dung khong thay)
        label = m.get("hash_label") or DEFAULT_HASH_LABEL.get(m.get("app"), "pod_template_hash")
        if m.get("hash_moi") and end:
            pts = [y for x, y in prom_series(prom, "loi5xx", label, m["hash_moi"]) if m["t1"] <= x <= end + AFTER]
            row["loi_v2_he_thong"] = round(sum(pts) * 15) if pts else 0
    if prom_file.exists() and m.get("app") == "canary" and m.get("hash_moi") and m.get("t1"):
        prom = json.loads(prom_file.read_text())
        new, old = m["hash_moi"], m["hash_cu"]
        if m["kich_ban"] == "p1-tai-cao" and m.get("t_k6_start"):
            lo, hi = m["t_k6_start"] + HIGH_LOAD[0], m["t_k6_start"] + HIGH_LOAD[1]
        else:
            lo, hi = m["t1"] + 30, end or m["t1"] + 120
        lab = "rollouts_pod_template_hash"
        for key, metric, label, h, scale in (
                ("p95_moi_ms", "p95", lab, new, 1000), ("p95_cu_ms", "p95", lab, old, 1000),
                ("cpu_moi_m", "cpu", "hash", new, 1000), ("cpu_cu_m", "cpu", "hash", old, 1000),
                ("ram_moi_mib", "ram", "hash", new, 1 / 1048576), ("ram_cu_mib", "ram", "hash", old, 1 / 1048576)):
            v = prom_avg(prom, metric, label, h, lo, hi)
            row[key] = round(v * scale, 1) if v is not None else None
        if m["kich_ban"] == "p1-tai-cao" and reqs:
            peak = [r for r in reqs if lo <= r[0] <= hi]
            if peak:
                row["rps_dinh"] = round(len(peak) / (hi - lo), 1)
                row["k6_p95_ms"] = round(sorted(r[1] for r in peak)[int(0.95 * len(peak))], 1)
    return row, m, series, wrong


def vn(x, digits=0):
    """So kieu Viet Nam: dau phay thap phan."""
    return f"{x:.{digits}f}".replace(".", ",")


def fmt(values, digits=0):
    v = [x for x in values if x is not None]
    if not v:
        return ""
    if len(v) == 1:
        return vn(v[0], digits)
    return (f"{vn(statistics.mean(v), digits)} ± {vn(statistics.stdev(v), digits)} "
            f"({vn(min(v), digits)}–{vn(max(v), digits)})")


def write_tables(rows):
    OUT.mkdir(parents=True, exist_ok=True)
    cols = list(dict.fromkeys(k for r in rows for k in r))
    with open(OUT / "bang-chi-tiet.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        w.writerows(rows)
    metrics = ["ci_s", "gitops_s", "phat_hien_s", "khoi_phuc_s", "trien_khai_s", "tiem_loi_s",
               "request_loi", "request_cham", "ti_le_anh_huong_pct", "du_lieu_sai", "sai_sau_rollback",
               "p95_moi_ms", "p95_cu_ms", "cpu_moi_m", "cpu_cu_m", "ram_moi_mib", "ram_cu_mib",
               "len_100_s", "mat_dich_vu_s", "pod_toi_da", "cpu_dinh_m", "ram_them_mib", "loi_v2_he_thong",
               "request_nhom_b", "loi_nhom_b"]
    metrics = [k for k in metrics if any(r.get(k) is not None for r in rows)]
    with open(OUT / "bang-tong-hop.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["kich_ban", "mo_ta", "so_lan", "ket_qua"] + metrics)
        for name in NAMES:
            rs = [r for r in rows if r["kich_ban"] == name]
            if not rs:
                continue
            outcomes = {}
            for r in rs:
                outcomes[r["ket_qua"]] = outcomes.get(r["ket_qua"], 0) + 1
            w.writerow([name, NAMES[name], len(rs), ", ".join(f"{k} {v}/{len(rs)}" for k, v in outcomes.items())]
                       + [fmt([r.get(k) for r in rs], 1 if k.endswith(("_pct", "_ms", "_m", "_mib")) else 0)
                          for k in metrics])


def values(rows, name, key):
    return [r[key] for r in rows if r["kich_ban"] == name and r.get(key) is not None]


def strip(ax, x, vals, color, label_fmt="{:.0f}"):
    """Moi lan chay mot cham, vach ngang la gia tri trung binh."""
    if not vals:
        return
    n = len(vals)
    xs = [x + (i - (n - 1) / 2) * 0.05 for i in range(n)]
    ax.scatter(xs, vals, s=36, color=color, edgecolor="white", linewidth=1.5, zorder=3)
    mean = statistics.mean(vals)
    ax.plot([x - 0.18, x + 0.18], [mean, mean], color=INK, linewidth=2, zorder=4)
    ax.annotate(label_fmt.format(mean), (x + 0.22, mean), va="center", fontsize=9, color=INK)


def fig_impact(rows):
    pairs = [("Bản lỗi 5xx", "c2-5xx", "r2-5xx"), ("Bản chậm", "c3-cham", "r3-cham")]
    pairs = [p for p in pairs if values(rows, p[1], "request_loi") and values(rows, p[2], "request_loi")]
    if not pairs:
        return
    fig, ax = plt.subplots(figsize=(7, 4))
    affected = lambda name: [r["request_loi"] + r["request_cham"] for r in rows
                             if r["kich_ban"] == name and r.get("request_loi") is not None]
    for i, (_, c, r) in enumerate(pairs):
        strip(ax, i * 1.4, affected(c), BLUE)
        strip(ax, i * 1.4 + 0.6, affected(r), GREY)
    ax.set_xticks([v for i in range(len(pairs)) for v in (i * 1.4, i * 1.4 + 0.6)])
    ax.set_xticklabels([t for p in pairs for t in ("Canary", "Rolling")])
    for i, p in enumerate(pairs):
        ax.annotate(p[0], (i * 1.4 + 0.3, -0.16), xycoords=("data", "axes fraction"), ha="center",
                    fontsize=10, fontweight="bold", color=INK)
    ax.set_xlim(-0.4, (len(pairs) - 1) * 1.4 + 1.1)
    ax.set_ylim(bottom=0)
    ax.set_ylabel("Request bị ảnh hưởng mỗi lần (lỗi + chậm > 500 ms)")
    ax.grid(axis="x", visible=False)
    c, r = pairs[0][1], pairs[0][2]
    ratio = statistics.mean(affected(r)) / max(statistics.mean(affected(c)), 1)
    ax.set_title(f"{pairs[0][0]}: canary để lọt ít hơn Rolling Update {ratio:.0f} lần", loc="left",
                 fontsize=12, fontweight="bold")
    fig.text(0.0, -0.08, "Chấm: từng lần chạy. Vạch đen: trung bình. Tải 20 request/giây; "
             "Rolling Update được rollback tay sau 300 giây.", fontsize=8, color=INK2)
    fig.savefig(OUT / "hinh-anh-huong.png")
    plt.close(fig)


def fig_timeline(runs):
    c = runs.get(("c2-5xx", 1))
    r = runs.get(("r2-5xx", 1))
    if not c or not r or not c[1] or not r[1]:
        return
    fig, ax = plt.subplots(figsize=(7.5, 3.6))
    for (meta, series, _), color, name in ((c, BLUE, "Canary"), (r, GREY, "Rolling Update")):
        xs = [k for k, _ in series if -60 <= k <= 480]
        ys = [v for k, v in series if -60 <= k <= 480]
        ax.plot(xs, ys, color=color, linewidth=2, label=name, solid_capstyle="round")
    cm, rm = c[0], r[0]
    marks = [(cm.get("t_restore"), cm, BLUE, "canary abort tự động"),
             (rm.get("t_rb"), rm, GREY, "người trực git revert"),
             (rm.get("t_restore"), rm, GREY, "Rolling khôi phục xong")]
    for i, (t, meta, color, text) in enumerate(marks):
        if t:
            x = t - meta["t1"]
            ax.axvline(x, color=color, linewidth=1, linestyle=(0, (3, 3)))
            ax.annotate(f"{text}: {x:.0f} s", (x + 4, 0.97 - 0.09 * i), xycoords=("data", "axes fraction"),
                        va="top", fontsize=8, color=INK2)
    peak = max([v for _, v in c[1]] + [v for _, v in r[1]] + [10])
    ax.set_xlim(-60, 480)
    ax.set_ylim(0, min(100, (int(peak * 1.5) // 10 + 1) * 10))
    ax.set_xlabel("Giây tính từ lúc cụm nhận phiên bản mới (T1)")
    ax.set_ylabel("% request bị ảnh hưởng (ô 5 giây)")
    ax.legend(frameon=False, loc="center right")
    if cm.get("t_restore") and rm.get("t_restore"):
        ax.set_title(f"Canary rút bản lỗi sau {cm['t_restore'] - cm['t1']:.0f} s, Rolling Update giữ lỗi "
                     f"đến {rm['t_restore'] - rm['t1']:.0f} s", loc="left", fontsize=12, fontweight="bold")
    fig.savefig(OUT / "hinh-dong-thoi-gian.png")
    plt.close(fig)


def fig_deploy_time(rows):
    c, r = values(rows, "c1-tot", "trien_khai_s"), values(rows, "r1-tot", "trien_khai_s")
    if not c or not r:
        return
    fig, ax = plt.subplots(figsize=(7, 2.2))
    ax.grid(axis="y", visible=False)
    for y, vals, color in ((1, [v / 60 for v in c], BLUE), (0, [v / 60 for v in r], GREY)):
        mean = statistics.mean(vals)
        ax.barh(y, mean, height=0.22, color=color)
        ax.scatter(vals, [y] * len(vals), s=24, color=INK, zorder=3)
        ax.annotate(f"{vn(mean, 1)} phút", (max(vals), y), xytext=(8, 0), textcoords="offset points",
                    va="center", fontsize=9, color=INK)
    ax.set_yticks([1, 0])
    ax.set_yticklabels(["Canary 4 bước", "Rolling Update"])
    ax.set_xlim(left=0)
    ax.set_xlabel("Thời gian từ lúc push đến khi bản tốt nhận 100% traffic (phút)")
    ax.set_title(f"Cái giá của an toàn: canary chậm hơn {statistics.mean(c) / statistics.mean(r):.0f} lần "
                 "với bản tốt", loc="left", fontsize=12, fontweight="bold")
    fig.savefig(OUT / "hinh-thoi-gian-trien-khai.png")
    plt.close(fig)


def fig_detection(rows):
    # Gia tri tinh tu cau hinh: initialDelay 60 s, interval 30 s, failureLimit 1,
    # thu lai sau loi moi 10 s, consecutiveErrorLimit 4, inconclusiveLimit 0
    theory = {"c2-5xx": 90, "c3-cham": 90, "c4-code": 90, "c7-cpu": 90, "c8-ram": 90,
              "c6-khongtai": 60, "c6b-khongtai-cu": 100, "e3-mat-prometheus": 100}
    items = [n for n in theory if values(rows, n, "phat_hien_s")]
    if not items:
        return
    fig, ax = plt.subplots(figsize=(7, 0.55 * len(items) + 1.6))
    ax.grid(axis="y", visible=False)
    allv = []
    for y, name in enumerate(reversed(items)):
        vals = values(rows, name, "phat_hien_s")
        allv += vals
        ax.scatter([theory[name]], [y], s=60, marker="D", facecolor="white", edgecolor=INK2, linewidth=1.2,
                   zorder=2, label="tính từ cấu hình" if y == 0 else None)
        ax.scatter(vals, [y] * len(vals), s=36, color=BLUE, edgecolor="white", linewidth=1.5, zorder=3,
                   label="đo được, từng lần" if y == 0 else None)
        ax.annotate(f"{statistics.mean(vals):.0f} s", (max(vals + [theory[name]]), y), xytext=(10, 0),
                    textcoords="offset points", va="center", fontsize=9, color=INK)
    ax.set_yticks(range(len(items)))
    ax.set_yticklabels([NAMES[n] for n in reversed(items)])
    ax.set_xlim(0, max(allv + [100]) * 1.2)
    ax.set_ylim(-0.6, len(items) - 0.4)
    ax.legend(frameon=False, loc="lower right", fontsize=8)
    ax.set_xlabel("Giây từ T1 đến lúc phân tích ra quyết định (abort hoặc tạm dừng)")
    ax.set_title(f"Phân tích ra quyết định sau {min(allv):.0f}–{max(allv):.0f} giây, sát giá trị tính trước",
                 loc="left", fontsize=12, fontweight="bold")
    fig.savefig(OUT / "hinh-phat-hien.png")
    plt.close(fig)


def fig_load(runs, rows):
    run = runs.get(("p1-tai-cao", 1))
    if not run or not (RESULTS / "p1-tai-cao" / "lan-1" / "prom.json").exists():
        return
    meta = run[0]
    prom = json.loads((RESULTS / "p1-tai-cao" / "lan-1" / "prom.json").read_text())
    reqs, _ = read_k6(RESULTS / "p1-tai-cao" / "lan-1")
    if not reqs or not meta.get("hash_moi"):
        return
    t0 = meta["t1"]
    fig, (top, bot) = plt.subplots(2, 1, figsize=(7.5, 4.6), sharex=True, gridspec_kw={"height_ratios": [1, 1.6]})
    bins = {}
    for t, _, _, _ in reqs:
        k = int((t - t0) // 10) * 10
        bins[k] = bins.get(k, 0) + 1
    xs = sorted(bins)
    top.fill_between([x / 60 for x in xs], [bins[x] / 10 for x in xs], color=GREY, alpha=0.35, linewidth=0)
    top.plot([x / 60 for x in xs], [bins[x] / 10 for x in xs], color=GREY, linewidth=1.5)
    top.set_ylabel("request/giây")
    top.set_ylim(bottom=0)
    for h, color, name in ((meta["hash_moi"], BLUE, "bản mới (canary)"), (meta["hash_cu"], GREY, "bản cũ (stable)")):
        s = prom_series(prom, "p95", "rollouts_pod_template_hash", h)
        bot.plot([(x - t0) / 60 for x, _ in s], [y * 1000 for _, y in s], color=color, linewidth=2, label=name)
    bot.set_ylabel("p95 (ms)")
    bot.set_ylim(bottom=0)
    bot.set_xlabel("Phút tính từ T1")
    bot.legend(frameon=False, loc="lower right")
    r = next((x for x in rows if x["kich_ban"] == "p1-tai-cao" and x["lan"] == 1), {})
    if r.get("p95_moi_ms") is not None and r.get("p95_cu_ms") is not None:
        top.set_title(f"Ở {vn(r.get('rps_dinh') or 0)} request/giây, p95 bản mới {vn(r['p95_moi_ms'])} ms, "
                      f"bản cũ {vn(r['p95_cu_ms'])} ms", loc="left", fontsize=12, fontweight="bold")
    fig.savefig(OUT / "hinh-tai-cao.png")
    plt.close(fig)


def fig_data(runs):
    names = [n for n in ("d1-strict", "d2-v2", "d3-expand-v2") if (n, 1) in runs]
    if not names:
        return
    fig, axes = plt.subplots(len(names), 1, figsize=(7.5, 1.7 * len(names) + 0.8), sharex=True, squeeze=False)
    totals = {}
    for ax, name in zip(axes[:, 0], names):
        meta, _, wrong = runs[(name, 1)]
        totals[name] = len(wrong)
        bins = {}
        for t in wrong:
            k = int((t - meta["t1"]) // 10) * 10
            bins[k] = bins.get(k, 0) + 1
        ax.bar([k + 5 for k in bins], list(bins.values()), width=8, color=BLUE)
        level = 0.95
        for key, text in (("t_abort", "abort"), ("t_done", "lên 100%"), ("t_rb", "rollback")):
            if meta.get(key):
                x = meta[key] - meta["t1"]
                ax.axvline(x, color=INK2, linewidth=1, linestyle=(0, (3, 3)))
                ax.annotate(text, (x + 4, level), xycoords=("data", "axes fraction"), va="top", fontsize=8,
                            color=INK2)
                level -= 0.2
        ax.set_ylim(0, max([3] + list(bins.values())) * 1.25)
        ax.yaxis.set_major_locator(MaxNLocator(integer=True, nbins=4))
        ax.set_ylabel("đọc sai\n/10 giây", fontsize=8)
        ax.annotate(f"{NAMES[name]}: {len(wrong)} lần", (0.0, 1.04), xycoords="axes fraction", fontsize=9,
                    fontweight="bold", color=INK)
    axes[-1, 0].set_xlabel("Giây tính từ T1")
    d2, d3 = totals.get("d2-v2"), totals.get("d3-expand-v2")
    title = "Dữ liệu sai trả về mã 200, nên phân tích canary không thấy"
    if d2 is not None and d3 is not None:
        title = f"Không có expand: {d2} lần đọc sai; có expand: {d3} lần"
    fig.suptitle(title, x=0.01, ha="left", fontsize=12, fontweight="bold")
    fig.savefig(OUT / "hinh-du-lieu.png")
    plt.close(fig)


def write_models_table(rows):
    """Nhom 5: moi mo hinh mot dong, cot lay tu lan ban tot va lan ban loi 5xx."""
    good_cols = [("len_100_s", 0), ("mat_dich_vu_s", 0), ("request_loi", 0), ("pod_toi_da", 0),
                 ("cpu_dinh_m", 1), ("ram_them_mib", 1)]
    bad_cols = [("khoi_phuc_s", 0), ("ti_le_anh_huong_pct", 1), ("request_loi", 0), ("mat_dich_vu_s", 0),
                ("loi_v2_he_thong", 0)]
    present = [m for m in MODELS if any(r["kich_ban"] in m[1:] for r in rows)]
    if not present:
        return
    with open(OUT / "bang-mo-hinh.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["mo_hinh", "so_lan_tot", "so_lan_loi", "ket_qua_loi"]
                   + [f"tot_{k}" for k, _ in good_cols] + [f"loi_{k}" for k, _ in bad_cols])
        for label, good, bad in present:
            g = [r for r in rows if r["kich_ban"] == good]
            b = [r for r in rows if r["kich_ban"] == bad]
            outcomes = {}
            for r in b:
                outcomes[r["ket_qua"]] = outcomes.get(r["ket_qua"], 0) + 1
            w.writerow([label, len(g), len(b), ", ".join(f"{k} {v}/{len(b)}" for k, v in outcomes.items())]
                       + [fmt([r.get(k) for r in g], d) for k, d in good_cols]
                       + [fmt([r.get(k) for r in b], d) for k, d in bad_cols])


def fig_models(rows):
    """Nhom 5: sau mo hinh tren nam chi so, moi cham la mot lan chay."""
    present = [m for m in MODELS if values(rows, m[1], "len_100_s") or values(rows, m[2], "khoi_phuc_s")]
    if len(present) < 2:
        return
    panels = [
        ("Mất dịch vụ dài nhất, bản tốt (giây)", 1, "mat_dich_vu_s", "{:.0f}"),
        ("Lên 100% traffic, bản tốt (giây từ push)", 1, "len_100_s", "{:.0f}"),
        ("Pod tối đa cùng lúc, bản tốt", 1, "pod_toi_da", "{:.0f}"),
        ("Request bị ảnh hưởng, bản lỗi (%)", 2, "ti_le_anh_huong_pct", "{:.1f}"),
        ("Khôi phục bản lỗi (giây từ T1)", 2, "khoi_phuc_s", "{:.0f}"),
        ("RAM thêm khi deploy, bản tốt (MiB)", 1, "ram_them_mib", "{:.0f}"),
    ]
    fig, axes = plt.subplots(2, 3, figsize=(10, 0.42 * len(present) * 2 + 2.4), sharey=True)
    ys = list(range(len(present)))[::-1]
    for ax, (title, col, key, lab) in zip(axes.flat, panels):
        allv = []
        for y, m in zip(ys, present):
            vals = values(rows, m[col], key)
            allv += vals
            if not vals:
                continue
            color = BLUE if m[0] == "Canary" else GREY
            ax.scatter(vals, [y] * len(vals), s=26, color=color, edgecolor="white", linewidth=1, zorder=3)
            mean = statistics.mean(vals)
            ax.plot([mean, mean], [y - 0.28, y + 0.28], color=INK, linewidth=2, zorder=4)
            ax.annotate(lab.format(mean).replace(".", ","), (max(vals), y), xytext=(6, 0),
                        textcoords="offset points", va="center", fontsize=8, color=INK)
        ax.set_title(title, loc="left", fontsize=9.5, color=INK)
        ax.set_xlim(0, max(allv + [1]) * 1.3)
        ax.grid(axis="y", visible=False)
        ax.set_yticks(ys)
        ax.set_yticklabels([m[0] for m in present])
        ax.set_ylim(-0.6, len(present) - 0.4)
    blast = {m[0]: statistics.mean(values(rows, m[2], "ti_le_anh_huong_pct"))
             for m in present if values(rows, m[2], "ti_le_anh_huong_pct")}
    title = "Sáu mô hình deploy trên cùng cặp phiên bản"
    if "Canary" in blast:
        others = ", ".join(f"{k} {vn(v, 1)}%" for k, v in blast.items() if k != "Canary")
        title = f"Bản lỗi 5xx: canary ảnh hưởng {vn(blast['Canary'], 1)}% request; {others}"
    fig.suptitle(title, x=0.01, ha="left", fontsize=12, fontweight="bold")
    fig.text(0.0, -0.03, "Chấm: từng lần chạy. Vạch đen: trung bình. Tải 20 request/giây. Rolling Update, Recreate, "
             "A/B được rollback tay sau 300 giây; Shadow gỡ bản mới sau 300 giây.\nA/B và Shadow không tự "
             "hoàn tất phát hành: \"lên 100%\" là lúc nhánh B đủ pod mới, không phải lúc mọi người dùng dùng bản mới.",
             fontsize=7.5, color=INK2)
    fig.tight_layout()
    fig.savefig(OUT / "hinh-sau-mo-hinh.png")
    plt.close(fig)


def main():
    run_dirs = sorted(p.parent for p in RESULTS.glob("*/lan-*/meta.json"))
    if not run_dirs:
        sys.exit(f"Khong thay ket qua nao trong {RESULTS}")
    rows, runs = [], {}
    for d in run_dirs:
        row, meta, series, wrong = analyse(d)
        if row["kich_ban"] not in NAMES:
            print(f"bo qua {d}: kich ban khong co trong danh sach")
            continue
        rows.append(row)
        runs[(row["kich_ban"], row["lan"])] = (meta, series, wrong)
        if row.get("loi_truoc_T1"):
            print(f"canh bao: {d} co {row['loi_truoc_T1']} request loi/cham truoc T1, xem lai lan nay")
        if row["ket_qua"] in (None, "qua-gio", "bi-dung"):
            print(f"canh bao: {d} ket thuc bat thuong ({row['ket_qua']}), nen chay lai")
    rows.sort(key=lambda r: (list(NAMES).index(r["kich_ban"]), r["lan"]))
    write_tables(rows)
    write_models_table(rows)
    fig_impact(rows)
    fig_timeline(runs)
    fig_deploy_time(rows)
    fig_detection(rows)
    fig_load(runs, rows)
    fig_data(runs)
    fig_models(rows)
    print(f"Da ghi {len(rows)} lan chay vao {OUT}")
    for p in sorted(OUT.iterdir()):
        print("  ", p.name)


if __name__ == "__main__":
    main()
