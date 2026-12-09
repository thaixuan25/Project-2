#!/usr/bin/env python3
"""Chay thu nghiem trien khai tren cum va ghi lai moc thoi gian.

Cach dung:
    python3 experiments/run_experiment.py <kich-ban> <lan>
    python3 experiments/run_experiment.py ve-ban-tot        # dua canary ve exp-good, khong do
    python3 experiments/run_experiment.py bat bluegreen     # nhom 5: tao Application cua mot mo hinh
    python3 experiments/run_experiment.py tat bluegreen     # nhom 5: xoa Application va moi tai nguyen
Vi du:
    python3 experiments/run_experiment.py c2-5xx 1      # chay lan 1
    python3 experiments/run_experiment.py c2-5xx 1-5    # chay lan 1 den 5

Ban 4 (17/11): them nhom 5 so sanh sau mo hinh (Recreate, Blue-Green, A/B, Shadow ben canh
canary va Rolling Update), lay IP node theo tuyen mac dinh thay vi card eth0.

Ket qua moi lan nam o ~/prj2-ketqua/<kich-ban>/lan-<n>/.
Chi dung thu vien chuan cua Python, khong can cai them goi nao.
"""
import argparse
import csv
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime
from pathlib import Path

# ---------------------------------------------------------------- cau hinh
REPO = Path(__file__).resolve().parent.parent            # ~/prj2
PODINFO_REPO = Path(os.environ.get("PODINFO_REPO", str(Path.home() / "podinfo")))
RESULTS = Path(os.environ.get("RESULTS_DIR", str(Path.home() / "prj2-ketqua")))
RATE = os.environ.get("RATE", "20")                       # request/giay
REACTION = int(os.environ.get("REACTION", "300"))         # Rolling: giay tu T1 den luc rollback tay
WARMUP = int(os.environ.get("WARMUP", "60"))              # giay tai nen truoc T0
COOLDOWN = int(os.environ.get("COOLDOWN", "60"))          # giay giu tai sau khi ket thuc
SETTLE = int(os.environ.get("SETTLE", "60"))              # giay nghi giua hai lan chay
POLL = float(os.environ.get("POLL", "2"))                 # giay giua hai lan doc trang thai
TIMEOUT = int(os.environ.get("TIMEOUT", str(25 * 60)))    # gioi han mot lan chay
SCALE = float(os.environ.get("SCALE", "1"))               # chi doi khi chay tren cum gia lap
REPLICAS = 5

# kind: canary (Rollout canary) | bluegreen (Rollout blueGreen) | deploy (Deployment, theo doi qua ReplicaSet)
# sel, replicas: nhom pod nhan phien ban moi; fixed: nhom pod giu nguyen ban tot (nhanh A cua A/B, Shadow)
# header_pct: % request k6 gan header X-Nhom: B (A/B)
APPS = {
    "canary": {"dir": "k8s", "ns": "prj2", "argo": "podinfo", "path": "", "kind": "canary",
               "hash_label": "rollouts_pod_template_hash", "sel": "app=podinfo", "replicas": REPLICAS},
    "rolling": {"dir": "k8s-rolling", "ns": "prj2-rolling", "argo": "podinfo-rolling", "path": "/rolling",
                "kind": "deploy", "hash_label": "pod_template_hash", "sel": "app=podinfo", "replicas": REPLICAS},
    # Nhom 5: bon mo hinh doi chung, moi mo hinh chi ton tai trong luc do (lenh bat / tat)
    "recreate": {"dir": "k8s-recreate", "ns": "prj2-recreate", "argo": "podinfo-recreate", "path": "/recreate",
                 "kind": "deploy", "hash_label": "pod_template_hash", "sel": "app=podinfo", "replicas": REPLICAS},
    "bluegreen": {"dir": "k8s-bluegreen", "ns": "prj2-bluegreen", "argo": "podinfo-bluegreen",
                  "path": "/bluegreen", "kind": "bluegreen", "hash_label": "rollouts_pod_template_hash",
                  "sel": "app=podinfo", "replicas": REPLICAS},
    "ab": {"dir": "k8s-ab", "ns": "prj2-ab", "argo": "podinfo-ab", "path": "/ab", "kind": "deploy",
           "hash_label": "pod_template_hash", "sel": "app=podinfo,nhanh=b", "replicas": 2,
           "fixed": ("app=podinfo,nhanh=a", REPLICAS), "header_pct": 20},
    "shadow": {"dir": "k8s-shadow", "ns": "prj2-shadow", "argo": "podinfo-shadow", "path": "/shadow",
               "kind": "deploy", "hash_label": "pod_template_hash", "sel": "app=podinfo,nhanh=b",
               "replicas": REPLICAS, "fixed": ("app=podinfo,nhanh=a", REPLICAS)},
}
MODELS = ("recreate", "bluegreen", "ab", "shadow")
# tag: GOOD = luan phien exp-good-a / exp-good-b, CODE = sua code trong fork va di qua CI
# k6: experiment (tai deu) | data (ghi doc /cache qua Redis); profile: deu | tang
# fault: tiem loi giua chung; rollback_after: giay sau khi len 100% thi git revert
# requires: tag stable bat buoc; keep: khong tu dua ve ban tot sau khi do
SCENARIOS = {
    # Nhom 1: chuc nang
    "c1-tot": {"app": "canary", "tag": "GOOD"},
    "c2-5xx": {"app": "canary", "tag": "exp-5xx"},
    "c3-cham": {"app": "canary", "tag": "exp-slow"},
    "c4-code": {"app": "canary", "tag": "CODE"},
    "c5-nhe": {"app": "canary", "tag": "exp-light"},
    "c6-khongtai": {"app": "canary", "tag": "GOOD", "load": False},
    "c6b-khongtai-cu": {"app": "canary", "tag": "GOOD", "load": False, "template": "cu"},
    "r1-tot": {"app": "rolling", "tag": "GOOD"},
    "r2-5xx": {"app": "rolling", "tag": "exp-5xx"},
    "r3-cham": {"app": "rolling", "tag": "exp-slow"},
    # Nhom 2: hieu nang, tai va muc dung ha tang so voi v1
    "p1-tai-cao": {"app": "canary", "tag": "GOOD", "profile": "tang"},
    "c7-cpu": {"app": "canary", "tag": "exp-cpu"},
    "c8-ram": {"app": "canary", "tag": "exp-mem"},
    # Nhom 3: tuong thich du lieu va trang thai (Redis)
    "d1-strict": {"app": "canary", "tag": "exp-data-strict", "k6": "data", "cooldown": 180},
    "d2-v2": {"app": "canary", "tag": "exp-data-v2", "k6": "data", "rollback_after": 60, "cooldown": 120},
    "d0-expand": {"app": "canary", "tag": "exp-data-expand", "k6": "data", "keep": True},
    "d3-expand-v2": {"app": "canary", "tag": "exp-data-v2", "k6": "data", "requires": "exp-data-expand",
                     "rollback_after": 60, "cooldown": 120},
    # Nhom 4: rollback va resilience
    "e1-xoa-pod": {"app": "canary", "tag": "GOOD", "fault": {"step": 3, "action": "xoa-pod-canary"}},
    "e2-restart-controller": {"app": "canary", "tag": "GOOD", "fault": {"step": 3, "action": "restart-controller"}},
    "e3-mat-prometheus": {"app": "canary", "tag": "GOOD",
                          "fault": {"giay": 30, "action": "tat-prometheus", "duration": 150}},
    "e4-rollback-tay": {"app": "canary", "tag": "exp-light", "fault": {"step": 5, "action": "git-revert"}},
    # Nhom 5: so sanh mo hinh deploy. Canary va Rolling dung lai c1, c2, r1, r2 cua nhom 1
    "rc1-tot": {"app": "recreate", "tag": "GOOD"},
    "rc2-5xx": {"app": "recreate", "tag": "exp-5xx"},
    "bg1-tot": {"app": "bluegreen", "tag": "GOOD"},
    "bg2-5xx": {"app": "bluegreen", "tag": "exp-5xx"},
    "ab1-tot": {"app": "ab", "tag": "GOOD"},
    "ab2-5xx": {"app": "ab", "tag": "exp-5xx"},
    "sh1-tot": {"app": "shadow", "tag": "GOOD"},
    "sh2-5xx": {"app": "shadow", "tag": "exp-5xx"},
}
GOOD_TAGS = ("exp-good-a", "exp-good-b")
TEMPLATE = REPO / "k8s" / "05-analysistemplate.yaml"


# ---------------------------------------------------------------- tien ich
def now():
    return time.time()


def log(msg):
    print(f"[{datetime.now():%H:%M:%S}] {msg}", flush=True)


def die(msg):
    sys.exit(f"LOI: {msg}")


def sh(*cmd, cwd=None, check=True):
    r = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True)
    if check and r.returncode != 0:
        die(f"lenh that bai: {' '.join(cmd)}\n{r.stderr.strip()}")
    return r.stdout.strip()


def git(*args, repo=REPO):
    return sh("git", *args, cwd=repo)


def kjson(*args):
    r = subprocess.run(["kubectl", *args, "-o", "json"], capture_output=True, text=True)
    return json.loads(r.stdout) if r.returncode == 0 else None


def ts(value):
    """Doi thoi diem dang 2026-12-15T03:04:05Z cua Kubernetes ra so giay."""
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp() if value else None


def save(meta, out):
    (out / "meta.json").write_text(json.dumps(meta, indent=2, ensure_ascii=False))


def template_full():
    """Template 4 tin hieu co them chi so luu-luong."""
    return "name: luu-luong" in TEMPLATE.read_text()


# ---------------------------------------------------------------- Git
def kustomization(app):
    return REPO / APPS[app]["dir"] / "kustomization.yaml"


def read_tag(app):
    m = re.search(r"^[ \t]*newTag:[ \t]*(\S+)[ \t]*$", kustomization(app).read_text(), re.M)
    if not m:
        die(f"khong thay newTag trong {kustomization(app)}")
    return m.group(1)


def push_tag(app, tag, message):
    git("pull", "--rebase", "-q")
    path = kustomization(app)
    text, n = re.subn(r"^([ \t]*newTag:[ \t]*)\S+[ \t]*$", lambda m: m.group(1) + tag,
                      path.read_text(), flags=re.M)
    if n != 1:
        die(f"{path} phai co dung mot dong newTag")
    path.write_text(text)
    git("add", str(path.relative_to(REPO)))
    git("commit", "-q", "-m", message)
    git("push", "-q")
    return git("rev-parse", "HEAD")


def revert(sha, repo=REPO, message=None):
    git("pull", "--rebase", "-q", repo=repo)
    if message:
        git("revert", "--no-commit", sha, repo=repo)
        git("commit", "-q", "-m", message, repo=repo)
    else:
        git("revert", "--no-edit", sha, repo=repo)
    git("push", "-q", repo=repo)


def refresh(app):
    """Bao Argo CD doc lai Git ngay, khong cho chu ky 60 giay."""
    sh("kubectl", "-n", "argocd", "annotate", "application", APPS[app]["argo"],
       "argocd.argoproj.io/refresh=normal", "--overwrite")


def remote_head():
    return git("ls-remote", "origin", "refs/heads/main").split()[0]


def pick_tag(spec, current):
    if spec == "GOOD":
        return GOOD_TAGS[1] if current == GOOD_TAGS[0] else GOOD_TAGS[0]
    return spec


# ---------------------------------------------------------------- trang thai cum
def rollout_state(ns="prj2"):
    ro = kjson("get", "rollout", "podinfo", "-n", ns)
    if ro is None:
        return None
    st = ro.get("status", {})
    canary = st.get("canary", {})
    weight = ((canary.get("weights") or {}).get("canary") or {}).get("weight") or 0
    bluegreen = st.get("blueGreen") or {}
    bg = (canary.get("currentBackgroundAnalysisRunStatus")
          or bluegreen.get("postPromotionAnalysisRunStatus") or {})
    return {
        "active": bluegreen.get("activeSelector", ""),
        "phase": st.get("phase", ""),
        "step": st.get("currentStepIndex"),
        "weight": weight,
        "abort": bool(st.get("abort")),
        "abortedAt": st.get("abortedAt"),
        "hash": st.get("currentPodHash", ""),
        "stable": st.get("stableRS", ""),
        "ar": bg.get("name", ""),
        "ar_status": bg.get("status", ""),
        "pause": ",".join(p.get("reason", "") for p in st.get("pauseConditions") or []),
        "message": st.get("message", ""),
    }


def rs_by_tag(ns, sel="app=podinfo"):
    """ReplicaSet theo tag image, kem tong so pod cua moi ReplicaSet chon duoc."""
    data = kjson("get", "rs", "-n", ns, "-l", sel) or {"items": []}
    result = {}
    for rs in data["items"]:
        tag = rs["spec"]["template"]["spec"]["containers"][0]["image"].rsplit(":", 1)[-1]
        st = rs.get("status", {})
        labels = rs["metadata"].get("labels", {})
        result[tag] = {
            "desired": rs["spec"].get("replicas", 0),
            "replicas": st.get("replicas", 0),
            "ready": st.get("readyReplicas", 0),
            "available": st.get("availableReplicas", 0),
            "hash": labels.get("pod-template-hash") or labels.get("rollouts-pod-template-hash", ""),
        }
    return result


def pod_count(ns):
    """So pod podinfo dang ton tai trong namespace (moi nhanh, moi phien ban)."""
    data = kjson("get", "pods", "-n", ns, "-l", "app=podinfo") or {"items": []}
    return len(data["items"])


def pods_ok(ns, tag, sel="app=podinfo", count=REPLICAS):
    """Dung count pod san sang, khong pod nao dang tat; tag None thi khong xet tag."""
    data = kjson("get", "pods", "-n", ns, "-l", sel) or {"items": []}
    items = data["items"]
    if len(items) != count:
        return False
    for p in items:
        if p["metadata"].get("deletionTimestamp"):
            return False
        if tag and p["spec"]["containers"][0]["image"].rsplit(":", 1)[-1] != tag:
            return False
        conds = p.get("status", {}).get("conditions", [])
        if not any(c["type"] == "Ready" and c["status"] == "True" for c in conds):
            return False
    return True


def wait_stable(app, timeout=600):
    """Cho den khi dung so pod dang chay ban trong Git va khong con pod thua."""
    a = APPS[app]
    tag, ns = read_tag(app), a["ns"]
    deadline = now() + timeout
    while now() < deadline:
        ok = pods_ok(ns, tag, a["sel"], a["replicas"])
        if ok and "fixed" in a:
            ok = pods_ok(ns, None, *a["fixed"])
        if ok and a["kind"] in ("canary", "bluegreen"):
            s = rollout_state(ns)
            ok = s is not None and s["phase"] == "Healthy" and not s["abort"]
        if ok:
            return
        time.sleep(5 * SCALE)
    die(f"sau {timeout} giay {ns} van chua on dinh o ban {tag}; xem 'kubectl get pods -n {ns}'")


def wait_rs_up():
    """Doi Prometheus chay lai, dung sau tiem loi e3."""
    sh("kubectl", "-n", "monitoring", "rollout", "status", "deployment/prometheus-server", "--timeout=300s")


# ---------------------------------------------------------------- k6
def node_ip():
    """IP cua node theo tuyen mac dinh, khong phu thuoc ten card mang."""
    out = sh("ip", "-4", "route", "get", "1.1.1.1")
    m = re.search(r"\bsrc (\d+\.\d+\.\d+\.\d+)", out)
    if not m:
        die(f"khong doc duoc IP node tu: {out}")
    return m.group(1)


def start_k6(sc, out, base_url, run_id):
    script = "data.js" if sc.get("k6") == "data" else "experiment.js"
    env = dict(os.environ, BASE_URL=base_url, RATE=RATE, DURATION="60m", PROFILE=sc.get("profile", "deu"),
               RUN_ID=run_id, SUMMARY=str(out / "k6-summary.json"), K6_CSV_TIME_FORMAT="unix_milli",
               AB_PCT=str(APPS[sc["app"]].get("header_pct", 0)))
    logf = open(out / "k6.log", "w")
    return subprocess.Popen(
        ["k6", "run", "-q", "--out", f"csv={out / 'k6.csv.gz'}", str(REPO / "loadtest" / script)],
        env=env, stdout=logf, stderr=subprocess.STDOUT)


def stop_k6(proc):
    if proc.poll() is None:
        proc.send_signal(signal.SIGINT)
        try:
            proc.wait(timeout=60)
        except subprocess.TimeoutExpired:
            proc.kill()


# ---------------------------------------------------------------- so lieu Prometheus (goc nhin he thong)
def prom_export(app, meta, out):
    """Luu chuoi thoi gian theo tung phien ban de so sanh canary voi stable."""
    ns, lab = APPS[app]["ns"], APPS[app]["hash_label"]
    sel = f'namespace="{ns}", path!~"healthz|readyz|metrics"'
    pod_hash = '"hash", "$1", "pod", "podinfo-([a-z0-9]+)-.*"'
    queries = {
        "rps": f'sum by ({lab}) (rate(http_request_duration_seconds_count{{{sel}}}[1m]))',
        "loi5xx": f'sum by ({lab}) (rate(http_request_duration_seconds_count{{{sel}, status=~"5.."}}[1m]))',
        "p95": f'histogram_quantile(0.95, sum by (le, {lab}) (rate(http_request_duration_seconds_bucket{{{sel}}}[1m])))',
        "cpu": f'avg by (hash) (label_replace(rate(container_cpu_usage_seconds_total{{namespace="{ns}", '
               f'container="podinfod"}}[1m]), {pod_hash}))',
        "ram": f'avg by (hash) (label_replace(container_memory_working_set_bytes{{namespace="{ns}", '
               f'container="podinfod"}}, {pod_hash}))',
        # Nhom 5: muc dung cua ca namespace (moi phien ban, moi nhanh cong lai)
        "ns_pod": f'count(container_memory_working_set_bytes{{namespace="{ns}", container="podinfod"}})',
        "ns_cpu": f'sum(rate(container_cpu_usage_seconds_total{{namespace="{ns}", container="podinfod"}}[1m]))',
        "ns_ram": f'sum(container_memory_working_set_bytes{{namespace="{ns}", container="podinfod"}})',
    }
    start = int((meta.get("t_k6_start") or meta["t0"]) - 30)
    end = int(meta.get("t_k6_stop") or now()) + 30
    result = {"start": start, "end": end}
    for name, q in queries.items():
        qs = urllib.parse.urlencode({"query": q, "start": start, "end": end, "step": 15})
        path = f"/api/v1/namespaces/monitoring/services/prometheus-server:80/proxy/api/v1/query_range?{qs}"
        r = subprocess.run(["kubectl", "get", "--raw", path], capture_output=True, text=True)
        if r.returncode != 0:
            log(f"canh bao: khong lay duoc '{name}' tu Prometheus: {r.stderr.strip()[:120]}")
            continue
        result[name] = json.loads(r.stdout).get("data", {}).get("result", [])
    (out / "prom.json").write_text(json.dumps(result))


# ---------------------------------------------------------------- C4: sua code
def push_code_change():
    git("pull", "--rebase", "-q", repo=PODINFO_REPO)
    path = PODINFO_REPO / "cmd" / "podinfo" / "main.go"
    text = path.read_text()
    old = 'fs.Bool("random-error", false,'
    if text.count(old) != 1:
        die(f"khong thay dung mot dong {old} trong {path}")
    path.write_text(text.replace(old, 'fs.Bool("random-error", true,'))
    git("commit", "-q", "-am", "Toi uu xu ly request", repo=PODINFO_REPO)
    git("push", "-q", repo=PODINFO_REPO)
    return git("rev-parse", "HEAD", repo=PODINFO_REPO)


def wait_bot_commit(before, timeout=20 * 60):
    deadline = now() + timeout
    while now() < deadline:
        head = remote_head()
        if head != before:
            git("pull", "--rebase", "-q")
            author = git("log", "-1", "--format=%an", head)
            if "github-actions" not in author:
                log(f"canh bao: commit moi {head[:7]} cua '{author}', khong phai bot CI")
            return head
        time.sleep(10 * SCALE)
    die("qua 20 phut chua thay commit cua bot CI, xem tab Actions cua fork")


# ---------------------------------------------------------------- tiem loi (nhom 4)
def inject(fault, meta):
    action = fault["action"]
    log(f"TIEM LOI: {action}")
    if action == "xoa-pod-canary":
        pods = kjson("get", "pods", "-n", "prj2", "-l", f"rollouts-pod-template-hash={meta['hash_moi']}")
        names = [p["metadata"]["name"] for p in (pods or {"items": []})["items"]
                 if not p["metadata"].get("deletionTimestamp")]
        if names:
            sh("kubectl", "-n", "prj2", "delete", "pod", names[0], "--grace-period=0", "--force")
            meta["pod_bi_xoa"] = names[0]
    elif action == "restart-controller":
        sh("kubectl", "-n", "argo-rollouts", "rollout", "restart", "deployment/argo-rollouts")
    elif action == "tat-prometheus":
        sh("kubectl", "-n", "monitoring", "scale", "deployment/prometheus-server", "--replicas=0")
    elif action == "git-revert":
        revert(meta["commit"])
        refresh("canary")
        meta["da_revert"] = True
    meta["t_fault"] = now()


def end_fault(fault, meta):
    if fault["action"] == "tat-prometheus":
        log("TIEM LOI: bat lai Prometheus")
        sh("kubectl", "-n", "monitoring", "scale", "deployment/prometheus-server", "--replicas=1")
        meta["t_fault_end"] = now()


# ---------------------------------------------------------------- mot lan chay
def promote_full_after_change(old_hash, timeout=300):
    """Doi controller nhan phien ban moi roi bo qua cac buoc canary."""
    deadline = now() + timeout
    while now() < deadline:
        s = rollout_state()
        if s and s["hash"] and s["hash"] != old_hash:
            break
        time.sleep(POLL)
    sh("kubectl", "argo", "rollouts", "promote", "podinfo", "-n", "prj2", "--full")


def run_canary(name, sc, meta, out):
    s0 = rollout_state()
    meta["tag_cu"], meta["hash_cu"] = read_tag("canary"), s0["stable"]
    if sc["tag"] == "CODE":
        before = remote_head()
        meta["commit_code"] = push_code_change()
        meta["t0"] = now()
        log(f"da push code {meta['commit_code'][:7]} len fork, cho CI...")
        meta["commit"] = wait_bot_commit(before)
        meta["t_bot"] = now()
        meta["tag_moi"] = read_tag("canary")
    else:
        meta["tag_moi"] = pick_tag(sc["tag"], meta["tag_cu"])
        meta["commit"] = push_tag("canary", meta["tag_moi"],
                                  f"thu nghiem: {name} lan {meta['lan']} -> {meta['tag_moi']}")
        meta["t0"] = now()
    refresh("canary")
    log(f"{meta['tag_cu']} -> {meta['tag_moi']}, commit {meta['commit'][:7]}")
    save(meta, out)

    fault = sc.get("fault")
    new_hash, last, s = None, None, None
    with open(out / "events.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["t", "giay", "phase", "step", "weight", "abort", "ar_status", "pause"])
        while True:
            t, s = now(), rollout_state()
            if s is None:
                if t - meta["t0"] > TIMEOUT:
                    die("khong doc duoc Rollout podinfo, kiem tra kubectl")
                time.sleep(POLL)
                continue
            row = [s["phase"], s["step"], s["weight"], s["abort"], s["ar_status"], s["pause"]]
            w.writerow([f"{t:.3f}", f"{t - meta['t0']:.1f}", *row])
            meta["pod_toi_da"] = max(meta.get("pod_toi_da", 0), pod_count("prj2"))
            if row != last:
                log(f"+{t - meta['t0']:6.1f}s {s['phase']:<11} buoc={s['step']} canary={s['weight']}% "
                    f"phan-tich={s['ar_status'] or '-'} {'ABORT' if s['abort'] else ''}")
                last = row
            if new_hash is None and s["hash"] and s["hash"] != meta["hash_cu"]:
                new_hash = meta["hash_moi"] = s["hash"]
                meta["t1"] = t
            if new_hash:
                # tiem loi dung luc
                if fault and "t_fault" not in meta:
                    due = (("step" in fault and s["step"] is not None and s["step"] >= fault["step"])
                           or ("giay" in fault and t - meta["t1"] >= fault["giay"] * SCALE))
                    if due:
                        inject(fault, meta)
                if fault and "duration" in fault and "t_fault" in meta and "t_fault_end" not in meta \
                        and t - meta["t_fault"] >= fault["duration"] * SCALE:
                    end_fault(fault, meta)
                if s["weight"] > 0 and "t_traffic" not in meta:
                    meta["t_traffic"] = t
                if s["ar"]:
                    meta["analysisrun"] = s["ar"]
                if meta.get("da_revert") and s["hash"] == meta["hash_cu"] and s["phase"] == "Healthy":
                    meta["t_restore"], meta["ket_qua"] = t, "rollback-tay"
                    break
                if s["abort"]:
                    meta.setdefault("t_abort", t)
                    meta["aborted_at"] = ts(s["abortedAt"])
                    if s["weight"] == 0:
                        meta["t_restore"], meta["ket_qua"] = t, "abort"
                        break
                elif s["phase"] == "Paused" and "InconclusiveAnalysis" in s["pause"]:
                    meta["t_pause"], meta["ket_qua"] = t, "tam-dung"
                    break
                elif s["phase"] == "Healthy" and s["stable"] == new_hash:
                    meta["t_done"], meta["ket_qua"] = t, "hoan-tat"
                    break
            if t - meta["t0"] > TIMEOUT:
                meta["ket_qua"] = "qua-gio"
                break
            time.sleep(POLL)
    if fault and "duration" in fault and "t_fault" in meta and "t_fault_end" not in meta:
        end_fault(fault, meta)
    meta["thong_diep"] = s["message"] if s else ""
    collect_analysis(meta, out)
    if sc.get("rollback_after") and meta.get("ket_qua") == "hoan-tat":
        rollback_after_done(sc, meta)


def rollback_after_done(sc, meta):
    """Gia lap phat hien muon: ban moi da len 100%, sau N giay moi git revert."""
    time.sleep(sc["rollback_after"] * SCALE)
    log("ban moi da len 100%, gia lap phat hien muon: git revert")
    revert(meta["commit"])
    refresh("canary")
    meta["t_rb"] = now()
    meta["da_revert"] = True
    promote_full_after_change(meta["hash_moi"])
    deadline = now() + 600
    while now() < deadline:
        s = rollout_state()
        if s and s["phase"] == "Healthy" and s["stable"] == meta["hash_cu"]:
            meta["t_restore"], meta["ket_qua"] = now(), "rollback-sau-promote"
            return
        time.sleep(POLL)
    meta["ket_qua"] = "qua-gio"


def collect_analysis(meta, out, ns="prj2"):
    name = meta.get("analysisrun")
    ar = kjson("get", "analysisrun", name, "-n", ns) if name else None
    if ar is None:
        return
    (out / "analysisrun.json").write_text(json.dumps(ar, indent=2))
    status = ar.get("status", {})
    meta["ar_phase"], meta["ar_message"] = status.get("phase"), status.get("message", "")
    meta["phep_do"] = [
        {"metric": r["name"], "phase": m.get("phase"), "value": m.get("value"),
         "finished": ts(m.get("finishedAt")), "message": m.get("message", "")}
        for r in status.get("metricResults", []) for m in r.get("measurements", [])
    ]
    decisive = [m["finished"] for m in meta["phep_do"] if m["phase"] != "Successful" and m["finished"]]
    if meta.get("ket_qua") in ("abort", "tam-dung") and decisive:
        meta["t_detect"] = max(decisive)


def run_deploy(name, sc, meta, out):
    """Deployment: Rolling Update, Recreate, va nhanh B cua A/B, Shadow."""
    app = sc["app"]
    a = APPS[app]
    ns, sel, want = a["ns"], a["sel"], a["replicas"]
    meta["tag_cu"] = read_tag(app)
    meta["tag_moi"] = new = pick_tag(sc["tag"], meta["tag_cu"])
    good = sc["tag"] == "GOOD"
    meta["commit"] = push_tag(app, new, f"thu nghiem: {name} lan {meta['lan']} -> {new}")
    meta["t0"] = now()
    refresh(app)
    log(f"{meta['tag_cu']} -> {new}, commit {meta['commit'][:7]}")
    save(meta, out)

    zero = {"desired": 0, "replicas": 0, "ready": 0, "available": 0, "hash": ""}
    last = None
    with open(out / "events.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["t", "giay", "moi_desired", "moi_ready", "moi_available", "cu_desired", "cu_available",
                    "pod_namespace"])
        while True:
            t, rs = now(), rs_by_tag(ns, sel)
            n, o = rs.get(new, zero), rs.get(meta["tag_cu"], zero)
            pods = pod_count(ns)
            meta["pod_toi_da"] = max(meta.get("pod_toi_da", 0), pods)
            row = [n["desired"], n["ready"], n["available"], o["desired"], o["available"]]
            w.writerow([f"{t:.3f}", f"{t - meta['t0']:.1f}", *row, pods])
            if row != last:
                log(f"+{t - meta['t0']:6.1f}s ban moi {n['available']}/{n['desired']}  "
                    f"ban cu {o['available']}/{o['desired']}")
                last = row
            # T1: lan dau controller dong toi phien ban: tao ReplicaSet moi (Rolling, A/B, Shadow)
            # hoac bat dau tat ban cu (Recreate tat het pod cu truoc khi tao ReplicaSet moi)
            if "t1" not in meta and (n["desired"] > 0 or o["desired"] < want):
                meta["t1"] = t
                meta["hash_cu"] = o["hash"]
            if n["hash"] and "hash_moi" not in meta:
                meta["hash_moi"] = n["hash"]
            if "t1" in meta:
                if "t_full" not in meta and n["available"] >= want and o["replicas"] == 0:
                    meta["t_full"] = t
                if good and "t_full" in meta:
                    meta["t_done"], meta["ket_qua"] = meta["t_full"], "hoan-tat"
                    break
                if not good and "t_rb" not in meta and t >= meta["t1"] + REACTION * SCALE:
                    log(f"het {REACTION} giay, gia lap nguoi truc: git revert")
                    revert(meta["commit"])
                    refresh(app)
                    meta["t_rb"] = now()
                if "t_rb" in meta and n["replicas"] == 0 and o["available"] >= want:
                    meta["t_restore"], meta["ket_qua"] = t, "rollback-tay"
                    break
            if t - meta["t0"] > TIMEOUT:
                meta["ket_qua"] = "qua-gio"
                break
            time.sleep(POLL)


def run_bluegreen(name, sc, meta, out):
    """Rollout blueGreen: chuyen 100% traffic mot lan, phan tich sau khi chuyen."""
    app = sc["app"]
    ns = APPS[app]["ns"]
    s0 = rollout_state(ns)
    meta["tag_cu"], meta["hash_cu"] = read_tag(app), s0["stable"]
    meta["tag_moi"] = pick_tag(sc["tag"], meta["tag_cu"])
    meta["commit"] = push_tag(app, meta["tag_moi"], f"thu nghiem: {name} lan {meta['lan']} -> {meta['tag_moi']}")
    meta["t0"] = now()
    refresh(app)
    log(f"{meta['tag_cu']} -> {meta['tag_moi']}, commit {meta['commit'][:7]}")
    save(meta, out)

    new_hash, last, s = None, None, None
    with open(out / "events.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["t", "giay", "phase", "active_moi", "abort", "ar_status", "pause", "pod_namespace"])
        while True:
            t, s = now(), rollout_state(ns)
            if s is None:
                if t - meta["t0"] > TIMEOUT:
                    die(f"khong doc duoc Rollout podinfo trong {ns}, kiem tra kubectl")
                time.sleep(POLL)
                continue
            pods = pod_count(ns)
            meta["pod_toi_da"] = max(meta.get("pod_toi_da", 0), pods)
            on_new = bool(new_hash) and s["active"] == new_hash
            row = [s["phase"], on_new, s["abort"], s["ar_status"], s["pause"]]
            w.writerow([f"{t:.3f}", f"{t - meta['t0']:.1f}", *row, pods])
            if row != last:
                log(f"+{t - meta['t0']:6.1f}s {s['phase']:<11} traffic={'ban moi' if on_new else 'ban cu'} "
                    f"phan-tich={s['ar_status'] or '-'} pod={pods} {'ABORT' if s['abort'] else ''}")
                last = row
            if new_hash is None and s["hash"] and s["hash"] != meta["hash_cu"]:
                new_hash = meta["hash_moi"] = s["hash"]
                meta["t1"] = t
            if new_hash:
                if on_new and "t_full" not in meta:
                    meta["t_full"] = meta["t_traffic"] = t
                if s["ar"]:
                    meta["analysisrun"] = s["ar"]
                if s["abort"]:
                    meta.setdefault("t_abort", t)
                    meta["aborted_at"] = ts(s["abortedAt"])
                    if not on_new:
                        meta["t_restore"], meta["ket_qua"] = t, "abort"
                        break
                elif s["phase"] == "Paused" and "InconclusiveAnalysis" in s["pause"]:
                    meta["t_pause"], meta["ket_qua"] = t, "tam-dung"
                    break
                elif s["phase"] == "Healthy" and s["stable"] == new_hash:
                    meta["t_done"], meta["ket_qua"] = t, "hoan-tat"
                    break
            if t - meta["t0"] > TIMEOUT:
                meta["ket_qua"] = "qua-gio"
                break
            time.sleep(POLL)
    meta["thong_diep"] = s["message"] if s else ""
    collect_analysis(meta, out, ns)


def restore(name, sc, meta):
    """Dua cum ve ban stable truoc lan chay sau khi da do xong."""
    app = sc["app"]
    kind = APPS[app]["kind"]
    if kind == "deploy":
        if sc["tag"] != "GOOD" and "t_rb" not in meta and "commit" in meta:
            revert(meta["commit"])
            refresh(app)
        return
    if "commit" not in meta:
        return
    keep = sc.get("keep") or (sc["tag"] == "GOOD" and meta.get("ket_qua") == "hoan-tat")
    if not keep and not meta.get("da_revert"):
        log("khoi phuc: git revert commit thu nghiem")
        revert(meta["commit"])
        refresh(app)
        if kind == "canary" and meta.get("ket_qua") == "hoan-tat":
            # Ban loi da thanh stable (vd c5-nhe lot qua): bo qua cac buoc canary khi quay ve
            promote_full_after_change(meta.get("hash_moi"))
    wait_stable(app)
    if sc["tag"] == "CODE":
        revert(meta["commit_code"], repo=PODINFO_REPO,
               message=f"Hoan tac thu nghiem {name} lan {meta['lan']} [skip ci]")


def summary_line(name, meta):
    def d(a, b):
        return f"{meta[b] - meta[a]:.0f}s" if a in meta and b in meta else "-"
    return (f"{name} lan {meta['lan']}: {meta.get('ket_qua')} | T1-T0 {d('t0', 't1')} | "
            f"phat hien {d('t1', 't_detect')} | khoi phuc {d('t1', 't_restore')} | "
            f"len 100% {d('t0', 't_full')} | xong {d('t0', 't_done')} | pod toi da {meta.get('pod_toi_da', '-')}")


def run_once(name, n):
    sc, app = SCENARIOS[name], SCENARIOS[name]["app"]
    out = RESULTS / name / f"lan-{n}"
    if out.exists():
        die(f"{out} da ton tai; xoa thu muc do hoac chon so lan khac")
    out.mkdir(parents=True)
    base_url = os.environ.get("BASE_URL") or f"http://{node_ip()}"
    meta = {"kich_ban": name, "lan": n, "app": app, "rate": int(RATE), "reaction": REACTION,
            "base_url": base_url + APPS[app]["path"], "co_tai": sc.get("load", True),
            "kind": APPS[app]["kind"], "hash_label": APPS[app]["hash_label"],
            "header_pct": APPS[app].get("header_pct", 0),
            "template_day_du": template_full(), "bat_dau": datetime.now().isoformat(timespec="seconds")}
    log(f"=== {name} lan {n} ===")
    k6 = None
    try:
        if sc.get("load", True):
            k6 = start_k6(sc, out, meta["base_url"], f"{name}-{n}-{int(now())}")
            meta["t_k6_start"] = now()
            time.sleep(WARMUP * SCALE)
            if k6.poll() is not None:
                die(f"k6 dung som, xem {out / 'k6.log'}")
        runner = {"canary": run_canary, "bluegreen": run_bluegreen, "deploy": run_deploy}[APPS[app]["kind"]]
        runner(name, sc, meta, out)
        if k6:
            time.sleep(sc.get("cooldown", COOLDOWN) * SCALE)
    except KeyboardInterrupt:
        meta["ket_qua"] = "bi-dung"
        if sc.get("fault", {}).get("action") == "tat-prometheus":
            print("Nho bat lai Prometheus: kubectl -n monitoring scale deployment/prometheus-server --replicas=1")
        if "commit" in meta:
            print(f"\nDa dung giua chung. Dua cum ve ban cu bang tay:\n"
                  f"  cd {REPO} && git pull && git revert --no-edit {meta['commit']} && git push")
        raise SystemExit(130)
    finally:
        if k6:
            stop_k6(k6)
            meta["t_k6_stop"] = now()
        save(meta, out)
    if "t0" in meta:
        if sc.get("fault", {}).get("action") == "tat-prometheus":
            wait_rs_up()
        prom_export(app, meta, out)
    restore(name, sc, meta)
    save(meta, out)
    log(summary_line(name, meta))


def ve_ban_tot():
    """Dua canary ve exp-good-a/b ma khong do, vd sau chuoi d3."""
    current = read_tag("canary")
    if current in GOOD_TAGS:
        log(f"canary dang o {current}, khong can lam gi")
        return
    old_hash = rollout_state()["stable"]
    push_tag("canary", GOOD_TAGS[0], f"ve ban tot: {current} -> {GOOD_TAGS[0]}")
    refresh("canary")
    promote_full_after_change(old_hash)
    wait_stable("canary")
    log(f"canary da ve {GOOD_TAGS[0]}")


def preflight(name):
    sc = SCENARIOS[name]
    load = sc.get("load", True)
    need = ["kubectl", "git", "ip"] + (["k6"] if load else [])
    for tool in need:
        if shutil.which(tool) is None:
            die(f"khong tim thay lenh {tool}")
    repos = [REPO] + ([PODINFO_REPO] if sc["tag"] == "CODE" else [])
    for repo in repos:
        if git("status", "--porcelain", "--untracked-files=no", repo=repo):
            die(f"{repo} con thay doi chua commit; commit hoac stash truoc khi chay")
    current = read_tag(sc["app"])
    if "requires" in sc:
        if current != sc["requires"]:
            die(f"{name} can canary dang o {sc['requires']} (chay d0-expand truoc), hien la {current}")
    elif sc["tag"] != "GOOD" and current not in GOOD_TAGS:
        die(f"{APPS[sc['app']]['dir']} dang o tag {current}; chay c1-tot (hoac r1-tot, ve-ban-tot) truoc")
    if sc["app"] in MODELS:
        ns = APPS[sc["app"]]["ns"]
        if kjson("get", "namespace", ns) is None:
            die(f"chua co namespace {ns}; chay truoc: python3 experiments/run_experiment.py bat {sc['app']}")
    if sc["app"] == "canary":
        want_full = sc.get("template") != "cu"
        if template_full() != want_full:
            die(f"{name} can AnalysisTemplate {'4 tin hieu' if want_full else 'cu 2 chi so'}, xem buoc 33 va 38")
    if sc.get("rollback_after") or name in ("c5-nhe", "d0-expand"):
        sh("kubectl", "argo", "rollouts", "version")
    log(f"kiem tra {APPS[sc['app']]['ns']} da on dinh...")
    wait_stable(sc["app"], timeout=120)
    if load:
        url = (os.environ.get("BASE_URL") or f"http://{node_ip()}") + APPS[sc["app"]]["path"] + "/"
        try:
            urllib.request.build_opener(urllib.request.ProxyHandler({})).open(url, timeout=5)
        except Exception as e:
            die(f"khong goi duoc {url}: {e}")


def app_file(app):
    return REPO / "argocd" / f"{APPS[app]['argo']}-app.yaml"


def bat(app):
    """Nhom 5: tao Application cua mot mo hinh va cho 5 pod ban tot san sang."""
    path = app_file(app)
    if not path.exists():
        die(f"khong thay {path}; xem buoc 31b")
    sh("kubectl", "apply", "-f", str(path))
    log(f"da tao Application {APPS[app]['argo']}, cho Argo CD dong bo...")
    time.sleep(5 * SCALE)
    refresh(app)
    wait_stable(app, timeout=900)
    log(f"{APPS[app]['ns']} da san sang o tag {read_tag(app)}")


def tat(app):
    """Nhom 5: xoa Application; finalizer cua Argo CD xoa luon moi tai nguyen va namespace."""
    ns = APPS[app]["ns"]
    sh("kubectl", "delete", "-f", str(app_file(app)), "--ignore-not-found", "--wait=false")
    deadline = now() + 600
    while now() < deadline:
        if kjson("get", "namespace", ns) is None:
            log(f"da xoa {ns}")
            return
        time.sleep(5 * SCALE)
    die(f"sau 10 phut {ns} van con; xem 'kubectl get all -n {ns}' va Application trong Argo CD")


def parse_runs(spec):
    m = re.fullmatch(r"(\d+)(?:-(\d+))?", spec or "")
    if not m:
        die("so lan phai co dang 3 hoac 1-5")
    a, b = int(m.group(1)), int(m.group(2) or m.group(1))
    return list(range(a, b + 1))


def main():
    ap = argparse.ArgumentParser(description="Chay thu nghiem trien khai: canary, rolling va nhom 5")
    ap.add_argument("kich_ban", choices=list(SCENARIOS) + ["ve-ban-tot", "bat", "tat"])
    ap.add_argument("lan", nargs="?", help="so thu tu lan chay, vi du 1 hoac 1-5; voi bat/tat la ten mo hinh "
                                           f"({', '.join(MODELS)})")
    args = ap.parse_args()
    if args.kich_ban == "ve-ban-tot":
        ve_ban_tot()
        return
    if args.kich_ban in ("bat", "tat"):
        if args.lan not in MODELS:
            die(f"{args.kich_ban} can ten mo hinh: {', '.join(MODELS)}")
        (bat if args.kich_ban == "bat" else tat)(args.lan)
        return
    runs = parse_runs(args.lan)
    preflight(args.kich_ban)
    for n in runs:
        wait_stable(SCENARIOS[args.kich_ban]["app"])
        log(f"nghi {SETTLE} giay de du lieu lan truoc ra khoi cua so 1 phut cua Prometheus")
        time.sleep(SETTLE * SCALE)
        run_once(args.kich_ban, n)


if __name__ == "__main__":
    main()
