from datetime import datetime, timedelta, timezone
import html
import json
import os
import tempfile
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import oci

INTERVAL = int(os.environ.get("CHECK_INTERVAL", "600"))  # 10 minutes default
SERVER_NAME = os.environ.get("SERVER_NAME", "server-1").strip()
IST = timezone(timedelta(hours=5, minutes=30))

START_TIME = time.time()
status = "starting"
attempts = 0
last_check_ts = None
last_result = "abhi check shuru ho raha hai"
next_check_ts = None
history = []  # newest first, max 25 entries
state_lock = threading.Lock()


def now_ist_str(ts=None):
    dt = datetime.fromtimestamp(ts or time.time(), tz=IST)
    return dt.strftime("%d-%b-%Y %I:%M:%S %p IST")


def fmt_duration(seconds):
    if seconds is None or seconds < 0:
        return "0s"
    s = int(seconds)
    h, rem = divmod(s, 3600)
    m, sec = divmod(rem, 60)
    if h > 0:
        return f"{h}h {m}m {sec}s"
    if m > 0:
        return f"{m}m {sec}s"
    return f"{sec}s"


def log(msg):
    global status
    with state_lock:
        status = msg
    print(f"[{now_ist_str()}] {msg}", flush=True)


def record_attempt(result_msg, elapsed_s=None):
    global attempts, last_check_ts, last_result
    ts = time.time()
    with state_lock:
        attempts += 1
        last_check_ts = ts
        last_result = result_msg
        history.insert(0, {
            "attempt": attempts,
            "time_ist": now_ist_str(ts),
            "result": result_msg,
            "took": fmt_duration(elapsed_s) if elapsed_s is not None else "-",
        })
        del history[25:]


def env(name):
    return os.environ[name].strip()


def resolve_key_file():
    pem_text = os.environ.get("OCI_KEY_PEM", "").strip()
    if pem_text:
        pem_text = pem_text.replace("\\n", "\n").strip() + "\n"
        path = os.path.join(tempfile.gettempdir(), "oci_key.pem")
        with open(path, "w", encoding="utf-8") as f:
            f.write(pem_text)
        try:
            os.chmod(path, 0o600)
        except OSError:
            pass
        return path
    return os.environ.get("OCI_KEY_FILE", "/etc/secrets/oci_key.pem")


def notify_telegram(text):
    token = os.environ.get("TG_BOT_TOKEN", "").strip()
    chat_id = os.environ.get("TG_CHAT_ID", "").strip()
    if not token or not chat_id:
        return
    try:
        payload = json.dumps({"chat_id": chat_id, "text": text}).encode("utf-8")
        req = urllib.request.Request(
            f"https://api.telegram.org/bot{token}/sendMessage",
            data=payload,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            if resp.status != 200:
                print(f"Telegram notify failed: HTTP {resp.status}", flush=True)
    except Exception as e:
        print(f"Telegram notify error: {e}", flush=True)


def server_exists(compute, tenancy):
    items = oci.pagination.list_call_get_all_results(
        compute.list_instances, tenancy, display_name=SERVER_NAME
    ).data
    return any(i.lifecycle_state not in ("TERMINATING", "TERMINATED") for i in items)


def find_active_apply_job(rm, stack_id):
    resp = rm.list_jobs(stack_id=stack_id, limit=5)
    for j in (resp.data or []):
        if getattr(j, "operation", None) == "APPLY" and j.lifecycle_state in ("ACCEPTED", "IN_PROGRESS"):
            return j
    return None


def apply_stack(rm, stack_id):
    models = oci.resource_manager.models
    job = find_active_apply_job(rm, stack_id)
    if job is not None:
        log("pehle se chal raha APPLY job track ho raha hai")
    else:
        job = rm.create_job(models.CreateJobDetails(
            stack_id=stack_id,
            job_operation_details=models.CreateApplyJobOperationDetails(
                execution_plan_strategy="AUTO_APPROVED"),
        )).data
    while job.lifecycle_state not in ("SUCCEEDED", "FAILED", "CANCELED"):
        time.sleep(30)
        job = rm.get_job(job.id).data
    if job.lifecycle_state != "FAILED":
        return job.lifecycle_state
    time.sleep(2)
    try:
        text = rm.get_job_logs_content(job.id).data or ""
    except oci.exceptions.ServiceError as e:
        if e.status == 429:
            return "FAILED (rate-limited reading logs, Oracle Console dekhein)"
        raise
    if isinstance(text, bytes):
        text = text.decode("utf-8", "ignore")
    if "Out of host capacity" in text or "Out of capacity" in text:
        return "Out of capacity, baad me phir try hoga"
    return "FAILED (dusri wajah), Oracle Console me Jobs ke logs dekhein"


def make_clients():
    config = {
        "user": env("OCI_USER_OCID"),
        "tenancy": env("OCI_TENANCY_OCID"),
        "fingerprint": env("OCI_FINGERPRINT"),
        "region": env("OCI_REGION"),
        "key_file": resolve_key_file(),
    }
    retry = getattr(oci.retry, "DEFAULT_RETRY_STRATEGY", None)
    kw = {"retry_strategy": retry} if retry is not None else {}
    return (
        config,
        oci.core.ComputeClient(config, **kw),
        oci.resource_manager.ResourceManagerClient(config, **kw),
    )


def worker():
    global next_check_ts
    notify_telegram(
        f"🚀 Oracle Retry Bot chalu ho gaya!\n"
        f"Region: {os.environ.get('OCI_REGION', 'ap-mumbai-1')}\n"
        f"Har {INTERVAL // 60} min me {SERVER_NAME} check hoga."
    )
    last_alert_error = None
    consecutive_429 = 0
    clients = None
    while True:
        t0 = time.time()
        with state_lock:
            next_check_ts = None
        try:
            if clients is None:
                clients = make_clients()
            config, compute, rm = clients
            if server_exists(compute, config["tenancy"]):
                msg = "SERVER BAN GAYA! Console me Compute > Instances dekhein"
                record_attempt(msg, time.time() - t0)
                log(msg)
                notify_telegram(
                    f"🎉 Mubarak ho! Aapko Oracle Mumbai server ({SERVER_NAME}) mil gaya hai! Enjoy kariye!\n"
                    f"Oracle Console > Compute > Instances check karein."
                )
                return
            log("stack apply ho raha hai")
            res = apply_stack(rm, env("STACK_ID"))
            consecutive_429 = 0
            record_attempt(res, time.time() - t0)
            log(res)
            if res == "SUCCEEDED":
                notify_telegram(
                    f"🎉 Mubarak ho! Aapko Oracle Mumbai server ({SERVER_NAME}) mil gaya hai! Enjoy kariye!\n"
                    f"Oracle Console > Compute > Instances check karein."
                )
                return
            if res.startswith("FAILED") and res != last_alert_error:
                last_alert_error = res
                notify_telegram(f"⚠️ Oracle Retry Alert: {res}")
        except KeyError as e:
            clients = None
            err = f"ENV missing: {e}"
            record_attempt(err, time.time() - t0)
            log(err)
            if err != last_alert_error:
                last_alert_error = err
                notify_telegram(f"⚠️ Oracle Retry Error: {err}")
        except oci.exceptions.ServiceError as e:
            if e.status == 429:
                consecutive_429 += 1
                err = "Oracle rate-limit (429 TooManyRequests) — is check me apply nahi ho paya, next cycle me retry hoga"
                record_attempt(err, time.time() - t0)
                log(err)
                if consecutive_429 == 3:
                    notify_telegram(f"⚠️ Lagatar 3 baar Oracle 429 rate-limit aaya hai ({e.message})")
            else:
                clients = None
                err = f"Oracle error {e.status} {e.code}: {e.message}"
                record_attempt(err, time.time() - t0)
                log(err)
                if err != last_alert_error:
                    last_alert_error = err
                    notify_telegram(f"⚠️ {err}")
        except Exception as e:
            clients = None
            err = f"error: {e}"
            record_attempt(err, time.time() - t0)
            log(err)

        with state_lock:
            next_check_ts = time.time() + INTERVAL
        time.sleep(INTERVAL)


def get_status_snapshot():
    now = time.time()
    with state_lock:
        last_ago = fmt_duration(now - last_check_ts) + " ago" if last_check_ts else "Checking..."
        last_ist = now_ist_str(last_check_ts) if last_check_ts else "-"
        if next_check_ts is not None:
            rem = max(0, next_check_ts - now)
            next_str = f"in {fmt_duration(rem)} ({now_ist_str(next_check_ts)})"
        else:
            next_str = "Running right now..."
        return {
            "status": status,
            "server": SERVER_NAME,
            "region": os.environ.get("OCI_REGION", "ap-mumbai-1"),
            "uptime": fmt_duration(now - START_TIME),
            "attempts": attempts,
            "last_check_ist": last_ist,
            "last_check_ago": last_ago,
            "last_result": last_result,
            "next_check": next_str,
            "history": list(history),
        }


def render_html(snap):
    rows = "".join(
        f"<tr><td>#{r['attempt']}</td><td>{html.escape(r['time_ist'])}</td>"
        f"<td>{html.escape(r['took'])}</td><td>{html.escape(r['result'])}</td></tr>"
        for r in snap["history"]
    ) or '<tr><td colspan="4" style="color:#888">Pehla check chal raha hai...</td></tr>'

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta http-equiv="refresh" content="15">
<title>Oracle Retry Status</title>
<style>
  body {{ font-family: system-ui, -apple-system, sans-serif; background:#0b0d12; color:#eef1f6; margin:0; padding:20px; }}
  .wrap {{ max-width:860px; margin:0 auto; }}
  h1 {{ font-size:20px; margin:0 0 14px; color:#ffd700; }}
  .grid {{ display:grid; grid-template-columns:repeat(auto-fit,minmax(200px,1fr)); gap:12px; margin-bottom:18px; }}
  .card {{ background:#151923; border:1px solid #262c3d; border-radius:10px; padding:14px; }}
  .lbl {{ font-size:11px; text-transform:uppercase; color:#8b95a7; margin-bottom:6px; }}
  .val {{ font-size:15px; font-weight:600; word-break:break-word; }}
  table {{ width:100%; border-collapse:collapse; background:#151923; border:1px solid #262c3d; border-radius:10px; overflow:hidden; }}
  th, td {{ padding:10px 12px; border-bottom:1px solid #222838; text-align:left; font-size:13px; }}
  th {{ background:#1b202d; color:#9aa5b8; font-size:11px; text-transform:uppercase; }}
  .note {{ font-size:12px; color:#7e8799; margin-top:10px; }}
</style>
</head>
<body>
<div class="wrap">
  <h1>⚡ Oracle Mumbai Retry Monitor ({html.escape(snap['server'])})</h1>
  <div class="grid">
    <div class="card"><div class="lbl">Current State</div><div class="val">{html.escape(snap['status'])}</div></div>
    <div class="card"><div class="lbl">Total Attempts</div><div class="val">{snap['attempts']}</div></div>
    <div class="card"><div class="lbl">Last Checked</div><div class="val">{html.escape(snap['last_check_ago'])}<br><small style="color:#8b95a7">{html.escape(snap['last_check_ist'])}</small></div></div>
    <div class="card"><div class="lbl">Next Check</div><div class="val">{html.escape(snap['next_check'])}</div></div>
    <div class="card"><div class="lbl">Last Result</div><div class="val">{html.escape(snap['last_result'])}</div></div>
    <div class="card"><div class="lbl">Uptime</div><div class="val">{html.escape(snap['uptime'])}</div></div>
  </div>
  <table>
    <thead><tr><th>#</th><th>Time (IST)</th><th>Job Time</th><th>Result</th></tr></thead>
    <tbody>{rows}</tbody>
  </table>
  <div class="note">Auto-refreshes every 15s • JSON view: <a href="/?json=1" style="color:#ffd700">/?json=1</a></div>
</div>
</body>
</html>"""


class Handler(BaseHTTPRequestHandler):
    def do_HEAD(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.end_headers()

    def do_GET(self):
        snap = get_status_snapshot()
        if "json=1" in self.path:
            body = json.dumps(snap, indent=2).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.end_headers()
            self.wfile.write(body)
            return

        body = render_html(snap).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    threading.Thread(target=worker, daemon=True).start()
    port = int(os.environ.get("PORT", 10000))
    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()
