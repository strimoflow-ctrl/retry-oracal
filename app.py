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
status = "starting"


def log(msg):
    global status
    status = msg
    print(time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime()), msg, flush=True)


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


def apply_stack(rm, stack_id):
    models = oci.resource_manager.models
    job = rm.create_job(models.CreateJobDetails(
        stack_id=stack_id,
        job_operation_details=models.CreateApplyJobOperationDetails(
            execution_plan_strategy="AUTO_APPROVED"),
    )).data
    while job.lifecycle_state not in ("SUCCEEDED", "FAILED", "CANCELED"):
        time.sleep(20)
        job = rm.get_job(job.id).data
    if job.lifecycle_state != "FAILED":
        return job.lifecycle_state
    text = rm.get_job_logs_content(job.id).data or ""
    if isinstance(text, bytes):
        text = text.decode("utf-8", "ignore")
    if "Out of host capacity" in text or "Out of capacity" in text:
        return "Out of capacity, baad me phir try hoga"
    return "FAILED (dusri wajah), Oracle Console me Jobs ke logs dekhein"


def worker():
    notify_telegram(f"🚀 Oracle Retry Bot chalu ho gaya!\nRegion: {os.environ.get('OCI_REGION', 'ap-mumbai-1')}\nHar {INTERVAL // 60} min me {SERVER_NAME} check hoga.")
    last_alert_error = None
    while True:
        try:
            config = {
                "user": env("OCI_USER_OCID"),
                "tenancy": env("OCI_TENANCY_OCID"),
                "fingerprint": env("OCI_FINGERPRINT"),
                "region": env("OCI_REGION"),
                "key_file": resolve_key_file(),
            }
            compute = oci.core.ComputeClient(config)
            rm = oci.resource_manager.ResourceManagerClient(config)
            if server_exists(compute, config["tenancy"]):
                msg = "SERVER BAN GAYA! Console me Compute > Instances dekhein"
                log(msg)
                notify_telegram(f"🎉 Mubarak ho! Aapko Oracle Mumbai server ({SERVER_NAME}) mil gaya hai! Enjoy kariye!\nOracle Console > Compute > Instances check karein.")
                return
            log("stack apply ho raha hai")
            res = apply_stack(rm, env("STACK_ID"))
            log(res)
            if res == "SUCCEEDED":
                notify_telegram(f"🎉 Mubarak ho! Aapko Oracle Mumbai server ({SERVER_NAME}) mil gaya hai! Enjoy kariye!\nOracle Console > Compute > Instances check karein.")
                return
            if res.startswith("FAILED") and res != last_alert_error:
                last_alert_error = res
                notify_telegram(f"⚠️ Oracle Retry Alert: {res}")
        except KeyError as e:
            err = f"ENV missing: {e}"
            log(err)
            if err != last_alert_error:
                last_alert_error = err
                notify_telegram(f"⚠️ Oracle Retry Error: {err}")
        except oci.exceptions.ServiceError as e:
            err = f"Oracle error {e.status} {e.code}: {e.message}"
            log(err)
            if err != last_alert_error:
                last_alert_error = err
                notify_telegram(f"⚠️ {err}")
        except Exception as e:
            log(f"error: {e}")
        time.sleep(INTERVAL)


class Handler(BaseHTTPRequestHandler):
    def do_HEAD(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.end_headers()

    def do_GET(self):
        self.do_HEAD()
        self.wfile.write(f"running | {status}\n".encode("utf-8"))

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    threading.Thread(target=worker, daemon=True).start()
    port = int(os.environ.get("PORT", 10000))
    ThreadingHTTPServer(("0.0.0.0", port), Handler).serve_forever()
