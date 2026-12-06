#!/usr/bin/env python3
"""
LedgerPulse JFR Profiling & Virtual Thread Pinning Verification Script.
Starts LedgerPulse with -Djdk.tracePinnedThreads=full, captures a real JFR recording
during concurrent hot-account & uniform traffic, extracts jfr summary + pinning checks,
and writes benchmarks/results/jfr_summary.md.
"""

import json
import os
import subprocess
import threading
import time
import urllib.request
import uuid

BASE_URL = "http://127.0.0.1:8080"
JAR_PATH = os.path.join("target", "ledgerpulse-1.0.0.jar")
JFR_PATH = os.path.join("benchmarks", "results", "ledgerpulse.jfr")
SUMMARY_PATH = os.path.join("benchmarks", "results", "jfr_summary.md")
PINNED_LOG = os.path.join("benchmarks", "results", "jfr_pinned_stdout.log")


def find_jdk_tool(name):
    java_home = os.environ.get("JAVA_HOME", r"C:\Program Files\Java\jdk-25")
    candidate = os.path.join(java_home, "bin", name + (".exe" if os.name == "nt" else ""))
    return candidate if os.path.exists(candidate) else name


def http_json(method, path, body=None, headers=None):
    data = json.dumps(body).encode("utf-8") if body is not None else None
    hdrs = {"Content-Type": "application/json"}
    if headers:
        hdrs.update(headers)
    req = urllib.request.Request(BASE_URL + path, data=data, headers=hdrs, method=method)
    with urllib.request.urlopen(req, timeout=10.0) as resp:
        return resp.status, json.loads(resp.read().decode("utf-8"))


def wait_for_health():
    for _ in range(90):
        try:
            st, body = http_json("GET", "/actuator/health")
            if st == 200 and body.get("status") == "UP":
                return
        except Exception:
            pass
        time.sleep(0.5)
    raise RuntimeError("App failed to start")


def main():
    os.makedirs("benchmarks/results", exist_ok=True)
    java_bin = find_jdk_tool("java")
    jcmd = find_jdk_tool("jcmd")
    jfr = find_jdk_tool("jfr")

    log_f = open(PINNED_LOG, "w", encoding="utf-8")
    proc = subprocess.Popen(
        [
            java_bin,
            "-Xms1g",
            "-Xmx2g",
            "-Djdk.tracePinnedThreads=full",
            f"-XX:StartFlightRecording=name=ledgerpulse,settings=profile,filename={JFR_PATH},dumponexit=true",
            "-jar",
            JAR_PATH,
            "--server.port=8080",
            "--ledger.outbox.enabled=false",
            "--spring.kafka.listener.auto-startup=false",
        ],
        stdout=log_f,
        stderr=subprocess.STDOUT,
    )

    try:
        wait_for_health()
        tag = uuid.uuid4().hex[:6]
        _, src = http_json("POST", "/api/v1/accounts", {
            "externalCode": f"JFR-SRC-{tag}", "accountType": "LIABILITY", "currency": "USD",
            "allowNegativeBalance": False, "isHotAccount": False, "shardCount": 0, "initialBalanceMinor": 100_000_000
        })
        _, hot = http_json("POST", "/api/v1/accounts", {
            "externalCode": f"JFR-HOT-{tag}", "accountType": "LIABILITY", "currency": "USD",
            "allowNegativeBalance": False, "isHotAccount": True, "shardCount": 16, "initialBalanceMinor": 0
        })

        print(f"Capturing JFR recording on PID {proc.pid} during 10s hot-account load...")
        stop_at = time.time() + 10
        def load(wid):
            import http.client
            conn = http.client.HTTPConnection("127.0.0.1", 8080, timeout=10)
            seq = 0
            while time.time() < stop_at:
                seq += 1
                body = json.dumps({
                    "referenceId": f"JFR-{wid}-{seq}",
                    "postings": [
                        {"accountId": src["accountId"], "currency": "USD", "direction": "DEBIT", "amountMinor": 1},
                        {"accountId": hot["accountId"], "currency": "USD", "direction": "CREDIT", "amountMinor": 1},
                    ]
                })
                conn.request("POST", "/api/v1/entries", body=body, headers={
                    "Content-Type": "application/json",
                    "Idempotency-Key": f"jfr-{tag}-{wid}-{seq}",
                    "X-Ledger-Strategy": "SHARDED_MICROBATCH"
                })
                conn.getresponse().read()
            conn.close()

        threads = [threading.Thread(target=load, args=(i,)) for i in range(16)]
        for t in threads: t.start()
        for t in threads: t.join()

        subprocess.run([jcmd, str(proc.pid), "JFR.dump", "name=ledgerpulse", f"filename={JFR_PATH}"], check=True)
        jfr_summary_out = subprocess.check_output([jfr, "summary", JFR_PATH], text=True)
        pinned_events = subprocess.check_output([jfr, "print", "--events", "jdk.VirtualThreadPinned", JFR_PATH], text=True)
    finally:
        proc.kill()
        proc.wait()
        log_f.close()

    with open(PINNED_LOG, "r", encoding="utf-8") as f:
        stdout_text = f.read()
    pinned_in_log = stdout_text.count("Pinned")

    md = f"""# LedgerPulse JFR Profiling & Virtual Thread Pinning Report

- **Generated:** {time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
- **Workload:** 16 concurrent Virtual-Thread-backed HTTP clients driving `SHARDED_MICROBATCH` against a 16-shard hot account for 10s
- **JVM Flags:** `-Xms1g -Xmx2g -Djdk.tracePinnedThreads=full`
- **Recording File:** `benchmarks/results/ledgerpulse.jfr`
- **Virtual Thread Pinning Occurrences (`-Djdk.tracePinnedThreads=full`):** {pinned_in_log}

## `jfr summary` Output

```text
{jfr_summary_out.strip()}
```

## `jdk.VirtualThreadPinned` Events

```text
{pinned_events.strip() or "No jdk.VirtualThreadPinned events recorded."}
```
"""
    with open(SUMMARY_PATH, "w", encoding="utf-8") as f:
        f.write(md)
    print(f"Saved JFR summary to {SUMMARY_PATH}")


if __name__ == "__main__":
    main()
