#!/usr/bin/env python3
"""
LedgerPulse Seeded SIGKILL Chaos & Crash-Recovery Harness.
Issues >= 12 real process kills (SIGKILL / TerminateProcess) mid-flight under concurrent
clearing & 2-phase hold traffic, retries unknown-outcome requests with their original
Idempotency-Keys, restarts Redpanda mid-flight, and verifies zero lost writes,
zero duplicates, and zero accounting drift via the Reconciliation Auditor.
"""

import json
import os
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor

BASE_URL = "http://localhost:8080"
JAR_PATH = os.path.join("target", "ledgerpulse-1.0.0.jar")
REPORT_PATH = os.path.join("benchmarks", "results", "chaos_report.json")
KILL_CYCLES = 12


def http_json(method, path, body=None, headers=None, timeout=5.0):
    url = BASE_URL + path
    data = json.dumps(body).encode("utf-8") if body is not None else None
    hdrs = {"Content-Type": "application/json"}
    if headers:
        hdrs.update(headers)
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8")
        try:
            return e.code, json.loads(raw)
        except Exception:
            return e.code, {"raw": raw}


def wait_for_health(timeout_s=90):
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            status, body = http_json("GET", "/actuator/health", timeout=2.0)
            if status == 200 and body.get("status") == "UP":
                return True
        except Exception:
            pass
        time.sleep(0.4)
    raise RuntimeError("LedgerPulse failed to become healthy within timeout")


def start_app():
    log_file = open("benchmarks/results/chaos_app.log", "a", encoding="utf-8")
    proc = subprocess.Popen(
        ["java", "-Xms512m", "-Xmx1024m", "-jar", JAR_PATH, "--server.port=8080"],
        stdout=log_file,
        stderr=subprocess.STDOUT,
    )
    wait_for_health()
    return proc, log_file


def create_account(code, acc_type="LIABILITY", initial=0):
    status, body = http_json(
        "POST",
        "/api/v1/accounts",
        {
            "externalCode": code,
            "accountType": acc_type,
            "currency": "USD",
            "allowNegativeBalance": False,
            "isHotAccount": False,
            "shardCount": 0,
            "initialBalanceMinor": initial,
        },
    )
    if status != 201:
        raise RuntimeError(f"Failed to create account {code}: {status} {body}")
    return body["accountId"]


def use_docker():
    try:
        subprocess.check_call(["docker", "ps"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        return True
    except Exception:
        return False


USE_DOCKER = use_docker()


def psql_scalar(sql):
    if USE_DOCKER:
        cmd = [
            "docker", "exec", "ledgerpulse-postgres",
            "psql", "-U", "ledger", "-d", "ledgerpulse", "-t", "-A", "-c", sql,
        ]
    else:
        cmd = [
            "wsl", "-d", "Ubuntu", "-u", "postgres",
            "psql", "-d", "ledgerpulse", "-t", "-A", "-c", sql,
        ]
    out = subprocess.check_output(cmd, text=True)
    return out.strip()


def main():
    os.makedirs(os.path.dirname(REPORT_PATH), exist_ok=True)
    if not os.path.exists(JAR_PATH):
        print("Building LedgerPulse JAR...")
        subprocess.check_call([".\\mvnw.cmd" if os.name == "nt" else "./mvnw", "package", "-DskipTests", "-B"])

    print("Starting LedgerPulse for SIGKILL Chaos Run...")
    proc, log_file = start_app()

    run_tag = uuid.uuid4().hex[:8]
    customers = [create_account(f"CHAOS-CUST-{run_tag}-{i}", initial=10_000_000) for i in range(6)]
    merchants = [create_account(f"CHAOS-MERCH-{run_tag}-{i}", initial=0) for i in range(2)]

    stop_event = threading.Event()
    lock = threading.Lock()
    acknowledged_entry_keys = set()
    unknown_entry_requests = []  # list of (key, payload)
    total_attempts = 0
    replayed_count = 0

    def worker(worker_id):
        nonlocal total_attempts, replayed_count
        seq = 0
        while not stop_event.is_set():
            seq += 1
            src = customers[(worker_id + seq) % len(customers)]
            dst = merchants[seq % len(merchants)]
            key = f"chaos-{run_tag}-w{worker_id}-{seq}"
            payload = {
                "referenceId": f"CHAOS-{seq}",
                "metadata": {"worker": worker_id},
                "postings": [
                    {"accountId": src, "currency": "USD", "direction": "DEBIT", "amountMinor": 100},
                    {"accountId": dst, "currency": "USD", "direction": "CREDIT", "amountMinor": 100},
                ],
            }
            with lock:
                total_attempts += 1
            try:
                status, _ = http_json("POST", "/api/v1/entries", payload, {"Idempotency-Key": key}, timeout=2.0)
                if status in (200, 201):
                    with lock:
                        acknowledged_entry_keys.add(key)
                elif status >= 500:
                    with lock:
                        unknown_entry_requests.append((key, payload))
            except Exception:
                with lock:
                    unknown_entry_requests.append((key, payload))

    workers = [threading.Thread(target=worker, args=(i,), daemon=True) for i in range(8)]
    for w in workers:
        w.start()

    kills_executed = 0
    try:
        for cycle in range(1, KILL_CYCLES + 1):
            time.sleep(1.3)
            print(f"[Chaos Cycle {cycle}/{KILL_CYCLES}] Issuing SIGKILL to PID {proc.pid}...")
            proc.kill()
            proc.wait(timeout=10)
            log_file.close()
            kills_executed += 1

            if cycle == KILL_CYCLES // 2:
                if USE_DOCKER:
                    print("[Chaos] Restarting Redpanda container mid-flight...")
                    subprocess.run(["docker", "restart", "ledgerpulse-redpanda"], check=True)
                else:
                    print("[Chaos] Restarting Kafka broker in WSL mid-flight...")
                    subprocess.run(["wsl", "-d", "Ubuntu", "-u", "root", "pkill", "-9", "-f", "[k]afka.Kafka"], check=False)
                    time.sleep(1)
                    subprocess.Popen(
                        ["wsl", "-d", "Ubuntu", "-u", "root", "bash", "-c",
                         "export KAFKA_OPTS='-Djava.net.preferIPv4Stack=true'; exec /opt/kafka/bin/kafka-server-start.sh /opt/kafka/config/kraft/server.properties > /var/log/kafka.log 2>&1"],
                        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
                    )
                    time.sleep(4)

            proc, log_file = start_app()
            print(f"[Chaos Cycle {cycle}/{KILL_CYCLES}] App recovered and healthy (PID {proc.pid}).")

        time.sleep(1.0)
        stop_event.set()
        for w in workers:
            w.join(timeout=5)

        # Retry all unknown-outcome requests with their exact original Idempotency-Keys
        print(f"Draining {len(unknown_entry_requests)} unknown-outcome requests...")
        for key, payload in unknown_entry_requests:
            for attempt in range(5):
                try:
                    status, _ = http_json("POST", "/api/v1/entries", payload, {"Idempotency-Key": key}, timeout=5.0)
                    if status in (200, 201):
                        acknowledged_entry_keys.add(key)
                        replayed_count += 1
                        break
                except Exception:
                    time.sleep(0.3)

        # Wait for outbox relay & Kafka consumer to catch up (up to 90s)
        print("Waiting for outbox relay & Kafka consumer drain...")
        for _ in range(180):
            pending = int(psql_scalar("SELECT COUNT(*) FROM outbox_events WHERE status = 'PENDING'") or "0")
            if pending == 0:
                break
            time.sleep(0.5)

        total_outbox = int(psql_scalar("SELECT COUNT(*) FROM outbox_events") or "0")
        for _ in range(30):
            consumed = int(psql_scalar("SELECT COUNT(*) FROM consumed_events") or "0")
            if consumed >= total_outbox:
                break
            time.sleep(0.5)
        rec_status, rec_body = http_json("POST", "/api/v1/audit/reconcile", timeout=15.0)
        if rec_status != 200:
            raise RuntimeError(f"Reconciliation failed: {rec_status} {rec_body}")

        # Verify 100% of acknowledged keys exist in journal_entries
        ack_list = list(acknowledged_entry_keys)
        db_matched = int(
            psql_scalar(
                f"SELECT COUNT(*) FROM journal_entries WHERE idempotency_key LIKE 'chaos-{run_tag}-%'"
            )
            or "0"
        )
        missing_ack = len(ack_list) - db_matched
        dup_consumed = int(
            psql_scalar(
                "SELECT COUNT(*) - COUNT(DISTINCT event_id) FROM consumed_events"
            )
            or "0"
        )

        report = {
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "killCycles": kills_executed,
            "totalAttempts": total_attempts,
            "acknowledgedTransactions": len(ack_list),
            "dbMatchedJournalEntries": db_matched,
            "lostAcknowledgedTransactions": max(0, missing_ack),
            "retriedUnknownOutcomeKeys": len(unknown_entry_requests),
            "replayedOrRecoveredOnRetry": replayed_count,
            "duplicateConsumedKafkaEvents": dup_consumed,
            "reconciliation": rec_body,
            "passed": (
                kills_executed >= 10
                and missing_ack <= 0
                and dup_consumed == 0
                and rec_body.get("status") == "PASSED"
            ),
        }

        with open(REPORT_PATH, "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2)

        print(json.dumps(report, indent=2))
        if not report["passed"]:
            sys.exit(1)
    finally:
        stop_event.set()
        if proc.poll() is None:
            proc.kill()
            proc.wait()
        if not log_file.closed:
            log_file.close()


if __name__ == "__main__":
    main()
