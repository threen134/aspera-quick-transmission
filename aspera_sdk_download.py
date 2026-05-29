#!/usr/bin/env python3
"""
Aspera Transfer SDK Download from IBM Cloud COS

Uses IBM Aspera Transfer SDK (gRPC daemon) for high-speed FASP download
from IBM Cloud Object Storage with real-time progress from ascp log.

Supports multi-session concurrent download, file-level resume tracking,
automatic retry with sparse_checksum resume, and dry-run mode.

Requirements:
  - Aspera Transfer SDK installed (transferd daemon)
  - pip install grpcio grpcio-tools ibm-cos-sdk
  - Generate stubs: python3 -m grpc_tools.protoc -I<sdk>/api \
        --python_out=. --grpc_python_out=. <sdk>/api/transferd.proto

Usage:
  # Download all objects with a prefix
  python3 aspera_sdk_download.py -b my-bucket -p data/2026/ -d /data/local/

  # Download a single object
  python3 aspera_sdk_download.py -b my-bucket -k data/file.bin -d /data/local/

  # Multi-session concurrent download
  python3 aspera_sdk_download.py -b my-bucket -p backup/ -d /data/local/ --sessions 3

  # Dry run
  python3 aspera_sdk_download.py -b my-bucket -p data/ -d /data/local/ --dry-run

  # Resume interrupted download (automatic — just re-run the same command)
  python3 aspera_sdk_download.py -b my-bucket -p data/ -d /data/local/

  # Reset resume log and re-download everything
  python3 aspera_sdk_download.py -b my-bucket -p data/ -d /data/local/ --reset
"""

import argparse
import hashlib
import json
import os
import re
import signal
import socket
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import grpc

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import transferd_pb2 as pb
import transferd_pb2_grpc as pb_grpc

SDK_BASE = "/opt/aspera-sdk/ibm-aspera-transfer-sdk-linux-amd64-1.1.8"
TRANSFERD_BIN = f"{SDK_BASE}/sbin/transferd"
GRPC_PORT = 55002
LOG_DIR = "/tmp/aspera-logs"
TRANSFER_TIMEOUT = 7200  # max seconds to wait for a single transfer

COS_ENDPOINTS = {
    "us-south": "https://s3.us-south.cloud-object-storage.appdomain.cloud",
    "us-east": "https://s3.us-east.cloud-object-storage.appdomain.cloud",
    "eu-de": "https://s3.eu-de.cloud-object-storage.appdomain.cloud",
    "eu-gb": "https://s3.eu-gb.cloud-object-storage.appdomain.cloud",
    "jp-tok": "https://s3.jp-tok.cloud-object-storage.appdomain.cloud",
    "au-syd": "https://s3.au-syd.cloud-object-storage.appdomain.cloud",
}

# Global stop event for graceful Ctrl+C
stop_event = threading.Event()

# Lock for thread-safe console output
_print_lock = threading.Lock()


def log(msg):
    with _print_lock:
        print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def slog(session_id, msg):
    """Session-prefixed log for multi-session mode."""
    with _print_lock:
        print(f"[{time.strftime('%H:%M:%S')}] [S{session_id}] {msg}", flush=True)


def human_size(n):
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if n < 1024:
            return f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} PiB"


def human_rate_bps(bps):
    if bps < 1_000_000:
        return f"{bps / 1000:.0f} Kbps"
    elif bps < 1_000_000_000:
        return f"{bps / 1_000_000:.1f} Mbps"
    else:
        return f"{bps / 1_000_000_000:.2f} Gbps"


# ─── COS object listing ──────────────────────────────────────────

def list_cos_objects(args):
    """List objects in COS bucket matching prefix/key. Returns [(key, size), ...]."""
    import ibm_boto3
    from ibm_botocore.client import Config

    cos_endpoint = COS_ENDPOINTS.get(args.region, COS_ENDPOINTS["us-east"])
    cos = ibm_boto3.client(
        "s3",
        ibm_api_key_id=args.api_key,
        ibm_service_instance_id=args.cos_instance_id,
        config=Config(signature_version="oauth"),
        endpoint_url=cos_endpoint,
    )

    objects = []

    if args.key:
        # Single object mode
        try:
            resp = cos.head_object(Bucket=args.bucket, Key=args.key)
            objects.append((args.key, resp["ContentLength"]))
        except Exception as e:
            log(f"ERROR: Object not found: {args.key} ({e})")
            sys.exit(1)
    else:
        # Prefix mode — paginate through all matching objects
        prefix = args.prefix or ""
        continuation_token = None
        while True:
            kwargs = {"Bucket": args.bucket, "Prefix": prefix, "MaxKeys": 1000}
            if continuation_token:
                kwargs["ContinuationToken"] = continuation_token

            resp = cos.list_objects_v2(**kwargs)
            for obj in resp.get("Contents", []):
                key = obj["Key"]
                size = obj["Size"]
                # Skip "directory" markers (zero-byte keys ending with /)
                if size == 0 and key.endswith("/"):
                    continue
                objects.append((key, size))

            if resp.get("IsTruncated"):
                continuation_token = resp["NextContinuationToken"]
            else:
                break

    return objects


# ─── Resume / checkpoint tracking ─────────────────────────────────

class DownloadProgress:
    """Thread-safe tracker that persists completed downloads to a log file.

    Identity = sha256(key + size), so a modified object won't be falsely skipped.
    """

    def __init__(self, log_path):
        self._path = log_path
        self._lock = threading.Lock()
        self._done = set()
        if os.path.isfile(self._path):
            with open(self._path) as f:
                for line in f:
                    token = line.strip().split("\t", 1)[0]
                    if token:
                        self._done.add(token)
            log(f"Resume log loaded: {len(self._done)} completed file(s)")

    @staticmethod
    def _file_token(key, size):
        raw = f"{key}\x00{size}"
        return hashlib.sha256(raw.encode()).hexdigest()[:16]

    def is_done(self, key, size):
        return self._file_token(key, size) in self._done

    def mark_done(self, key, size):
        token = self._file_token(key, size)
        with self._lock:
            self._done.add(token)
            with open(self._path, "a") as f:
                f.write(f"{token}\t{size}\t{key}\n")

    def reset(self):
        if os.path.isfile(self._path):
            os.remove(self._path)
            log(f"Resume log cleared: {self._path}")
        self._done.clear()


# ─── transferd daemon ──────────────────────────────────────────────

def _kill_zombie_transferd():
    """Check if GRPC_PORT is already in use and kill the zombie process."""
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        s.settimeout(1)
        s.connect(("127.0.0.1", GRPC_PORT))
        s.close()
        log(f"WARNING: Port {GRPC_PORT} already in use, killing zombie transferd...")
        try:
            out = subprocess.check_output(
                ["lsof", "-ti", f":{GRPC_PORT}"], text=True, timeout=5
            ).strip()
            for pid in out.splitlines():
                pid = pid.strip()
                if pid:
                    os.kill(int(pid), signal.SIGKILL)
                    log(f"Killed zombie PID {pid}")
        except (subprocess.CalledProcessError, FileNotFoundError):
            try:
                subprocess.run(
                    ["fuser", "-k", f"{GRPC_PORT}/tcp"],
                    timeout=5, capture_output=True,
                )
            except FileNotFoundError:
                log(f"ERROR: Cannot kill process on port {GRPC_PORT} (lsof/fuser not found)")
                sys.exit(1)
        time.sleep(1)
    except (ConnectionRefusedError, OSError):
        pass  # Port is free
    finally:
        s.close()


def start_transferd():
    _kill_zombie_transferd()

    conf = {
        "address": "127.0.0.1", "port": GRPC_PORT,
        "workers": {"max_concurrent": 10},
        "fasp_management": {"promiscuous_mode_enabled": False, "port": 23456},
        "fasp_runtime": {
            "use_embedded": True,
            "log": {"dir": LOG_DIR, "level": 1},
        },
    }
    conf_path = "/tmp/transferd.conf"
    os.makedirs(LOG_DIR, exist_ok=True)
    with open(conf_path, "w") as f:
        json.dump(conf, f)

    log(f"Starting transferd daemon on port {GRPC_PORT}...")
    proc = subprocess.Popen(
        [TRANSFERD_BIN, "--config", conf_path],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    time.sleep(3)
    if proc.poll() is not None:
        err = proc.stderr.read().decode()
        log(f"ERROR: transferd failed to start: {err}")
        sys.exit(1)
    log(f"transferd started (PID {proc.pid})")
    return proc


# ─── ascp log polling ─────────────────────────────────────────────

def _clean_ascp_logs():
    """Remove old ascp log files so progress tracking starts fresh."""
    os.makedirs(LOG_DIR, exist_ok=True)
    for f in os.listdir(LOG_DIR):
        if f.startswith("aspera-scp-transfer"):
            os.remove(os.path.join(LOG_DIR, f))


def _poll_transfer(client, transfer_id, sid, total_size, source_files=None, on_file_done=None):
    """Poll transfer completion by parsing ascp log with thread-ID correlation."""
    t0 = time.time()
    last_prog_time = 0
    log_pos = {}

    re_thread_id = re.compile(r'\[([0-9a-f]+-\d+)\]')
    re_session_start = re.compile(r'FASP Session Start.*source=(\S+)')
    re_xfer_stop = re.compile(
        r'FASP Transfer Stop.*status=(\w+).*?rate=([\d.]+\w+).*?elapsed=([\d.]+)s'
    )
    re_prog = re.compile(r'prog t/f/e=(\d+)/(\d+)/(\d+).*drate=(\d+)')

    source_set = set(source_files) if source_files else None
    files_in_transfer = len(source_files) if source_files else 1
    my_thread_ids = set()
    stops_seen = 0

    while not stop_event.is_set():
        time.sleep(1)
        elapsed = time.time() - t0
        if elapsed > TRANSFER_TIMEOUT:
            slog(sid, f"Timeout after {TRANSFER_TIMEOUT}s")
            return {"success": False, "error": "timeout", "elapsed": f"{elapsed:.1f}s"}

        new_lines = []
        try:
            for lf in os.listdir(LOG_DIR):
                if not lf.startswith("aspera-scp-transfer"):
                    continue
                path = os.path.join(LOG_DIR, lf)
                prev_pos = log_pos.get(lf, 0)
                with open(path) as fh:
                    fh.seek(prev_pos)
                    chunk = fh.read()
                    log_pos[lf] = prev_pos + len(chunk)
                    if chunk:
                        new_lines.extend(chunk.splitlines())
        except OSError:
            pass

        for line in new_lines:
            tm = re_thread_id.search(line)
            if not tm:
                continue
            thread_id = tm.group(1)

            if "FASP Session Start" in line:
                sm = re_session_start.search(line)
                if sm:
                    src_path = sm.group(1)
                    if source_set is None or src_path in source_set:
                        my_thread_ids.add(thread_id)
                continue

            if source_set and my_thread_ids and thread_id not in my_thread_ids:
                continue

            m = re_prog.search(line)
            if m:
                tx_bytes = int(m.group(1))
                drate_bps = int(m.group(4))
                if tx_bytes > 0 and total_size > 0 and elapsed - last_prog_time >= 5:
                    last_prog_time = elapsed
                    pct = tx_bytes / total_size * 100
                    slog(sid, f"{pct:5.1f}%  {human_size(tx_bytes):>10}  "
                         f"{human_rate_bps(drate_bps):>10}  ({elapsed:.0f}s)")
                continue

            m = re_xfer_stop.search(line)
            if m:
                status = m.group(1)
                rate = m.group(2)
                xfer_elapsed = m.group(3) + "s"
                if status == "success":
                    stops_seen += 1
                    slog(sid, f"[{stops_seen}/{files_in_transfer}] done — {rate} in {xfer_elapsed}")
                    if on_file_done:
                        on_file_done(stops_seen - 1)
                    if stops_seen >= files_in_transfer:
                        wall = time.time() - t0
                        rate_mbps = total_size * 8 / wall / 1_000_000 if wall > 0 else 0
                        return {
                            "success": True, "error": "",
                            "rate": f"{rate_mbps:.1f} Mbps",
                            "elapsed": f"{wall:.1f}s",
                            "wall_time": wall,
                            "ascp_rate": rate,
                            "ascp_elapsed": xfer_elapsed,
                        }
                else:
                    return {"success": False, "error": f"ascp status={status}", "elapsed": f"{elapsed:.1f}s"}

        if elapsed - last_prog_time >= 20:
            last_prog_time = elapsed
            slog(sid, f"transferring... ({elapsed:.0f}s)")

    # Cancelled via Ctrl+C
    try:
        client.StopTransfer(pb.StopTransferRequest(transferId=transfer_id))
        slog(sid, f"Cancelled transfer {transfer_id}")
    except Exception:
        pass
    return {"success": False, "error": "cancelled", "elapsed": f"{time.time() - t0:.1f}s"}


# ─── Download transfer ────────────────────────────────────────────

def _build_download_spec(args, paths_list):
    """Build transfer_spec for download (direction=recv)."""
    cos_endpoint = COS_ENDPOINTS.get(args.region, COS_ENDPOINTS["us-east"])
    return {
        "session_initiation": {
            "icos": {
                "api_key": args.api_key,
                "bucket": args.bucket,
                "ibm_service_instance_id": args.cos_instance_id,
                "ibm_service_endpoint": cos_endpoint,
            }
        },
        "direction": "recv",
        "title": f"Download ({len(paths_list)} file(s))",
        "assets": {
            "destination_root": args.dest,
            "paths": paths_list,
        },
        "resume_policy": "sparse_checksum",
        "overwrite": "diff",
        "rate_policy": "fixed",
        "target_rate_kbps": args.target_rate,
        "min_rate_kbps": args.min_rate,
    }


def download_batch(client, args, file_list, session_id=0, on_file_done=None):
    """Download multiple files in one session.

    file_list: [(cos_key, file_size), ...]
    on_file_done: optional callback(file_index) called per-file completion.
    Returns list of result dicts.
    """
    total_size = sum(size for _, size in file_list)
    prefix = args.prefix or ""

    # Build paths: source is the COS key (relative to bucket root)
    # destination is the local path relative to destination_root
    paths_list = []
    for key, _ in file_list:
        # Strip prefix from local path so directory structure is relative
        if prefix and key.startswith(prefix):
            local_rel = key[len(prefix):]
        else:
            local_rel = key
        paths_list.append({"source": f"/{key}", "destination": local_rel})

    transfer_spec = _build_download_spec(args, paths_list)
    transfer_spec["title"] = f"S{session_id} download ({len(file_list)} files)"

    transfer_request = pb.TransferRequest(
        transferType=pb.FILE_REGULAR,
        config=pb.TransferConfig(),
        transferSpec=json.dumps(transfer_spec),
    )

    slog(session_id, f"Batch {len(file_list)} files ({human_size(total_size)}) from cos://{args.bucket}/{prefix}")
    resp = client.StartTransfer(transfer_request)
    slog(session_id, f"Transfer ID: {resp.transferId}")

    # Per-file callback wrapper
    def _per_file_cb(file_index):
        if on_file_done and file_index < len(file_list):
            key, size = file_list[file_index]
            on_file_done(key, size)

    # For source_files, use the COS key paths (what ascp sees)
    source_keys = [f"/{key}" for key, _ in file_list]
    tr = _poll_transfer(client, resp.transferId, session_id, total_size,
                        source_files=source_keys, on_file_done=_per_file_cb)

    results = []
    for key, size in file_list:
        if tr["success"]:
            results.append({
                "key": key, "size": size,
                "success": True, "attempts": 1,
                "rate": tr["rate"], "elapsed": tr["elapsed"],
            })
        else:
            results.append({
                "key": key, "size": size,
                "success": False, "attempts": 1, "error": tr["error"],
            })

    if tr["success"]:
        slog(session_id, f"OK: all {len(file_list)} files — {tr['rate']} in {tr['elapsed']}")
    else:
        slog(session_id, f"FAILED: batch ({tr['error']})")

    return results


# ─── Single session download with progress ────────────────────────

def _print_progress_header():
    header = (
        f"  {'Progress':>8}  {'Transferred':>12}  {'Avg Rate':>12}  "
        f"{'Elapsed':>10}  {'Instant Rate'}"
    )
    print(header, flush=True)
    print("  " + "-" * (len(header) - 2), flush=True)


def download_single_session(client, args, file_list):
    """Download files sequentially in a single session with detailed log progress."""
    cos_endpoint = COS_ENDPOINTS.get(args.region, COS_ENDPOINTS["us-east"])
    prefix = args.prefix or ""
    results = []

    for i, (key, size) in enumerate(file_list):
        if stop_event.is_set():
            results.append({"key": key, "size": size, "success": False, "attempts": 0, "error": "cancelled"})
            continue

        if prefix and key.startswith(prefix):
            local_rel = key[len(prefix):]
        else:
            local_rel = key

        paths_list = [{"source": f"/{key}", "destination": local_rel}]
        transfer_spec = {
            "session_initiation": {
                "icos": {
                    "api_key": args.api_key,
                    "bucket": args.bucket,
                    "ibm_service_instance_id": args.cos_instance_id,
                    "ibm_service_endpoint": cos_endpoint,
                }
            },
            "direction": "recv",
            "title": f"Download {os.path.basename(key)}",
            "assets": {
                "destination_root": args.dest,
                "paths": paths_list,
            },
            "resume_policy": "sparse_checksum",
            "overwrite": "diff",
            "rate_policy": "fixed",
            "target_rate_kbps": args.target_rate,
            "min_rate_kbps": args.min_rate,
        }

        transfer_request = pb.TransferRequest(
            transferType=pb.FILE_REGULAR,
            config=pb.TransferConfig(),
            transferSpec=json.dumps(transfer_spec),
        )

        result = {"key": key, "size": size, "success": False, "attempts": 0, "error": ""}

        for attempt in range(1, args.retries + 1):
            if stop_event.is_set():
                result["error"] = "cancelled"
                break

            result["attempts"] = attempt
            if attempt > 1:
                wait = min(10 * attempt, 60)
                log(f"Retry {attempt}/{args.retries} in {wait}s...")
                if stop_event.wait(timeout=wait):
                    result["error"] = "cancelled"
                    break

            _clean_ascp_logs()
            log(f"─── File {i + 1}/{len(file_list)} ───")
            log(f"Downloading [{attempt}/{args.retries}]: cos://{args.bucket}/{key} ({human_size(size)}) -> {args.dest}/{local_rel}")

            resp = client.StartTransfer(transfer_request)
            transfer_id = resp.transferId
            log(f"Transfer ID: {transfer_id}")

            _print_progress_header()
            t_start = time.time()
            tr = _tail_log_single(size)
            wall_s = time.time() - t_start
            print(flush=True)

            if tr["status"] == "cancelled":
                try:
                    client.StopTransfer(pb.StopTransferRequest(transferId=transfer_id))
                except Exception:
                    pass
                result["error"] = "cancelled"
                break

            if tr["status"] == "success":
                result["success"] = True
                result["rate"] = tr["rate"]
                result["elapsed"] = tr["elapsed"]
                result["wall_time"] = wall_s
                log(f"OK: {key} — {tr['rate']} in {tr['elapsed']} (wall {wall_s:.1f}s)")
                break
            else:
                result["error"] = f"status={tr['status']}"
                log(f"FAILED: {key} (status={tr['status']})")

        results.append(result)

    return results


def _tail_log_single(total_size):
    """Tail ascp log for single-session mode (detailed progress)."""
    log_path = os.path.join(LOG_DIR, "aspera-scp-transfer.log")
    result = {"status": "unknown", "rate": "N/A", "elapsed": "N/A"}
    deadline = time.time() + TRANSFER_TIMEOUT

    re_transfer_start = re.compile(r'FASP Transfer Start.*file="([^"]+)".*size=(\d+).*rate=([\d.]+\w+)')
    re_sender_prog = re.compile(r'prog t/f/e=(\d+)/(\d+)/(\d+).*drate=(\d+)')
    re_transfer_stop = re.compile(r'FASP Transfer Stop.*status=(\w+).*rate=([\d.]+\w+).*elapsed=([\d.]+)s')

    # Wait for log file
    for _ in range(60):
        if os.path.exists(log_path) or stop_event.is_set():
            break
        time.sleep(0.5)
    else:
        if stop_event.is_set():
            result["status"] = "cancelled"
            return result
        log("WARNING: ascp log not found, waiting blind...")

    file_positions = {}
    started = False
    last_tx_bytes = -1

    while time.time() < deadline and not stop_event.is_set():
        time.sleep(0.5)

        new_lines = []
        for lf in sorted(
            [f for f in os.listdir(LOG_DIR) if f.startswith("aspera-scp-transfer")],
            key=lambda x: os.path.getmtime(os.path.join(LOG_DIR, x)),
        ):
            path = os.path.join(LOG_DIR, lf)
            try:
                with open(path) as fh:
                    prev_pos = file_positions.get(lf, 0)
                    fh.seek(prev_pos)
                    chunk = fh.read()
                    file_positions[lf] = prev_pos + len(chunk)
                    if chunk:
                        new_lines.extend(chunk.splitlines())
            except OSError:
                pass

        for line in new_lines:
            if not started:
                m = re_transfer_start.search(line)
                if m:
                    started = True
                    log(f"FASP transfer started: {m.group(1)} rate={m.group(3)}")
                    continue

            m = re_sender_prog.search(line)
            if m:
                tx_bytes = int(m.group(1))
                if tx_bytes == 0 or tx_bytes == last_tx_bytes:
                    continue
                last_tx_bytes = tx_bytes
                elapsed_us = int(m.group(3))
                drate_bps = int(m.group(4))
                pct = tx_bytes / total_size * 100 if total_size > 0 else 0
                elapsed_s = elapsed_us / 1_000_000
                avg_rate = tx_bytes * 8 / elapsed_s if elapsed_s > 0 else 0

                line_out = (
                    f"  {pct:7.1f}%  {human_size(tx_bytes):>12}  "
                    f"{human_rate_bps(avg_rate):>12}  {elapsed_s:9.1f}s  "
                    f"[inst: {human_rate_bps(drate_bps)}]"
                )
                print(line_out, flush=True)
                continue

            m = re_transfer_stop.search(line)
            if m:
                result["status"] = m.group(1)
                result["rate"] = m.group(2)
                result["elapsed"] = m.group(3) + "s"
                return result

    if stop_event.is_set():
        result["status"] = "cancelled"
    else:
        result["status"] = "timeout"
    return result


# ─── Main orchestrator ─────────────────────────────────────────────

def run_download(args):
    # Create destination directory
    os.makedirs(args.dest, exist_ok=True)

    # List objects from COS
    log("Listing objects from COS...")
    all_objects = list_cos_objects(args)
    total_size = sum(size for _, size in all_objects)
    log(f"Found {len(all_objects)} object(s), total size: {human_size(total_size)}")

    if not all_objects:
        log("No objects found matching the specified prefix/key.")
        return

    # Resume log
    resume_log = args.resume_log
    if not resume_log:
        resume_log = str(Path(args.dest).resolve() / ".aspera_download_done.log")

    progress = DownloadProgress(resume_log)
    if args.reset:
        progress.reset()

    # Filter out already-completed files
    objects = [(k, s) for k, s in all_objects if not progress.is_done(k, s)]
    skipped = len(all_objects) - len(objects)
    if skipped:
        log(f"Skipping {skipped} already-completed file(s)")

    if not objects:
        log("All files already downloaded. Use --reset to start over.")
        return

    remaining_size = sum(size for _, size in objects)

    cos_endpoint = COS_ENDPOINTS.get(args.region, COS_ENDPOINTS["us-east"])
    log(f"Region:      {args.region} ({cos_endpoint})")
    log(f"Bucket:      {args.bucket}")
    if args.prefix:
        log(f"Prefix:      {args.prefix}")
    if args.key:
        log(f"Key:         {args.key}")
    log(f"Dest:        {args.dest}")
    log(f"Target rate: {human_rate_bps(args.target_rate * 1000)}")
    log(f"Sessions:    {args.sessions}")
    log(f"To download: {len(objects)}/{len(all_objects)} file(s), {human_size(remaining_size)}")
    log(f"Resume log:  {resume_log}")
    print(flush=True)

    # Dry run
    if args.dry_run:
        prefix = args.prefix or ""
        for key, size in objects:
            if prefix and key.startswith(prefix):
                local_rel = key[len(prefix):]
            else:
                local_rel = key
            log(f"[DRY RUN] cos://{args.bucket}/{key} ({human_size(size)}) -> {args.dest}/{local_rel}")
        log(f"Dry run complete: {len(objects)} file(s), {human_size(remaining_size)}")
        return

    # Start daemon
    daemon = start_transferd()

    def on_signal(signum=None, frame=None):
        stop_event.set()
        log("Ctrl+C received, cancelling download...")

    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)

    try:
        channel = grpc.insecure_channel(f"localhost:{GRPC_PORT}")
        client = pb_grpc.TransferServiceStub(channel)

        ver = client.GetAPIVersion(pb.APIVersionRequest())
        log(f"transferd API version: {ver.supportedVersions}")
        print(flush=True)

        results = []
        t_total_start = time.time()

        if args.sessions > 1:
            # ─── Multi-session mode ───
            _clean_ascp_logs()

            # Sort by size descending, round-robin into N groups
            sorted_objects = sorted(objects, key=lambda x: x[1], reverse=True)
            n_sessions = min(args.sessions, len(sorted_objects))
            session_groups = [[] for _ in range(n_sessions)]
            for i, obj in enumerate(sorted_objects):
                session_groups[i % n_sessions].append(obj)

            total_files = len(sorted_objects)
            log(f"Multi-session mode: {n_sessions} concurrent sessions, {total_files} file(s)")
            for i, grp in enumerate(session_groups, 1):
                grp_size = sum(s for _, s in grp)
                grp_names = ", ".join(os.path.basename(k) for k, _ in grp[:5])
                if len(grp) > 5:
                    grp_names += f" ... (+{len(grp) - 5} more)"
                slog(i, f"{len(grp)} file(s) ({human_size(grp_size)}): {grp_names}")

            # Progress tracking
            done_files = [0]
            done_bytes = [0]
            progress_lock = threading.Lock()

            def _on_file_done(key, size):
                progress.mark_done(key, size)
                with progress_lock:
                    done_files[0] += 1
                    done_bytes[0] += size
                elapsed_so_far = time.time() - t_total_start
                pct = done_bytes[0] / remaining_size * 100 if remaining_size > 0 else 100
                avg_mbps = done_bytes[0] * 8 / elapsed_so_far / 1_000_000 if elapsed_so_far > 0 else 0
                log(f">>> Overall: {done_files[0]}/{total_files} files "
                    f"({pct:.1f}%) | {human_size(done_bytes[0])}/{human_size(remaining_size)} | "
                    f"Avg {avg_mbps:.0f} Mbps")

            def _session_worker(sid, file_list):
                return download_batch(client, args, file_list,
                                      session_id=sid, on_file_done=_on_file_done)

            with ThreadPoolExecutor(max_workers=n_sessions) as pool:
                futures = {}
                for sid, grp in enumerate(session_groups, 1):
                    if stop_event.is_set():
                        break
                    fut = pool.submit(_session_worker, sid, grp)
                    futures[fut] = grp

                for fut in as_completed(futures):
                    task_results = fut.result()
                    for r in task_results:
                        results.append(r)

        else:
            # ─── Single-session mode ───
            dl_results = download_single_session(client, args, objects)
            for r in dl_results:
                results.append(r)
                if r["success"]:
                    progress.mark_done(r["key"], r["size"])

        total_elapsed = time.time() - t_total_start

        # Summary
        ok = [r for r in results if r["success"]]
        fail = [r for r in results if not r["success"]]
        ok_size = sum(r["size"] for r in ok)

        log("=" * 60)
        if stop_event.is_set():
            log(f"Download INTERRUPTED after {total_elapsed:.1f}s")
        else:
            log(f"Download complete in {total_elapsed:.1f}s")
        log(f"  Success: {len(ok)}/{len(results)} file(s) ({human_size(ok_size)})")
        if total_elapsed > 0 and ok_size > 0:
            avg_mbps = ok_size * 8 / total_elapsed / 1_000_000
            log(f"  Avg throughput: {avg_mbps:.1f} Mbps ({human_size(int(ok_size / total_elapsed))}/s)")
        if skipped:
            log(f"  Skipped (already done): {skipped} file(s)")
        if fail:
            cancelled = [r for r in fail if r.get("error") == "cancelled"]
            errors = [r for r in fail if r.get("error") != "cancelled"]
            if errors:
                log(f"  Failed: {len(errors)} file(s):")
                for r in errors:
                    log(f"    {r['key']} — {r['error']}")
            if cancelled:
                log(f"  Cancelled: {len(cancelled)} file(s)")
        log("=" * 60)

        if stop_event.is_set():
            log("Re-run the same command to continue.")
            sys.exit(130)
        elif fail:
            log("Re-run the same command to retry failed files.")
            sys.exit(1)

    finally:
        daemon.terminate()
        daemon.wait(timeout=5)
        log("transferd stopped")


def main():
    p = argparse.ArgumentParser(
        description="Download from IBM COS via Aspera Transfer SDK",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument("-b", "--bucket", required=True,
                   help="COS bucket name")
    p.add_argument("-p", "--prefix", default="",
                   help="Object key prefix to download (e.g. 'data/2026/')")
    p.add_argument("-k", "--key", default="",
                   help="Single object key to download")
    p.add_argument("-d", "--dest", required=True,
                   help="Local destination directory")
    p.add_argument("-r", "--region", default="us-east",
                   choices=sorted(COS_ENDPOINTS.keys()))
    p.add_argument("--api-key", default=os.environ.get("IBMCLOUD_API_KEY", ""),
                   help="IBM Cloud API key (or set IBMCLOUD_API_KEY)")
    p.add_argument("--api-key-file", default="",
                   help="Read API key from file (safer than --api-key)")
    p.add_argument("--cos-instance-id", default=os.environ.get("IBMCLOUD_COS_INSTANCE", ""),
                   help="COS service instance ID (or set IBMCLOUD_COS_INSTANCE)")
    p.add_argument("--target-rate", type=int, default=10000000,
                   help="Target rate in Kbps (default: 10000000 = 10 Gbps)")
    p.add_argument("--min-rate", type=int, default=100000,
                   help="Min rate in Kbps (default: 100000 = 100 Mbps)")
    p.add_argument("--retries", type=int, default=3,
                   help="Max attempts per file (default: 3)")
    p.add_argument("--sessions", type=int, default=1,
                   help="Number of concurrent download sessions (default: 1)")
    p.add_argument("--dry-run", action="store_true",
                   help="Show what would be downloaded without transferring")
    p.add_argument("--resume-log", default="",
                   help="Path to resume log (default: <dest>/.aspera_download_done.log)")
    p.add_argument("--reset", action="store_true",
                   help="Clear resume log and re-download all files")
    args = p.parse_args()

    # Resolve API key
    if args.api_key_file:
        try:
            args.api_key = Path(args.api_key_file).read_text().strip()
        except OSError as e:
            log(f"ERROR: Cannot read API key file: {e}")
            sys.exit(1)

    if not args.api_key and not args.dry_run:
        print("[ERROR] API key required.", file=sys.stderr, flush=True)
        sys.exit(1)
    if not args.cos_instance_id and not args.dry_run:
        print("[ERROR] COS instance ID required.", file=sys.stderr, flush=True)
        sys.exit(1)
    if not args.prefix and not args.key:
        print("[ERROR] Either --prefix or --key is required.", file=sys.stderr, flush=True)
        sys.exit(1)

    run_download(args)


if __name__ == "__main__":
    main()
