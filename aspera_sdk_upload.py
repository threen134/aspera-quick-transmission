#!/usr/bin/env python3
"""
Aspera Transfer SDK Upload to IBM Cloud COS - stable v2 adaptive-cooldown

Uses IBM Aspera Transfer SDK (gRPC daemon) for high-speed FASP transfer
to IBM Cloud Object Storage with real-time progress from ascp log.

Supports single files and directories, file-level resume tracking,
automatic retry with sparse_checksum resume, dry-run mode, and watchdog timeouts for stuck StartTransfer/no-progress sessions.

Requirements:
  - Aspera Transfer SDK installed (transferd daemon)
  - pip install grpcio grpcio-tools
  - Generate stubs: python3 -m grpc_tools.protoc -I<sdk>/api \
        --python_out=. --grpc_python_out=. <sdk>/api/transferd.proto

Usage:
  # Upload a single file
  python3 aspera_sdk_upload.py -s /data/file.bin -b my-bucket -r us-east

  # Upload a directory with prefix
  python3 aspera_sdk_upload.py -s /data/folder -b my-bucket -p backup/2026/

  # Dry run
  python3 aspera_sdk_upload.py -s /data/folder -b my-bucket --dry-run

  # Resume interrupted upload (automatic — just re-run the same command)
  python3 aspera_sdk_upload.py -s /data/folder -b my-bucket

  # Reset resume log and re-upload everything
  python3 aspera_sdk_upload.py -s /data/folder -b my-bucket --reset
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
try:
    import transferd_pb2 as pb
    import transferd_pb2_grpc as pb_grpc
except ImportError:
    import transfer_pb2 as pb
    import transfer_pb2_grpc as pb_grpc

def _detect_sdk():
    """Auto-detect Aspera Transfer SDK path and transferd binary.

    Supports two SDK layouts:
      - Legacy (v1.x): /opt/aspera-sdk/ibm-aspera-transfer-sdk-linux-amd64-1.1.8/sbin/transferd
      - New (v2.x):    /opt/aspera-sdk/linux-x86_64/asperatransferd
                        /opt/aspera-sdk/osx-arm64/asperatransferd

    Returns (sdk_base, transferd_bin) tuple.
    """
    import platform
    sysname = platform.system().lower()   # linux / darwin
    machine = platform.machine().lower()  # x86_64 / amd64 / arm64 / aarch64

    search_dirs = ["/opt/aspera-sdk", os.path.expanduser("~/aspera-sdk")]

    # --- New layout: platform subdirectory with asperatransferd binary ---
    if sysname == "darwin":
        platform_dirs = ["osx-arm64"] if machine in ("arm64", "aarch64") else ["osx-x86_64"]
    else:
        platform_dirs = ["linux-x86_64"] if machine in ("x86_64", "amd64") else [f"linux-{machine}"]

    for search_dir in search_dirs:
        for pdir in platform_dirs:
            bin_path = os.path.join(search_dir, pdir, "asperatransferd")
            if os.path.isfile(bin_path):
                return search_dir, bin_path

    # --- Legacy layout: ibm-aspera-transfer-sdk-<os>-<arch>-<ver>/sbin/transferd ---
    if sysname == "darwin":
        os_tag = "macos"
        arch_tag = "aarch64" if machine in ("arm64", "aarch64") else "x86_64"
    else:
        os_tag = "linux"
        arch_tag = "amd64" if machine in ("x86_64", "amd64") else machine

    pattern = f"ibm-aspera-transfer-sdk-{os_tag}-{arch_tag}"
    for search_dir in search_dirs:
        if not os.path.isdir(search_dir):
            continue
        matches = sorted(
            [d for d in os.listdir(search_dir) if d.startswith(pattern)],
            reverse=True,
        )
        if matches:
            base = os.path.join(search_dir, matches[0])
            return base, os.path.join(base, "sbin", "transferd")

    # Hard fallback
    return ("/opt/aspera-sdk/ibm-aspera-transfer-sdk-linux-amd64-1.1.8",
            "/opt/aspera-sdk/ibm-aspera-transfer-sdk-linux-amd64-1.1.8/sbin/transferd")


SDK_BASE, TRANSFERD_BIN = (
    (os.environ["ASPERA_SDK_BASE"], os.path.join(os.environ["ASPERA_SDK_BASE"], "sbin", "transferd"))
    if os.environ.get("ASPERA_SDK_BASE")
    else _detect_sdk()
)
GRPC_PORT = 55002
LOG_DIR = "/tmp/aspera-logs"
TRANSFER_TIMEOUT = 7200  # max seconds to wait for a single transfer
START_TRANSFER_TIMEOUT = 120  # max seconds to wait for gRPC StartTransfer to return
NO_PROGRESS_TIMEOUT = 300  # max seconds with no ascp log activity before cancelling/retrying

# Batch small files into one ascp session when total <= this threshold
BATCH_SIZE_THRESHOLD = 100 * 1024 * 1024  # 100 MiB
BATCH_COUNT_THRESHOLD = 100  # max files per batch

# Per StartTransfer limits (avoid transferd hang on huge transfer specs)
SUB_BATCH_MAX_FILES = 1
SUB_BATCH_MAX_BYTES = 10 * 1024 * 1024 * 1024  # 10 GiB
BATCH_COOLDOWN_SEC = 10

# Adaptive cooldown for v2-style safe mode:
# keep default one file per StartTransfer, but do not sleep 10s after tiny marker files.
SMALL_FILE_THRESHOLD_BYTES = 1 * 1024 * 1024   # <= 1 MiB is considered small
SMALL_BATCH_COOLDOWN_SEC = 0.5                 # cooldown after a small file/sub-batch
ZERO_BYTE_COOLDOWN_SEC = 0.5                   # cooldown after a 0-byte file/sub-batch
RESTART_TRANSFERD_EVERY_SMALL = 100            # restart transferd after N small/zero-byte successes; 0 disables
MAX_CONCURRENT_START_TRANSFER = 1

COS_ENDPOINTS = {
    "us-south": "https://s3.us-south.cloud-object-storage.appdomain.cloud",
    "us-east": "https://s3.us-east.cloud-object-storage.appdomain.cloud",
    "eu-de": "https://s3.eu-de.cloud-object-storage.appdomain.cloud",
    "eu-gb": "https://s3.eu-gb.cloud-object-storage.appdomain.cloud",
    "jp-tok": "https://s3.jp-tok.cloud-object-storage.appdomain.cloud",
    "au-syd": "https://s3.au-syd.cloud-object-storage.appdomain.cloud",
}

# Regex patterns for ascp log parsing
RE_TRANSFER_START = re.compile(r'FASP Transfer Start.*file="([^"]+)".*size=(\d+).*rate=([\d.]+\w+)')
RE_SENDER_PROG = re.compile(r'prog t/f/e=(\d+)/(\d+)/(\d+).*drate=(\d+)')
RE_TRANSFER_STOP = re.compile(r'FASP Transfer Stop.*status=(\w+).*rate=([\d.]+\w+).*elapsed=([\d.]+)s')

# Global stop event for graceful Ctrl+C
stop_event = threading.Event()

# Limit concurrent StartTransfer calls (transferd hangs with many large specs)
_start_transfer_sem = threading.Semaphore(MAX_CONCURRENT_START_TRANSFER)

# Lock for thread-safe console output
_print_lock = threading.Lock()


def _start_transfer(client, transfer_request):
    """Thread-safe StartTransfer with global concurrency limit and timeout.

    The original version could block forever at client.StartTransfer() when
    transferd/gRPC got stuck. A timeout turns that hang into a normal failure
    so the retry/resume logic can take over.
    """
    with _start_transfer_sem:
        try:
            return client.StartTransfer(transfer_request, timeout=START_TRANSFER_TIMEOUT)
        except grpc.RpcError as e:
            raise RuntimeError(f"StartTransfer timeout/error after {START_TRANSFER_TIMEOUT}s: {e}") from e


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


# ─── File collection ───────────────────────────────────────────────

def collect_files(source):
    """Returns list of (absolute_path, relative_key, file_size) tuples."""
    src = Path(source).resolve()
    if not src.exists():
        log(f"ERROR: Source path does not exist: {src}")
        sys.exit(1)

    if src.is_file():
        return [(str(src), src.name, src.stat().st_size)]

    if src.is_dir():
        files = []
        seen = set()
        for f in sorted(src.rglob("*")):
            if f.is_symlink() or not f.is_file():
                continue
            # Skip hidden files (dotfiles like .aspera_upload_done.log)
            if any(part.startswith(".") for part in f.relative_to(src).parts):
                continue
            real = str(f.resolve())
            if real in seen:
                continue
            seen.add(real)
            rel = f.relative_to(src)
            files.append((str(f), str(rel), f.stat().st_size))
        if not files:
            log(f"WARNING: No files found in directory: {src}")
        return files

    log(f"ERROR: Source is neither a file nor a directory: {src}")
    sys.exit(1)


# ─── Resume / checkpoint tracking ─────────────────────────────────

class UploadProgress:
    """Thread-safe tracker that persists completed uploads to a log file.

    Identity = sha256(absolute_path + size + mtime), so a modified file
    won't be falsely skipped.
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
    def _file_token(fpath, size, mtime):
        raw = f"{fpath}\x00{size}\x00{mtime}"
        return hashlib.sha256(raw.encode()).hexdigest()[:16]

    def is_done(self, fpath):
        st = os.stat(fpath)
        return self._file_token(fpath, st.st_size, st.st_mtime) in self._done

    def mark_done(self, fpath, size, rkey):
        mtime = os.path.getmtime(fpath)
        token = self._file_token(fpath, size, mtime)
        with self._lock:
            self._done.add(token)
            with open(self._path, "a") as f:
                f.write(f"{token}\t{size}\t{rkey}\n")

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
        # Port is in use — find and kill the process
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
            # lsof not available or no process found — try fuser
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
        "workers": {"max_concurrent": max(10, MAX_CONCURRENT_START_TRANSFER)},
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


def stop_transferd(proc, timeout=5):
    """Terminate transferd and any child ascp processes safely."""
    try:
        subprocess.run(["pkill", "-P", str(proc.pid)], capture_output=True, timeout=timeout)
    except Exception:
        pass
    try:
        proc.terminate()
        proc.wait(timeout=timeout)
    except Exception:
        try:
            proc.kill()
        except Exception:
            pass
    # Aspera can leave orphan ascp processes after gRPC timeouts. Clean them.
    try:
        subprocess.run(["pkill", "-f", "/bin/ascp"], capture_output=True, timeout=timeout)
    except Exception:
        pass
    log("transferd stopped")


def connect_client():
    """Create a fresh gRPC channel/client to the current transferd."""
    channel = grpc.insecure_channel(f"localhost:{GRPC_PORT}")
    client = pb_grpc.TransferServiceStub(channel)
    ver = client.GetAPIVersion(pb.APIVersionRequest())
    log(f"transferd API version: {ver.supportedVersions}")
    print(flush=True)
    return channel, client


# ─── ascp log progress monitor ────────────────────────────────────

def tail_log_for_progress(total_size, stop_event):
    """Tail ascp log and print real-time progress.

    Returns dict with status/rate/elapsed when transfer completes,
    or immediately if stop_event is set (Ctrl+C).
    """
    log_path = os.path.join(LOG_DIR, "aspera-scp-transfer.log")
    result = {"status": "unknown", "rate": "N/A", "elapsed": "N/A"}
    deadline = time.time() + TRANSFER_TIMEOUT

    # Wait for log file to appear
    for _ in range(60):
        if os.path.exists(log_path) or stop_event.is_set():
            break
        time.sleep(0.5)
    else:
        if stop_event.is_set():
            result["status"] = "cancelled"
            return result
        log("WARNING: ascp log not found, waiting blind...")
        while time.time() < deadline and not stop_event.is_set():
            time.sleep(2)
            for lf in sorted(
                [f for f in os.listdir(LOG_DIR) if f.startswith("aspera-scp-transfer")],
                key=lambda x: os.path.getmtime(os.path.join(LOG_DIR, x)),
                reverse=True,
            ):
                content = open(os.path.join(LOG_DIR, lf)).read()
                m = RE_TRANSFER_STOP.search(content)
                if m:
                    result["status"] = m.group(1)
                    result["rate"] = m.group(2)
                    result["elapsed"] = m.group(3) + "s"
                    return result
        if stop_event.is_set():
            result["status"] = "cancelled"
        else:
            log("ERROR: Transfer timed out waiting for ascp log")
            result["status"] = "timeout"
        return result

    # Track per-file read positions to handle log rotation correctly
    file_positions = {}
    started = False
    last_tx_bytes = -1
    file_count = 0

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

        if not new_lines:
            continue

        for line in new_lines:
            if not started:
                m = RE_TRANSFER_START.search(line)
                if m:
                    file_count += 1
                    if file_count == 1:
                        started = True
                        log(f"FASP transfer started: {m.group(1)} rate={m.group(3)}")
                    continue

            m = RE_SENDER_PROG.search(line)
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

            m = RE_TRANSFER_STOP.search(line)
            if m:
                result["status"] = m.group(1)
                result["rate"] = m.group(2)
                result["elapsed"] = m.group(3) + "s"
                return result

    if stop_event.is_set():
        result["status"] = "cancelled"
    else:
        log("ERROR: Transfer timed out after %ds" % TRANSFER_TIMEOUT)
        result["status"] = "timeout"
    return result


def _clean_ascp_logs():
    """Remove old ascp log files so progress tracking starts fresh."""
    os.makedirs(LOG_DIR, exist_ok=True)
    for f in os.listdir(LOG_DIR):
        if f.startswith("aspera-scp-transfer"):
            os.remove(os.path.join(LOG_DIR, f))


def _print_progress_header():
    header = (
        f"  {'Progress':>8}  {'Transferred':>12}  {'Avg Rate':>12}  "
        f"{'Elapsed':>10}  {'Instant Rate'}"
    )
    print(header, flush=True)
    print("  " + "-" * (len(header) - 2), flush=True)


# ─── Single file transfer ─────────────────────────────────────────

def transfer_one_file(client, args, source_path, dest_key, file_size):
    """Transfer a single file with retry. Returns result dict."""
    cos_endpoint = COS_ENDPOINTS.get(args.region, COS_ENDPOINTS["us-east"])
    result = {
        "file": source_path, "key": dest_key, "size": file_size,
        "success": False, "attempts": 0, "error": "",
        "rate": "N/A", "elapsed": "N/A",
    }

    transfer_spec = {
        "session_initiation": {
            "icos": {
                "api_key": args.api_key,
                "bucket": args.bucket,
                "ibm_service_instance_id": args.cos_instance_id,
                "ibm_service_endpoint": cos_endpoint,
            }
        },
        "direction": "send",
        "title": f"Upload {os.path.basename(source_path)}",
        "assets": {
            "destination_root": "/",
            "paths": [{"source": source_path, "destination": dest_key}],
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

    for attempt in range(1, args.retries + 1):
        if stop_event.is_set():
            result["error"] = "cancelled"
            return result

        result["attempts"] = attempt

        if attempt > 1:
            wait = min(10 * attempt, 60)
            log(f"Retry {attempt}/{args.retries} in {wait}s...")
            if stop_event.wait(timeout=wait):
                result["error"] = "cancelled"
                return result

        _clean_ascp_logs()

        log(f"Transferring [{attempt}/{args.retries}]: {source_path} ({human_size(file_size)}) -> cos://{args.bucket}/{dest_key}")
        resp = _start_transfer(client, transfer_request)
        transfer_id = resp.transferId
        log(f"Transfer ID: {transfer_id}")

        _print_progress_header()

        t_start = time.time()
        tr = tail_log_for_progress(file_size, stop_event)
        wall_s = time.time() - t_start
        print(flush=True)

        if tr["status"] == "cancelled":
            try:
                client.StopTransfer(pb.StopTransferRequest(transferId=transfer_id))
                log(f"Cancelled transfer {transfer_id}")
            except Exception:
                pass
            result["error"] = "cancelled"
            return result

        if tr["status"] == "success":
            result["success"] = True
            result["rate"] = tr["rate"]
            result["elapsed"] = tr["elapsed"]
            result["wall_time"] = wall_s
            log(f"OK: {dest_key} — {tr['rate']} in {tr['elapsed']} (wall {wall_s:.1f}s)")
            return result
        else:
            result["error"] = f"status={tr['status']}"
            log(f"FAILED: {dest_key} (status={tr['status']})")
            if attempt == args.retries:
                log(f"All {args.retries} attempts exhausted for {dest_key}")

    return result


# ─── Batch transfer (multiple small files in one ascp session) ────

def transfer_batch(client, args, file_list, prefix):
    """Transfer multiple files in a single ascp session."""
    cos_endpoint = COS_ENDPOINTS.get(args.region, COS_ENDPOINTS["us-east"])
    total_size = sum(fs for _, _, fs in file_list)

    paths = []
    for fpath, rkey, _ in file_list:
        dest_key = prefix + rkey
        paths.append({"source": fpath, "destination": dest_key})

    transfer_spec = {
        "session_initiation": {
            "icos": {
                "api_key": args.api_key,
                "bucket": args.bucket,
                "ibm_service_instance_id": args.cos_instance_id,
                "ibm_service_endpoint": cos_endpoint,
            }
        },
        "direction": "send",
        "title": f"Batch upload ({len(file_list)} files)",
        "assets": {
            "destination_root": "/",
            "paths": paths,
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

    _clean_ascp_logs()

    log(f"Batch transferring {len(file_list)} files ({human_size(total_size)}) -> cos://{args.bucket}/{prefix}")
    resp = _start_transfer(client, transfer_request)
    transfer_id = resp.transferId
    log(f"Transfer ID: {transfer_id}")

    _print_progress_header()

    t_start = time.time()
    tr = tail_log_for_progress(total_size, stop_event)
    wall_s = time.time() - t_start
    print(flush=True)

    results = []
    if tr["status"] == "cancelled":
        try:
            client.StopTransfer(pb.StopTransferRequest(transferId=transfer_id))
            log(f"Cancelled transfer {transfer_id}")
        except Exception:
            pass
        for fpath, rkey, fsize in file_list:
            results.append({
                "file": fpath, "key": prefix + rkey, "size": fsize,
                "success": False, "attempts": 1, "error": "cancelled",
            })
    elif tr["status"] == "success":
        log(f"OK: batch {len(file_list)} files — {tr['rate']} in {tr['elapsed']} (wall {wall_s:.1f}s)")
        for fpath, rkey, fsize in file_list:
            results.append({
                "file": fpath, "key": prefix + rkey, "size": fsize,
                "success": True, "attempts": 1,
                "rate": tr["rate"], "elapsed": tr["elapsed"],
            })
    else:
        log(f"FAILED: batch (status={tr['status']})")
        for fpath, rkey, fsize in file_list:
            results.append({
                "file": fpath, "key": prefix + rkey, "size": fsize,
                "success": False, "attempts": 1, "error": f"status={tr['status']}",
            })

    return results


def _build_transfer_spec(args, paths_list):
    """Build transfer_spec dict common to both single and batch poll modes."""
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
        "direction": "send",
        "title": f"Upload ({len(paths_list)} file(s))",
        "assets": {
            "destination_root": "/",
            "paths": paths_list,
        },
        "resume_policy": "sparse_checksum",
        "overwrite": "diff",
        "rate_policy": "fixed",
        "target_rate_kbps": args.target_rate,
        "min_rate_kbps": args.min_rate,
    }


def _poll_transfer(client, transfer_id, sid, total_size, source_files=None, on_file_done=None):
    """Poll transfer completion by parsing ascp log with thread-ID correlation.

    This version adds a no-progress watchdog. If ascp/transferd stops writing
    useful log lines for NO_PROGRESS_TIMEOUT seconds, the transfer is stopped
    and reported as failed. That prevents the script from hanging forever while
    showing no traffic and no new progress.
    """
    t0 = time.time()
    last_status_print = 0
    last_activity_time = time.time()
    # Snapshot current log file sizes so we only read new lines written after
    # this transfer was started — prevents stale Stop lines from earlier
    # batches being counted, without needing _clean_ascp_logs().
    log_pos = {}
    os.makedirs(LOG_DIR, exist_ok=True)
    for lf in os.listdir(LOG_DIR):
        if lf.startswith("aspera-scp-transfer"):
            try:
                log_pos[lf] = os.path.getsize(os.path.join(LOG_DIR, lf))
            except OSError:
                pass

    re_thread_id = re.compile(r'\[([0-9a-f]+-[0-9a-f]+)\]')
    re_session_start = re.compile(r'FASP Session Start.*source=(\S+)')
    # Capture the source file from stop lines when present. This makes per-file
    # completion marking more reliable than relying only on stop order.
    re_xfer_stop = re.compile(
        r'FASP Transfer Stop.*status=(\w+).*?(?:file="([^"]+)".*?)?rate=([\d.]+\w+).*?elapsed=([\d.]+)s'
    )
    re_prog = re.compile(r'prog t/f/e=(\d+)/(\d+)/(\d+).*drate=(\d+)')

    source_set = set(source_files) if source_files else None
    files_in_transfer = len(source_files) if source_files else 1
    my_thread_ids = set()
    stops_seen = 0
    last_tx_bytes = -1

    def _stop_transfer_safely(reason):
        try:
            client.StopTransfer(pb.StopTransferRequest(transferId=transfer_id))
            slog(sid, f"Stopped transfer {transfer_id}: {reason}")
        except Exception as e:
            slog(sid, f"StopTransfer failed after {reason}: {e}")

    while not stop_event.is_set():
        time.sleep(1)
        now = time.time()
        elapsed = now - t0

        if elapsed > TRANSFER_TIMEOUT:
            _stop_transfer_safely("overall timeout")
            slog(sid, f"Timeout after {TRANSFER_TIMEOUT}s")
            return {"success": False, "error": "timeout", "elapsed": f"{elapsed:.1f}s"}

        # If the session is alive but no progress/session/stop lines appear for
        # a long time, it is usually stuck. Cancel it so caller can retry.
        idle = now - last_activity_time
        if idle > NO_PROGRESS_TIMEOUT:
            _stop_transfer_safely(f"no progress for {NO_PROGRESS_TIMEOUT}s")
            slog(sid, f"No progress for {NO_PROGRESS_TIMEOUT}s, will retry or exit")
            return {"success": False, "error": "no_progress_timeout", "elapsed": f"{elapsed:.1f}s"}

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
                        last_activity_time = time.time()
                continue

            # Ignore progress/stop lines until we have seen a Session Start
            # for one of the exact source files in this transfer. This prevents
            # stale log lines from older batches from being counted as success.
            if source_set is not None and thread_id not in my_thread_ids:
                continue

            m = re_prog.search(line)
            if m:
                tx_bytes = int(m.group(1))
                drate_bps = int(m.group(4))

                # Any increasing byte count is real activity, even if we do not
                # print every single line.
                if tx_bytes > last_tx_bytes:
                    last_tx_bytes = tx_bytes
                    last_activity_time = time.time()

                if tx_bytes > 0 and total_size > 0 and elapsed - last_status_print >= 5:
                    last_status_print = elapsed
                    pct = tx_bytes / total_size * 100
                    slog(sid, f"{pct:5.1f}%  {human_size(tx_bytes):>10}  "
                         f"{human_rate_bps(drate_bps):>10}  ({elapsed:.0f}s)")
                continue

            m = re_xfer_stop.search(line)
            if m:
                last_activity_time = time.time()
                status = m.group(1)
                stopped_file = m.group(2)
                rate = m.group(3)
                xfer_elapsed = m.group(4) + "s"
                if status == "success":
                    stops_seen += 1
                    name = os.path.basename(stopped_file) if stopped_file else "unknown"
                    slog(sid, f"[{stops_seen}/{files_in_transfer}] done — {name} — {rate} in {xfer_elapsed}")
                    if on_file_done:
                        on_file_done(stopped_file, stops_seen - 1)
                    if stops_seen >= files_in_transfer:
                        wall = time.time() - t0
                        rate_mbps = total_size * 8 / wall / 1_000_000 if wall > 0 else 0
                        return {
                            "success": True, "error": "",
                            # Use the ascp-reported transfer rate/elapsed for display.
                            # wall may be small if the poller attaches late.
                            "rate": rate,
                            "elapsed": xfer_elapsed,
                            "wall_time": wall,
                            "ascp_rate": rate,
                            "ascp_elapsed": xfer_elapsed,
                        }
                else:
                    return {"success": False, "error": f"ascp status={status}", "elapsed": f"{elapsed:.1f}s"}

        if elapsed - last_status_print >= 20:
            last_status_print = elapsed
            slog(sid, f"transferring... ({elapsed:.0f}s, idle {idle:.0f}s)")

    _stop_transfer_safely("cancelled")
    return {"success": False, "error": "cancelled", "elapsed": f"{time.time() - t0:.1f}s"}

def transfer_one_file_poll(client, args, source_path, dest_key, file_size, session_id=0):
    """Transfer a single file with retry, using ascp log polling."""
    result = {
        "file": source_path, "key": dest_key, "size": file_size,
        "rkey": dest_key, "success": False, "attempts": 0, "error": "",
        "rate": "N/A", "elapsed": "N/A",
    }

    paths_list = [{"source": source_path, "destination": dest_key}]
    transfer_spec = _build_transfer_spec(args, paths_list)
    transfer_spec["title"] = f"S{session_id} {os.path.basename(source_path)}"

    transfer_request = pb.TransferRequest(
        transferType=pb.FILE_REGULAR,
        config=pb.TransferConfig(),
        transferSpec=json.dumps(transfer_spec),
    )

    for attempt in range(1, args.retries + 1):
        if stop_event.is_set():
            result["error"] = "cancelled"
            return result

        result["attempts"] = attempt

        if attempt > 1:
            wait = min(10 * attempt, 60)
            slog(session_id, f"Retry {attempt}/{args.retries} in {wait}s...")
            if stop_event.wait(timeout=wait):
                result["error"] = "cancelled"
                return result

        slog(session_id, f"[{attempt}/{args.retries}] {source_path} ({human_size(file_size)}) -> {dest_key}")
        try:
            resp = _start_transfer(client, transfer_request)
        except Exception as e:
            result["error"] = f"StartTransfer failed: {e}"
            slog(session_id, f"FAILED before Transfer ID: {e}")
            if attempt == args.retries:
                slog(session_id, f"All {args.retries} attempts exhausted for {dest_key}")
            continue

        slog(session_id, f"Transfer ID: {resp.transferId}")

        tr = _poll_transfer(client, resp.transferId, session_id, file_size,
                            source_files=[source_path])

        if tr["error"] == "cancelled":
            result["error"] = "cancelled"
            return result

        if tr["success"]:
            result["success"] = True
            result["rate"] = tr["rate"]
            result["elapsed"] = tr["elapsed"]
            result["wall_time"] = tr.get("wall_time", 0)
            slog(session_id, f"OK: {dest_key} — {tr['rate']} in {tr['elapsed']}")
            return result
        else:
            result["error"] = tr["error"]
            slog(session_id, f"FAILED: {dest_key} ({tr['error']})")
            if attempt == args.retries:
                slog(session_id, f"All {args.retries} attempts exhausted for {dest_key}")

    return result


def transfer_batch_poll(client, args, file_list, prefix, session_id=0, on_file_done=None):
    """Transfer multiple files in one session, using ascp log polling.

    Adds retry handling around StartTransfer and the polling watchdog. If
    StartTransfer hangs, the gRPC timeout in _start_transfer raises an error;
    if transferd/ascp becomes idle, _poll_transfer returns no_progress_timeout.
    Both cases are retried up to args.retries.
    """
    total_size = sum(fs for _, _, fs in file_list)

    paths_list = []
    for fpath, rkey, _ in file_list:
        dest_key = prefix + rkey
        paths_list.append({"source": fpath, "destination": dest_key})

    transfer_spec = _build_transfer_spec(args, paths_list)
    transfer_spec["title"] = f"S{session_id} batch ({len(file_list)} files)"

    transfer_request = pb.TransferRequest(
        transferType=pb.FILE_REGULAR,
        config=pb.TransferConfig(),
        transferSpec=json.dumps(transfer_spec),
    )

    file_map = {fpath: (fpath, rkey, fsize) for fpath, rkey, fsize in file_list}

    def _per_file_cb(stopped_file, file_index):
        if not on_file_done:
            return

        item = None
        if stopped_file:
            item = file_map.get(stopped_file)
            if item is None:
                # Fallback for normalized/relative paths in some ascp log formats.
                for fpath, rkey, fsize in file_list:
                    if os.path.basename(fpath) == os.path.basename(stopped_file):
                        item = (fpath, rkey, fsize)
                        break

        if item is None and file_index < len(file_list):
            item = file_list[file_index]

        if item is not None:
            fpath, rkey, fsize = item
            on_file_done(fpath, fsize, rkey)

    last_error = "unknown"
    last_tr = None

    for attempt in range(1, args.retries + 1):
        if stop_event.is_set():
            last_error = "cancelled"
            break

        if attempt > 1:
            wait = min(10 * attempt, 60)
            slog(session_id, f"Retry batch {attempt}/{args.retries} in {wait}s...")
            if stop_event.wait(timeout=wait):
                last_error = "cancelled"
                break

        slog(session_id, f"[{attempt}/{args.retries}] Batch {len(file_list)} files "
             f"({human_size(total_size)}) -> cos://{args.bucket}/{prefix}")

        try:
            resp = _start_transfer(client, transfer_request)
        except Exception as e:
            last_error = f"StartTransfer failed: {e}"
            slog(session_id, f"FAILED before Transfer ID: {e}")
            continue

        slog(session_id, f"Transfer ID: {resp.transferId}")

        tr = _poll_transfer(client, resp.transferId, session_id, total_size,
                            source_files=[fpath for fpath, _, _ in file_list],
                            on_file_done=_per_file_cb)
        last_tr = tr

        if tr.get("success"):
            results = []
            for fpath, rkey, fsize in file_list:
                dest_key = prefix + rkey
                results.append({
                    "file": fpath, "key": dest_key, "size": fsize, "rkey": rkey,
                    "success": True, "attempts": attempt,
                    "rate": tr["rate"], "elapsed": tr["elapsed"],
                })
            slog(session_id, f"OK: all {len(file_list)} files — {tr['rate']} in {tr['elapsed']}")
            return results

        last_error = tr.get("error", "unknown")
        slog(session_id, f"FAILED: batch ({last_error})")
        if last_error == "cancelled":
            break

    # Exhausted retries or cancelled.
    results = []
    for fpath, rkey, fsize in file_list:
        dest_key = prefix + rkey
        results.append({
            "file": fpath, "key": dest_key, "size": fsize, "rkey": rkey,
            "success": False, "attempts": args.retries,
            "error": last_error,
            "rate": (last_tr or {}).get("rate", "N/A"),
            "elapsed": (last_tr or {}).get("elapsed", "N/A"),
        })

    slog(session_id, f"FAILED: batch after retries ({last_error})")
    return results


# ─── Main orchestrator ─────────────────────────────────────────────

def run_upload(args):
    all_files = collect_files(args.source)
    total_size = sum(fsize for _, _, fsize in all_files)
    log(f"Found {len(all_files)} file(s), total size: {human_size(total_size)}")

    if not all_files:
        return

    prefix = args.prefix
    if prefix and not prefix.endswith("/"):
        prefix += "/"

    resume_log = args.resume_log
    if not resume_log:
        src = Path(args.source).resolve()
        parent = src.parent if src.is_file() else src
        resume_log = str(parent / ".aspera_upload_done.log")

    progress = UploadProgress(resume_log)
    if args.reset:
        progress.reset()

    files = [(fp, rk, fs) for fp, rk, fs in all_files if not progress.is_done(fp)]
    skipped = len(all_files) - len(files)
    if skipped:
        log(f"Skipping {skipped} already-completed file(s)")

    if not files:
        log("All files already uploaded. Use --reset to start over.")
        return

    remaining_size = sum(fs for _, _, fs in files)

    log(f"Region:      {args.region} ({COS_ENDPOINTS.get(args.region, COS_ENDPOINTS['us-east'])})")
    log(f"Bucket:      {args.bucket}")
    if prefix:
        log(f"Prefix:      {prefix}")
    log(f"Target rate: {human_rate_bps(args.target_rate * 1000)}")
    log(f"Sessions:    {args.sessions}")
    log(f"Sub-batch:   max {args.sub_batch_max_files} files / {human_size(args.sub_batch_max_bytes)} per StartTransfer")
    log(f"Cooldown:    {args.batch_cooldown}s after each sub-batch")
    log(f"Restart TD:  {args.restart_transferd_each_batch}")
    log(f"To upload:   {len(files)}/{len(all_files)} file(s), {human_size(remaining_size)}")
    log(f"Resume log:  {resume_log}")
    print(flush=True)

    if args.dry_run:
        for fpath, rkey, fsize in files:
            dest_key = prefix + rkey
            log(f"[DRY RUN] {fpath} ({human_size(fsize)}) -> cos://{args.bucket}/{dest_key}")
        log(f"Dry run complete: {len(files)} file(s), {human_size(remaining_size)}")
        return

    daemon = start_transferd()
    channel = None
    client = None
    client_lock = threading.Lock()

    def on_signal(signum=None, frame=None):
        stop_event.set()
        log("Ctrl+C received, cancelling transfer...")

    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)

    def restart_transferd_and_client(reason):
        """Restart transferd and refresh the gRPC client.

        This is useful for the observed issue where the first batch succeeds,
        but the next StartTransfer call hangs until DEADLINE_EXCEEDED.
        """
        nonlocal daemon, channel, client
        with client_lock:
            log(f"Restarting transferd: {reason}")
            try:
                stop_transferd(daemon)
            except Exception as e:
                log(f"WARNING: error while stopping transferd: {e}")
            daemon = start_transferd()
            channel, client = connect_client()

    try:
        channel, client = connect_client()

        results = []
        t_total_start = time.time()

        small_batch = []
        small_batch_size = 0
        batches = []

        for fpath, rkey, fsize in files:
            if fsize > BATCH_SIZE_THRESHOLD:
                if small_batch:
                    batches.append(("batch", list(small_batch)))
                    small_batch = []
                    small_batch_size = 0
                batches.append(("single", (fpath, rkey, fsize)))
            else:
                small_batch.append((fpath, rkey, fsize))
                small_batch_size += fsize
                if len(small_batch) >= BATCH_COUNT_THRESHOLD or small_batch_size >= BATCH_SIZE_THRESHOLD:
                    batches.append(("batch", list(small_batch)))
                    small_batch = []
                    small_batch_size = 0
        if small_batch:
            batches.append(("batch", list(small_batch)))

        def _task_size(item):
            t, d = item
            if t == "single":
                return d[2]
            return sum(f[2] for f in d)
        batches.sort(key=_task_size, reverse=True)

        _clean_ascp_logs()

        all_task_files = []
        for batch_type, batch_data in batches:
            if batch_type == "single":
                all_task_files.append(batch_data)
            else:
                all_task_files.extend(batch_data)
        all_task_files.sort(key=lambda x: x[2], reverse=True)

        n_sessions = min(args.sessions, len(all_task_files))
        session_groups = [[] for _ in range(n_sessions)]
        for i, file_tuple in enumerate(all_task_files):
            session_groups[i % n_sessions].append(file_tuple)

        # Barrier for multi-session restart coordination.
        # After each batch round, all sessions wait at the barrier;
        # the barrier action restarts transferd once for everyone.
        def _barrier_restart():
            if not stop_event.is_set():
                restart_transferd_and_client("between batch rounds (barrier)")

        _round_barrier = (
            threading.Barrier(n_sessions, action=_barrier_restart)
            if n_sessions > 1
            else None
        )

        total_files = len(all_task_files)
        log(f"{n_sessions} session(s), {total_files} file(s)")
        for i, grp in enumerate(session_groups, 1):
            grp_size = sum(f[2] for f in grp)
            grp_names = ", ".join(os.path.basename(f[0]) for f in grp)
            slog(i, f"{len(grp)} file(s) ({human_size(grp_size)}): {grp_names}")

        done_files = [0]
        done_bytes = [0]
        done_seen = set()
        progress_lock = threading.Lock()

        def _on_file_done(fpath, fsize, rkey):
            # ascp logs may occasionally contain duplicated stop lines. Do not
            # count the same local file twice, otherwise Overall can exceed 100%.
            with progress_lock:
                if fpath in done_seen:
                    return
                done_seen.add(fpath)
                progress.mark_done(fpath, fsize, rkey)
                done_files[0] += 1
                done_bytes[0] += fsize

                elapsed_so_far = time.time() - t_total_start
                pct = done_bytes[0] / remaining_size * 100 if remaining_size > 0 else 100
                avg_mbps = done_bytes[0] * 8 / elapsed_so_far / 1_000_000 if elapsed_so_far > 0 else 0

            log(f">>> Overall: {done_files[0]}/{total_files} files "
                f"({pct:.1f}%) | {human_size(done_bytes[0])}/{human_size(remaining_size)} | "
                f"Avg {avg_mbps:.0f} Mbps")

        def _session_worker(sid, file_list):
            """One session: v2-safe transfer mode with adaptive cooldown.

            Default remains one file per StartTransfer because
            --sub-batch-max-files defaults to 1. This keeps 0-byte .done files
            compatible with transferd, while avoiding a fixed 10s sleep after
            every tiny file.
            """
            results = []
            batch, batch_bytes = [], 0
            small_done_since_restart = 0

            def _is_zero_batch(batch_items):
                return bool(batch_items) and all(item[2] == 0 for item in batch_items)

            def _is_small_batch(batch_items):
                return bool(batch_items) and all(item[2] <= args.small_file_threshold_bytes for item in batch_items)

            def _flush():
                nonlocal batch, batch_bytes, client, small_done_since_restart
                if not batch or stop_event.is_set():
                    batch, batch_bytes = [], 0
                    return

                this_is_zero = _is_zero_batch(batch)
                this_is_small = _is_small_batch(batch)

                with client_lock:
                    cur_client = client

                if this_is_zero:
                    slog(sid, f"zero-byte file/sub-batch: {len(batch)} file(s)")
                elif this_is_small:
                    slog(sid, f"small-file sub-batch: {len(batch)} file(s), {human_size(batch_bytes)}")

                batch_results = transfer_batch_poll(
                    cur_client, args, batch, prefix,
                    session_id=sid, on_file_done=_on_file_done,
                )
                results.extend(batch_results)

                failed_start = any(
                    (not r.get("success")) and (
                        "StartTransfer" in r.get("error", "")
                        or "DEADLINE" in r.get("error", "")
                    )
                    for r in batch_results
                )

                success_count = sum(1 for r in batch_results if r.get("success"))
                if this_is_small or this_is_zero:
                    small_done_since_restart += success_count

                batch, batch_bytes = [], 0

                # Adaptive cooldown:
                #   - 0B marker files: very short sleep
                #   - small json/metadata files: short sleep
                #   - large data files: original v2 cooldown
                if this_is_zero:
                    cooldown = args.zero_byte_cooldown
                elif this_is_small:
                    cooldown = args.small_batch_cooldown
                else:
                    cooldown = args.batch_cooldown

                if not stop_event.is_set() and cooldown > 0:
                    slog(sid, f"cooldown {cooldown}s before next batch...")
                    stop_event.wait(timeout=cooldown)

                # Multi-session: use barrier to sync all sessions between
                # rounds, then restart transferd once (barrier action).
                # This avoids the daemon getting stuck after concurrent
                # transfers complete.
                if _round_barrier is not None and not stop_event.is_set():
                    try:
                        slog(sid, "waiting at barrier for other sessions...")
                        _round_barrier.wait(timeout=30)
                        # After barrier, refresh client reference
                        with client_lock:
                            cur_client = client
                    except threading.BrokenBarrierError:
                        slog(sid, "barrier broken, restarting transferd solo")
                        restart_transferd_and_client("barrier broken")
                    small_done_since_restart = 0
                else:
                    # Single-session restart policy:
                    #   1) always restart after StartTransfer failure;
                    #   2) keep old v2 behavior when --restart-transferd-each-batch is set;
                    #   3) optionally restart every N tiny/zero-byte files.
                    should_periodic_restart = (
                        args.restart_transferd_every_small > 0
                        and small_done_since_restart >= args.restart_transferd_every_small
                    )

                    if (not stop_event.is_set()) and (
                        failed_start or args.restart_transferd_each_batch or should_periodic_restart
                    ):
                        if failed_start:
                            reason = "after StartTransfer failure"
                        elif args.restart_transferd_each_batch:
                            reason = "after sub-batch"
                        else:
                            reason = f"after {small_done_since_restart} small/zero-byte file(s)"

                        restart_transferd_and_client(reason)
                        small_done_since_restart = 0

            for item in file_list:
                fpath, rkey, fsize = item
                if batch and (
                    len(batch) >= args.sub_batch_max_files
                    or batch_bytes + fsize > args.sub_batch_max_bytes
                ):
                    _flush()
                batch.append(item)
                batch_bytes += fsize

            _flush()
            return results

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

        total_elapsed = time.time() - t_total_start

        ok = [r for r in results if r["success"]]
        fail = [r for r in results if not r["success"]]
        ok_size = sum(r["size"] for r in ok)

        log("=" * 60)
        if stop_event.is_set():
            log(f"Upload INTERRUPTED after {total_elapsed:.1f}s")
        else:
            log(f"Upload complete in {total_elapsed:.1f}s")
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
                    log(f"    {r['file']} — {r['error']}")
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
        stop_transferd(daemon)


def main():
    global START_TRANSFER_TIMEOUT, NO_PROGRESS_TIMEOUT

    p = argparse.ArgumentParser(
        description="Upload to IBM COS via Aspera Transfer SDK",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument("-s", "--source", required=True,
                   help="Source file or directory")
    p.add_argument("-b", "--bucket", required=True,
                   help="COS bucket name")
    p.add_argument("-p", "--prefix", default="",
                   help="Object key prefix (e.g. 'data/2026/')")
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
                   help="Number of concurrent transfer sessions (default: 1)")
    p.add_argument("--start-timeout", type=int, default=START_TRANSFER_TIMEOUT,
                   help="Seconds to wait for gRPC StartTransfer before retrying (default: 120)")
    p.add_argument("--no-progress-timeout", type=int, default=NO_PROGRESS_TIMEOUT,
                   help="Seconds with no ascp progress before cancelling/retrying (default: 300)")
    p.add_argument("--sub-batch-max-files", type=int, default=SUB_BATCH_MAX_FILES,
                   help="Max files per StartTransfer sub-batch (default: 1, safer for WSL/transferd)")
    p.add_argument("--sub-batch-max-gib", type=float, default=SUB_BATCH_MAX_BYTES / (1024 ** 3),
                   help="Max GiB per StartTransfer sub-batch (default: 10)")
    p.add_argument("--batch-cooldown", type=float, default=BATCH_COOLDOWN_SEC,
                   help="Seconds to wait after each large-file sub-batch before starting next one (default: 10)")
    p.add_argument("--small-file-threshold-kib", type=float, default=SMALL_FILE_THRESHOLD_BYTES / 1024,
                   help="Files <= this size use short cooldown but still one StartTransfer per file by default (default: 1024 KiB)")
    p.add_argument("--small-batch-cooldown", type=float, default=SMALL_BATCH_COOLDOWN_SEC,
                   help="Seconds to wait after each small-file StartTransfer/sub-batch (default: 0.5)")
    p.add_argument("--zero-byte-cooldown", type=float, default=ZERO_BYTE_COOLDOWN_SEC,
                   help="Seconds to wait after each zero-byte file StartTransfer/sub-batch (default: 0.5)")
    p.add_argument("--restart-transferd-every-small", type=int, default=RESTART_TRANSFERD_EVERY_SMALL,
                   help="Restart transferd after every N successful small/zero-byte files; 0 disables (default: 100)")
    p.add_argument("--restart-transferd-each-batch", action="store_true",
                   help="Restart transferd after each sub-batch. Most stable when every second batch hangs.")
    p.add_argument("--dry-run", action="store_true",
                   help="Show what would be uploaded without transferring")
    p.add_argument("--resume-log", default="",
                   help="Path to resume log (default: <source_dir>/.aspera_upload_done.log)")
    p.add_argument("--reset", action="store_true",
                   help="Clear resume log and re-upload all files")
    args = p.parse_args()

    START_TRANSFER_TIMEOUT = args.start_timeout
    NO_PROGRESS_TIMEOUT = args.no_progress_timeout
    args.sub_batch_max_bytes = int(args.sub_batch_max_gib * 1024 * 1024 * 1024)
    args.small_file_threshold_bytes = int(args.small_file_threshold_kib * 1024)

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

    run_upload(args)


if __name__ == "__main__":
    main()