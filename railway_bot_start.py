#!/usr/bin/env python3
from __future__ import annotations

import os
import signal
import subprocess
import sys
import threading
import time

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

DEFAULTS = {
    "PYTHONUNBUFFERED": "1",
    "PORTRAIT_ONLY": "0",
    "ALLOW_LOCAL_LANDSCAPE": "1",
    "COPY_VIDEO": "1",
    "FILLER_KBPS": "0",
    "QUALITY": "origin",
    "ALLOW_H264_FALLBACK": "1",
    "DISABLE_WORKER_OFFLOAD": "1",
    "REQUIRE_BOT_READY": "1",
    "BUF_MB": "16",
    "PREFILL_PCT": "0",
    "X264_PRESET": "superfast",
    "VIDEO_BITRATE": "4500k",
    "LANDSCAPE_720_W": "1920",
    "LANDSCAPE_720_H": "1080",
    "LANDSCAPE_720_FPS": "30",
    "LANDSCAPE_720_BITRATE": "12000k",
    "LANDSCAPE_720_MINRATE": "8000k",
    "LANDSCAPE_720_MAXRATE": "18000k",
    "LANDSCAPE_720_BUFSIZE": "36000k",
    "LANDSCAPE_720_CRF": "15",
    "LANDSCAPE_720_PRESET": "superfast",
    "LANDSCAPE_720_SHARPEN": "0",
    "LANDSCAPE_CROP_X": "0.105",
    "LANDSCAPE_CROP_Y": "0.0",
    "LANDSCAPE_CROP_W": "0.788",
    "LANDSCAPE_CROP_H": "0.521",
    "REENCODE_THREADS": "0",
    "MY_NAME": "Live",
}

for key, val in DEFAULTS.items():
    os.environ.setdefault(key, val)

bot_token = os.environ.get("BOT_TOKEN", "").strip()
admin_id = os.environ.get("ADMIN_ID", "").strip()
admin_user = os.environ.get("ADMIN_USERNAME", "").strip()

if not bot_token:
    print("ERROR: Set BOT_TOKEN in environment variables.", file=sys.stderr, flush=True)
    sys.exit(1)

if not admin_id and not admin_user:
    print(
        "ERROR: Set ADMIN_ID (or ADMIN_USERNAME) in environment variables so only you can control the bot.",
        file=sys.stderr,
        flush=True,
    )
    sys.exit(1)

os.makedirs(os.path.join(BASE_DIR, "data"), exist_ok=True)
for flag in (
    "/tmp/supervisor_stop",
    "/tmp/reload_restreamer",
    "/tmp/restart_all_streams",
    "/tmp/daemon_ready",
    "/tmp/bot_ready",
):
    try:
        os.remove(flag)
    except FileNotFoundError:
        pass

STOP_EVENT = threading.Event()
PROCS: dict[str, subprocess.Popen] = {}
PROCS_LOCK = threading.Lock()
PID_FILES = {
    "BOT": "/tmp/bot.pid",
    "RESTREAMER": "/tmp/restreamer.pid",
}


def _stream_output(tag: str, pipe) -> None:
    try:
        for line in iter(pipe.readline, ""):
            if not line:
                break
            print(f"[{tag}] {line.rstrip()}", flush=True)
    except Exception:
        pass
    finally:
        try:
            pipe.close()
        except Exception:
            pass


def _supervise(tag: str, script: str) -> None:
    script_path = os.path.join(BASE_DIR, script)
    pidfile = PID_FILES.get(tag)
    while not STOP_EVENT.is_set() and not os.path.exists("/tmp/supervisor_stop"):
        print(f"[SUPERVISOR] starting {script}", flush=True)
        proc = subprocess.Popen(
            [sys.executable, script_path],
            cwd=BASE_DIR,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
        )
        if pidfile:
            try:
                with open(pidfile, "w", encoding="utf-8") as f:
                    f.write(str(proc.pid))
            except OSError:
                pass
        with PROCS_LOCK:
            PROCS[tag] = proc
        reader = threading.Thread(target=_stream_output, args=(tag, proc.stdout), daemon=True)
        reader.start()
        rc = proc.wait()
        reader.join(timeout=2)
        if pidfile:
            try:
                os.remove(pidfile)
            except FileNotFoundError:
                pass
        with PROCS_LOCK:
            PROCS.pop(tag, None)
        if STOP_EVENT.is_set() or os.path.exists("/tmp/supervisor_stop"):
            print(f"[SUPERVISOR] {script} stopped cleanly (rc={rc})", flush=True)
            break
        print(f"[SUPERVISOR] {script} exited (code={rc}); restarting in 3s", flush=True)
        STOP_EVENT.wait(3.0)


def _touch_stop_flag() -> None:
    try:
        with open("/tmp/supervisor_stop", "w", encoding="utf-8") as f:
            f.write("1")
    except OSError:
        pass


def _handle_handoff(signum, _frame) -> None:
    if STOP_EVENT.is_set():
        return
    print(f"[SUPERVISOR] received handoff signal {signum} (SIGUSR1); fast cutover without FCUnpublish...", flush=True)
    STOP_EVENT.set()
    _touch_stop_flag()
    with PROCS_LOCK:
        bot_proc = PROCS.get("BOT")
        restreamer_proc = PROCS.get("RESTREAMER")
    if bot_proc is not None:
        try:
            bot_proc.terminate()
        except Exception:
            pass
    if restreamer_proc is not None and hasattr(signal, "SIGUSR1"):
        try:
            restreamer_proc.send_signal(signal.SIGUSR1)
        except Exception:
            pass
    for pat in (["pkill", "-KILL", "-x", "ffmpeg"], ["pkill", "-KILL", "-x", "mbuffer"], ["pkill", "-KILL", "-f", r"flv_engine\.py"]):
        try:
            subprocess.run(pat, check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        except Exception:
            pass
    sys.exit(0)


def _handle_shutdown(signum, _frame) -> None:
    if STOP_EVENT.is_set():
        return
    print(f"[SUPERVISOR] received signal {signum}, shutting down...", flush=True)
    STOP_EVENT.set()
    _touch_stop_flag()
    with PROCS_LOCK:
        procs = list(PROCS.values())
    for p in procs:
        try:
            p.terminate()
        except Exception:
            pass
    deadline = time.monotonic() + 5.0
    for p in procs:
        remaining = max(0.1, deadline - time.monotonic())
        try:
            p.wait(timeout=remaining)
        except Exception:
            try:
                p.kill()
            except Exception:
                pass


signal.signal(signal.SIGTERM, _handle_shutdown)
signal.signal(signal.SIGINT, _handle_shutdown)
if hasattr(signal, "SIGUSR1"):
    signal.signal(signal.SIGUSR1, _handle_handoff)

t_bot = threading.Thread(target=_supervise, args=("BOT", "bot.py"), daemon=False)
t_restreamer = threading.Thread(target=_supervise, args=("RESTREAMER", "restreamer.py"), daemon=False)
t_bot.start()
t_restreamer.start()

t_bot.join()
t_restreamer.join()
