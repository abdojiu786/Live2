#!/usr/bin/env python3
from __future__ import annotations

import asyncio
import gc
import html
import http.server
import json
import os
import queue
import re
import shlex
import signal
import socketserver
import struct
import subprocess
import sys
import threading
import time
from typing import Optional
from urllib.parse import parse_qs, urlsplit

import psutil
import requests
import streamlink

from flv_engine import (
    FlvSessionSplicer,
    PACE_BUFFER_SEC,
    PrewarmRingBuffer,
    PrewarmSink,
    QueueStreamReader,
    StreamStalled,
    env_value,
    run_filler,
)
from state_store import (
    DATA_DIR,
    ensure_data_dir,
    load_global_config,
    load_streams,
    mutate_streams,
    prune_statuses,
    save_global_config,
    save_streams,
    update_cluster_metric,
    update_stream_status,
)

try:
    import resource
except ImportError:  # Windows test compatibility
    resource = None

try:
    from TikTokLive import TikTokLiveClient
    from TikTokLive.events import ConnectEvent, LiveEndEvent

    TIKTOKLIVE_IMPORT_ERROR = None
except Exception as exc:
    TikTokLiveClient = None
    TIKTOKLIVE_IMPORT_ERROR = exc



MY_NAME = env_value("MY_NAME", "Runner")
BOT_TOKEN = os.environ.get("BOT_TOKEN", "").strip()

QUALITY = env_value("QUALITY", "h264_hd")
ALLOW_H264_FALLBACK = env_value("ALLOW_H264_FALLBACK", 0, int)
COPY_VIDEO = env_value("COPY_VIDEO", 1, int)
FILLER_KBPS = env_value("FILLER_KBPS", 3850, int)

AUDIO_BITRATE = env_value("AUDIO_BITRATE", "128k")
AUDIO_RATE = env_value("AUDIO_RATE", 44100, int)
AUDIO_CHANNELS = env_value("AUDIO_CHANNELS", 2, int)
if AUDIO_RATE not in (44100, 48000):
    raise ValueError("AUDIO_RATE must be 44100 or 48000")
if AUDIO_CHANNELS != 2:
    raise ValueError("AUDIO_CHANNELS must be 2 (stereo)")

BUF_MB = env_value("BUF_MB", 8, int)
PREFILL_PCT = env_value("PREFILL_PCT", 0, int)

VIDEO_BITRATE = env_value("VIDEO_BITRATE", "4500k")
META_BITRATE = env_value("META_BITRATE", "2500k")
FB_PORTRAIT_BITRATE = env_value("FB_PORTRAIT_BITRATE", "3500k")
FB_LANDSCAPE_BITRATE = env_value("FB_LANDSCAPE_BITRATE", "6000k")
IG_CANVAS_BITRATE = env_value("IG_CANVAS_BITRATE", "3500k")
META_PACE_BUFFER_SEC = env_value("META_PACE_BUFFER_SEC", 60.0, float)
FPS = env_value("FPS", 30, int)
X264_PRESET = env_value("X264_PRESET", "superfast")
REENCODE_THREADS = env_value("REENCODE_THREADS", 2, int)
GOP = max(1, FPS * 2)

LANDSCAPE_720_W = env_value("LANDSCAPE_720_W", 1920, int)
LANDSCAPE_720_H = env_value("LANDSCAPE_720_H", 1080, int)
LANDSCAPE_720_FPS = env_value("LANDSCAPE_720_FPS", 30, int)
LANDSCAPE_720_GOP = max(1, LANDSCAPE_720_FPS * 2)
LANDSCAPE_720_BITRATE = env_value("LANDSCAPE_720_BITRATE", "12000k")
LANDSCAPE_720_MINRATE = env_value("LANDSCAPE_720_MINRATE", "8000k")
LANDSCAPE_720_MAXRATE = env_value("LANDSCAPE_720_MAXRATE", "18000k")
LANDSCAPE_720_BUFSIZE = env_value("LANDSCAPE_720_BUFSIZE", "36000k")
LANDSCAPE_720_CRF = env_value("LANDSCAPE_720_CRF", 15, int)
LANDSCAPE_720_PRESET = env_value("LANDSCAPE_720_PRESET", "superfast")
LANDSCAPE_720_SHARPEN = env_value("LANDSCAPE_720_SHARPEN", 0, int)

LANDSCAPE_1440_BITRATE = env_value("LANDSCAPE_1440_BITRATE", "13800k")
LANDSCAPE_1440_MINRATE = env_value("LANDSCAPE_1440_MINRATE", "11730k")
LANDSCAPE_1440_MAXRATE = env_value("LANDSCAPE_1440_MAXRATE", "15870k")
LANDSCAPE_1440_BUFSIZE = env_value("LANDSCAPE_1440_BUFSIZE", "27600k")
LANDSCAPE_1440_FPS = env_value("LANDSCAPE_1440_FPS", 60, int)
LANDSCAPE_1440_GOP = max(1, LANDSCAPE_1440_FPS * 2)

WORKER_POOL_ID = env_value("WORKER_POOL_ID", "master")
MASTER_TS_PREFIX = env_value("MASTER_TS_PREFIX", "vps-tiktube-")
GH_PAT = os.environ.get("GH_PAT", "").strip()
GITHUB_REPOSITORY = os.environ.get("GITHUB_REPOSITORY", "").strip()
WORKER_WORKFLOW_FILE = env_value("WORKER_WORKFLOW_FILE", "worker.yml")
WORKER_BRANCH = env_value("WORKER_BRANCH", "main")
CPU_OFFLOAD_THRESHOLD = env_value("CPU_OFFLOAD_THRESHOLD", 85.0, float)
CPU_OFFLOAD_SUSTAINED_SEC = env_value("CPU_OFFLOAD_SUSTAINED_SEC", 20.0, float)
CPU_OFFLOAD_COOLDOWN_SEC = env_value("CPU_OFFLOAD_COOLDOWN_SEC", 120.0, float)
MAX_AUTO_WORKERS = env_value("MAX_AUTO_WORKERS", 10, int)
MAX_STREAMS_PER_WORKER = env_value("MAX_STREAMS_PER_WORKER", 15, int)
WORKER_HANDOFF_WAIT_SEC = env_value("WORKER_HANDOFF_WAIT_SEC", 180.0, float)
DISABLE_WORKER_OFFLOAD = env_value("DISABLE_WORKER_OFFLOAD", 0, int)
ALLOW_LOCAL_LANDSCAPE = env_value("ALLOW_LOCAL_LANDSCAPE", 0, int)

LANDSCAPE_CROP_X = env_value("LANDSCAPE_CROP_X", 0.105, float)
LANDSCAPE_CROP_Y = env_value("LANDSCAPE_CROP_Y", 0.0, float)
LANDSCAPE_CROP_W = env_value("LANDSCAPE_CROP_W", 0.788, float)
LANDSCAPE_CROP_H = env_value("LANDSCAPE_CROP_H", 0.521, float)

LANDSCAPE_MAIN_CROP = {
    "x": "max(0,if(gt(ih,iw),0,trunc((iw-min(iw,ih*0.542*16/9))/2/2)*2))",
    "y": "max(0,if(gt(ih,iw),if(gt(ih,iw*1.5),trunc(ih*0.22/2)*2,trunc(ih*0.012/2)*2),trunc(ih*0.004/2)*2))",
    "w": "min(trunc(iw/2)*2,if(gt(ih,iw),trunc(iw/2)*2,trunc(ih*0.542*16/9/2)*2))",
    "h": "min(trunc(ih/2)*2,if(gt(ih,iw),trunc((iw*9/16+1)/2)*2,trunc(ih*0.542/2)*2))",
}

LANDSCAPE_CAPCUT_CROP = {
    "x": f"max(0,if(gt(ih,iw),0,trunc(iw*{LANDSCAPE_CROP_X:.4f}/2)*2))",
    "y": f"max(0,if(gt(ih,iw),if(gt(ih,iw*1.5),trunc(ih*0.22/2)*2,trunc(ih*0.012/2)*2),trunc(ih*{LANDSCAPE_CROP_Y:.4f}/2)*2))",
    "w": f"min(trunc(iw/2)*2,if(gt(ih,iw),trunc(iw/2)*2,trunc(iw*{LANDSCAPE_CROP_W:.4f}/2)*2))",
    "h": f"min(trunc(iw/2)*2,if(gt(ih,iw),trunc((iw*9/16+1)/2)*2,trunc(ih*{LANDSCAPE_CROP_H:.4f}/2)*2))",
}


def _esc_ff(expr: str) -> str:
    return expr.replace(",", "\\,")

SLATE_SEC = env_value("SLATE_SEC", 0, int)
SLATE_CODEC = "h264"
SLATE_SIZE = env_value("SLATE_SIZE", "1080x1920")
SLATE_FPS = env_value("SLATE_FPS", 30, int)
SLATE_MIN_OFFLINE = env_value("SLATE_MIN_OFFLINE", 120, int)
SLATE_DIR = env_value("SLATE_DIR", os.path.dirname(os.path.abspath(__file__)))
SLATE_PATH = os.path.join(
    SLATE_DIR,
    f"slate_{SLATE_CODEC}_{SLATE_SIZE}_{SLATE_FPS}.flv",
)

CHECK_INTERVAL = env_value("CHECK_INTERVAL", 3.0, float)
MIN_TIKTOK_API_GAP = env_value("MIN_TIKTOK_API_GAP", 1.5, float)
LIVE_END_COOLDOWN = env_value("LIVE_END_COOLDOWN", 15, int)
RESTART_DELAY = env_value("RESTART_DELAY", 0.2, float)
CRASH_DELAY = env_value("CRASH_DELAY", 2.0, float)

RSS_LIMIT_MB = env_value("RSS_LIMIT_MB", 450, int)
SESSION_TTL_SEC = env_value("SESSION_TTL_SEC", 600, int)
MEMORY_CHECK_INTERVAL = env_value("MEMORY_CHECK_INTERVAL", 30, int)
MEMORY_CLEANUP_COOLDOWN = env_value("MEMORY_CLEANUP_COOLDOWN", 120, int)

STREAM_STALL_SECONDS = env_value("STREAM_STALL_SECONDS", 10.0, float)
SOURCE_QUEUE_CHUNKS = env_value("SOURCE_QUEUE_CHUNKS", 16, int)
OFFLINE_CONFIRMATIONS = env_value("OFFLINE_CONFIRMATIONS", 6, int)
OFFLINE_CONFIRM_INTERVAL = env_value("OFFLINE_CONFIRM_INTERVAL", 3.0, float)
WS_OFFLINE_FAILSAFE_SECONDS = env_value("WS_OFFLINE_FAILSAFE_SECONDS", 120.0, float)

FAST_REOPEN_TRIES = env_value("FAST_REOPEN_TRIES", 0, int)
FAST_REOPEN_MIN_SESSION_SEC = env_value("FAST_REOPEN_MIN_SESSION_SEC", 2.0, float)

CONTROL_PORT = env_value("CONTROL_PORT", 9001, int)
STANDBY_FLAG_PATH = env_value("STANDBY_FLAG_PATH", "/tmp/standby_mode")
BOT_READY_PATH = env_value("BOT_READY_PATH", "/tmp/bot_ready")
REQUIRE_BOT_READY = env_value("REQUIRE_BOT_READY", 1, int)
PREWARM_READY_WAIT_SEC = env_value("PREWARM_READY_WAIT_SEC", 20.0, float)
HANDOFF_PREFILL_SEC = env_value("HANDOFF_PREFILL_SEC", 1.5, float)
META_HANDOFF_PREFILL_SEC = env_value("META_HANDOFF_PREFILL_SEC", 10.0, float)
STANDBY_MAX_SEC = env_value("STANDBY_MAX_SEC", 180.0, float)

FLV_ENGINE_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "flv_engine.py")

TIKTOK_API_LOCK = threading.Lock()
LAST_TIKTOK_API_CALL = 0.0
SHUTDOWN_EVENT = threading.Event()
HANDOFF_QUIESCE_EVENT = threading.Event()
CLUSTER_ACTIVE_EVENT = threading.Event()
DAEMON_BOOT_TIME = time.monotonic()
DAEMON_READY_EVENT = threading.Event()

WORKERS_LOCK = threading.Lock()
WORKERS: dict[str, dict] = {}


def log(message: str) -> None:
    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {message}", flush=True)


def get_rss_mb() -> float:
    try:
        with open("/proc/self/statm", "r", encoding="utf-8") as handle:
            fields = handle.read().split()
        resident_pages = int(fields[1])
        page_size = os.sysconf("SC_PAGE_SIZE")
        return resident_pages * page_size / (1024 * 1024)
    except Exception:
        if resource is None:
            return 0.0
        return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


def notify_telegram(message: str) -> None:
    if not BOT_TOKEN:
        return
    try:
        cfg = load_global_config()
        chat_id = cfg.get("chat_id")
        if chat_id:
            url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
            requests.post(
                url,
                json={"chat_id": chat_id, "text": message, "parse_mode": "HTML"},
                timeout=5,
            )
    except Exception as exc:
        log(f"[NOTIFY_ERROR] {exc}")



def build_persistent_pipeline(
    target: str,
    platform: str,
    layout: str,
    use_slate: bool = False,
    force_reencode: bool = False,
    handoff_fast: bool = False,
) -> str:
    if BUF_MB <= 0 or not 0 <= PREFILL_PCT <= 100:
        raise ValueError("BUF_MB must be > 0 and PREFILL_PCT must be 0..100")

    is_meta = False
    needs_reencode = (
        force_reencode
        or is_meta
        or (not COPY_VIDEO)
        or (layout in ("landscape_to_portrait_pad", "portrait_stable", "landscape_720p", "landscape_capcut", "landscape_720p60", "landscape_1440p60"))
    )

    buffer_cmd = ["mbuffer", "-q", "-m", f"{BUF_MB}M"]
    if PREFILL_PCT > 0:
        buffer_cmd += ["-P", str(PREFILL_PCT)]

    audio_options = [
        "-c:a", "aac",
        "-profile:a", "aac_low",
        "-b:a", AUDIO_BITRATE,
        "-ar", str(AUDIO_RATE),
        "-ac", str(AUDIO_CHANNELS),
        "-af", "aresample=async=1:min_hard_comp=0.100",
    ]

    if not needs_reencode:
        video_options = ["-c:v", "copy"]
        filler_kbps = FILLER_KBPS if (FILLER_KBPS > 0 and layout != "landscape_raw") else 0
    else:
        if not is_meta and layout in ("landscape_720p", "landscape_capcut", "landscape_720p60", "landscape_1440p60", "landscape_raw"):
            _crop = LANDSCAPE_CAPCUT_CROP if layout == "landscape_capcut" else LANDSCAPE_MAIN_CROP
            cw = _esc_ff(_crop["w"])
            ch = _esc_ff(_crop["h"])
            cx = _esc_ff(_crop["x"])
            cy = _esc_ff(_crop["y"])
            if layout in ("landscape_720p", "landscape_capcut", "landscape_720p60") or ALLOW_LOCAL_LANDSCAPE:
                target_fps = LANDSCAPE_720_FPS
                target_gop = LANDSCAPE_720_GOP
                if layout == "landscape_capcut":
                    scale_stage = (
                        f"scale=w={LANDSCAPE_720_W}:h={LANDSCAPE_720_H}:force_original_aspect_ratio=increase:flags=bicubic,"
                        f"crop={LANDSCAPE_720_W}:{LANDSCAPE_720_H},"
                    )
                else:
                    scale_stage = (
                        f"scale=w={LANDSCAPE_720_W}:h={LANDSCAPE_720_H}:force_original_aspect_ratio=decrease:flags=bicubic,"
                        f"pad={LANDSCAPE_720_W}:{LANDSCAPE_720_H}:(ow-iw)/2:(oh-ih)/2:black,"
                    )
                vf_filter = (
                    f"crop=w={cw}:h={ch}:x={cx}:y={cy},"
                    f"{scale_stage}"
                    "setsar=1,"
                    "format=yuv420p"
                )
                rate_control_args = (
                    [
                        "-crf", str(LANDSCAPE_720_CRF),
                        "-maxrate", LANDSCAPE_720_MAXRATE,
                        "-bufsize", LANDSCAPE_720_BUFSIZE,
                    ]
                    if LANDSCAPE_720_CRF > 0
                    else [
                        "-b:v", LANDSCAPE_720_BITRATE,
                        "-minrate", LANDSCAPE_720_MINRATE,
                        "-maxrate", LANDSCAPE_720_MAXRATE,
                        "-bufsize", LANDSCAPE_720_BUFSIZE,
                    ]
                )
                video_options = [
                    "-vf", vf_filter,
                    "-c:v", "libx264",
                    "-preset", LANDSCAPE_720_PRESET,
                    "-threads", "0",
                    "-profile:v", "high",
                    "-level", "4.1",
                    *rate_control_args,
                    "-x264-params", "scenecut=0",
                    "-r", str(target_fps),
                    "-fps_mode", "cfr",
                    "-g", str(target_gop),
                    "-keyint_min", str(target_gop),
                    "-sc_threshold", "0",
                ]
            else:
                target_fps = LANDSCAPE_1440_FPS
                target_gop = LANDSCAPE_1440_GOP
                vf_filter = (
                    f"fps={target_fps},"
                    f"crop=w={cw}:h={ch}:x={cx}:y={cy},"
                    "scale=w=2560:h=1440:flags=bicubic,"
                    "setsar=1,"
                    "format=yuv420p"
                )
                video_options = [
                    "-vf", vf_filter,
                    "-c:v", "libx264",
                    "-preset", X264_PRESET,
                    "-threads", "0",
                    "-profile:v", "high",
                    "-level", "5.1",
                    "-b:v", LANDSCAPE_1440_BITRATE,
                    "-minrate", LANDSCAPE_1440_MINRATE,
                    "-maxrate", LANDSCAPE_1440_MAXRATE,
                    "-bufsize", LANDSCAPE_1440_BUFSIZE,
                    "-x264-params", "aq-mode=2:aq-strength=0.9:deblock=-1,-1:scenecut=0",
                    "-r", str(target_fps),
                    "-fps_mode", "cfr",
                    "-g", str(target_gop),
                    "-keyint_min", str(target_gop),
                    "-sc_threshold", "0",
                ]
        else:
            if layout == "landscape_to_portrait_pad":
                vf_filter = (
                    f"fps={FPS},"
                    "scale=w=1296:h=-2:flags=bicubic,"
                    "crop=w=min(iw\\,720):h=min(ih\\,1280):x=(iw-ow)/2:y=(ih-oh)/2,"
                    "pad=720:1280:(ow-iw)/2:(oh-ih)/2:black,"
                    "setsar=1,"
                    "format=yuv420p"
                )
            elif layout in ("landscape_1440p60", "landscape_720p60", "landscape_raw"):
                cw = _esc_ff(LANDSCAPE_MAIN_CROP["w"])
                ch = _esc_ff(LANDSCAPE_MAIN_CROP["h"])
                cx = _esc_ff(LANDSCAPE_MAIN_CROP["x"])
                cy = _esc_ff(LANDSCAPE_MAIN_CROP["y"])
                if platform in ("Instagram", "Custom RTMP"):
                    vf_filter = (
                        f"fps={FPS},"
                        f"crop=w={cw}:h={ch}:x={cx}:y={cy},"
                        "scale=w=1080:h=608:flags=bicubic,"
                        "pad=1080:1920:0:(oh-ih)/2:black,"
                        "setsar=1,"
                        "format=yuv420p"
                    )
                else:
                    vf_filter = (
                        "fps=60,"
                        f"crop=w={cw}:h={ch}:x={cx}:y={cy},"
                        "scale=w=1920:h=1080:flags=bicubic,"
                        "setsar=1,"
                        "format=yuv420p"
                    )
            else:
                vf_filter = (
                    f"fps={FPS},"
                    "scale=w='min(1080,trunc(iw/2)*2)':h='min(1920,trunc(ih/2)*2)':force_original_aspect_ratio=decrease:flags=lanczos,"
                    "scale=w='trunc(iw/2)*2':h='trunc(ih/2)*2',"
                    "setsar=1,"
                    "format=yuv420p"
                )

            fb_land_active = (
                platform == "Facebook"
                and layout in ("landscape_1440p60", "landscape_720p60", "landscape_raw")
            )
            out_fps = 60 if fb_land_active else FPS
            out_gop = max(1, out_fps * 2)
            out_level = "4.2" if fb_land_active else "4.1"
            if platform in ("Instagram", "Custom RTMP") and layout in ("landscape_1440p60", "landscape_720p60", "landscape_raw"):
                bitrate = IG_CANVAS_BITRATE
            elif fb_land_active:
                bitrate = FB_LANDSCAPE_BITRATE
            elif platform == "Facebook":
                bitrate = FB_PORTRAIT_BITRATE
            elif is_meta:
                bitrate = META_BITRATE
            else:
                bitrate = VIDEO_BITRATE
            land_threads = "0" if layout in ("landscape_1440p60", "landscape_720p60", "landscape_raw") else str(max(0, REENCODE_THREADS))
            video_options = [
                "-vf", vf_filter,
                "-c:v", "libx264",
                "-preset", X264_PRESET,
                "-threads", land_threads,
                "-profile:v", "high",
                "-level", out_level,
                "-b:v", bitrate,
                "-minrate", bitrate,
                "-maxrate", bitrate,
                "-bufsize", bitrate,
                "-x264-params", "nal-hrd=cbr:force-cfr=1:scenecut=0:aq-mode=2:aq-strength=0.9:deblock=-1,-1",
                "-r", str(out_fps),
                "-fps_mode", "cfr",
                "-g", str(out_gop),
                "-keyint_min", str(out_gop),
                "-sc_threshold", "0",
            ]
        filler_kbps = 0

    use_pacer_stage = (filler_kbps > 0) or (PACE_BUFFER_SEC > 0)

    ffmpeg_1 = [
        "ffmpeg", "-hide_banner", "-nostdin", "-loglevel", "warning",
        "-stats", "-stats_period", "30",
        "-analyzeduration", "1500000" if handoff_fast else "10M",
        "-probesize", "1500000" if handoff_fast else "10M",
        "-fflags", "+genpts+discardcorrupt",
        "-avoid_negative_ts", "make_zero",
        "-reinit_filter", "1",
        "-i", "pipe:0",
        "-map", "0:v:0", "-map", "0:a:0?",
        *video_options,
        *audio_options,
        "-max_muxing_queue_size", "4096" if needs_reencode else "2048",
        "-flush_packets", "1",
        *([] if use_pacer_stage else ["-rw_timeout", "15000000", "-rtmp_buffer", "1000"]),
        "-flvflags", "no_duration_filesize",
        "-f", "flv", "pipe:1" if use_pacer_stage else target,
    ]
    if needs_reencode:
        ffmpeg_1 = ["nice", "-n", "10", *ffmpeg_1]

    commands = [buffer_cmd, ffmpeg_1]

    if use_pacer_stage:
        filler_cmd = [sys.executable, FLV_ENGINE_PATH, "--filler", str(filler_kbps)]
        if handoff_fast:
            h_prefill = META_HANDOFF_PREFILL_SEC if is_meta else HANDOFF_PREFILL_SEC
            filler_cmd += ["--prefill", f"{h_prefill:.2f}"]
        elif is_meta and META_PACE_BUFFER_SEC > 0:
            filler_cmd += ["--prefill", f"{META_PACE_BUFFER_SEC:.2f}"]
        if use_slate and filler_kbps > 0 and SLATE_SEC > 0 and os.path.isfile(SLATE_PATH):
            filler_cmd += ["--slate", SLATE_PATH, str(SLATE_SEC)]
        commands.append(filler_cmd)

        ffmpeg_2 = [
            "ffmpeg", "-hide_banner", "-nostdin", "-loglevel", "warning",
            "-analyzeduration", "1000000" if handoff_fast else "5000000",
            "-probesize", "1000000" if handoff_fast else "5000000",
            "-f", "flv", "-i", "pipe:0",
            "-c", "copy",
            "-flush_packets", "1",
            "-rw_timeout", "15000000",
            "-rtmp_buffer", "1000",
            "-flvflags", "no_duration_filesize",
            "-f", "flv", target,
        ]
        commands.append(ffmpeg_2)

    return "set -o pipefail; " + " | ".join(shlex.join(cmd) for cmd in commands)


def ensure_slate() -> None:
    if SLATE_SEC <= 0 or os.path.exists(SLATE_PATH):
        return

    log(f"[SLATE] Building H.264 slate {SLATE_SIZE} at {SLATE_FPS} FPS.")
    temporary_path = SLATE_PATH + ".tmp"
    command = [
        "ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
        "-f", "lavfi", "-i", f"color=c=black:s={SLATE_SIZE}:r={SLATE_FPS}",
        "-f", "lavfi", "-i", f"anullsrc=r={AUDIO_RATE}:cl=stereo",
        "-t", str(max(SLATE_SEC + 12, 20)),
        "-c:v", "libx264", "-preset", "ultrafast",
        "-g", str(SLATE_FPS), "-sc_threshold", "0",
        "-pix_fmt", "yuv420p",
        "-c:a", "aac", "-profile:a", "aac_low", "-b:a", AUDIO_BITRATE,
        "-ar", str(AUDIO_RATE), "-ac", str(AUDIO_CHANNELS),
        "-f", "flv", temporary_path,
    ]
    try:
        subprocess.run(command, check=True)
        os.replace(temporary_path, SLATE_PATH)
        log("[SLATE] Slate ready.")
    except Exception as exc:
        try:
            if os.path.exists(temporary_path):
                os.remove(temporary_path)
        except OSError:
            pass
        log(f"[SLATE] Failed to build slate: {exc}")



def make_session():
    session = streamlink.Streamlink()
    try:
        session.set_option("stream-timeout", 15)
        session.set_option("http-timeout", 10)
        session.set_option(
            "http-headers",
            {
                "User-Agent": (
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) "
                    "Chrome/131.0.0.0 Safari/537.36"
                ),
                "Referer": "https://www.tiktok.com/",
            },
        )
    except Exception as exc:
        log(f"[WARN] Could not set Streamlink session options: {exc}")
    return session


class FlvHevcAdapter:
    """Convert legacy TikTok FLV codec_id=12 HEVC tags to Enhanced FLV hvc1 for FFmpeg."""

    def __init__(self, sink):
        self.sink = sink
        self.buf = bytearray()
        self.header_done = False

    def write(self, data: bytes) -> None:
        if not data:
            return
        self.buf.extend(data)
        if not self.header_done:
            if len(self.buf) < 13:
                return
            if self.buf[:3] != b"FLV":
                self.header_done = True
                self.sink(bytes(self.buf))
                self.buf.clear()
                return
            data_offset = struct.unpack(">I", self.buf[5:9])[0]
            total_hdr = data_offset + 4
            if len(self.buf) < total_hdr:
                return
            self.sink(bytes(self.buf[:total_hdr]))
            del self.buf[:total_hdr]
            self.header_done = True

        out = bytearray()
        while len(self.buf) >= 11:
            tag_type = self.buf[0]
            data_size = int.from_bytes(self.buf[1:4], "big")
            total_tag = 11 + data_size + 4
            if len(self.buf) < total_tag:
                break
            payload = bytes(self.buf[11:11 + data_size])
            if (
                tag_type == 9
                and len(payload) >= 5
                and (payload[0] & 0x80) == 0
                and (payload[0] & 0x0F) == 12
            ):
                frame_type = (payload[0] >> 4) & 0x0F
                pkt_type = payload[1]
                if pkt_type == 0:
                    new_payload = bytes([0x80 | (frame_type << 4) | 0]) + b"hvc1" + payload[5:]
                elif pkt_type == 1:
                    new_payload = bytes([0x80 | (frame_type << 4) | 1]) + b"hvc1" + payload[2:5] + payload[5:]
                elif pkt_type == 2:
                    new_payload = bytes([0x80 | (frame_type << 4) | 2]) + b"hvc1"
                else:
                    new_payload = payload
                new_size = len(new_payload)
                hdr = bytes([tag_type]) + new_size.to_bytes(3, "big") + bytes(self.buf[4:11])
                out.extend(hdr)
                out.extend(new_payload)
                out.extend(struct.pack(">I", 11 + new_size))
            else:
                out.extend(self.buf[:total_tag])
            del self.buf[:total_tag]

        if out:
            self.sink(bytes(out))


class _HttpStreamAdapter:
    """Wrap requests.Response streaming body into a .read(n)/.close() file-like object."""

    def __init__(self, resp):
        self.resp = resp
        self.it = resp.iter_content(chunk_size=64 * 1024)
        self.buf = bytearray()
        self.closed = False

    def read(self, size: int = 65536) -> bytes:
        if self.closed:
            return b""
        while len(self.buf) < size:
            try:
                chunk = next(self.it)
            except StopIteration:
                break
            if chunk:
                self.buf.extend(chunk)
                if len(self.buf) >= size:
                    break
        if not self.buf:
            return b""
        out = bytes(self.buf[:size])
        del self.buf[:size]
        return out

    def close(self) -> None:
        self.closed = True
        try:
            self.resp.close()
        except Exception:
            pass


class _HlsFfmpegAdapter:
    """Remux an HLS (.m3u8) source into an FLV byte stream for FlvSessionSplicer."""

    def __init__(self, hls_url: str):
        cmd = [
            "ffmpeg",
            "-hide_banner",
            "-nostdin",
            "-loglevel",
            "error",
            "-user_agent",
            (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/131.0.0.0 Safari/537.36"
            ),
            "-headers",
            "Referer: https://www.tiktok.com/\r\n",
            "-reconnect",
            "1",
            "-reconnect_streamed",
            "1",
            "-reconnect_delay_max",
            "5",
            "-rw_timeout",
            "15000000",
            "-i",
            hls_url,
            "-c",
            "copy",
            "-f",
            "flv",
            "pipe:1",
        ]
        self.proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
        )
        self.closed = False

    def read(self, size: int = 65536) -> bytes:
        if self.closed or self.proc.stdout is None:
            return b""
        return self.proc.stdout.read(size)

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        try:
            if self.proc.stdout:
                self.proc.stdout.close()
        except Exception:
            pass
        try:
            self.proc.terminate()
            self.proc.wait(timeout=2)
        except Exception:
            try:
                self.proc.kill()
            except Exception:
                pass


def _parse_stream_data_urls(stream_data_raw) -> dict[str, str]:
    urls: dict[str, str] = {}
    hls_urls: dict[str, str] = {}
    if not stream_data_raw:
        return urls
    try:
        parsed = json.loads(stream_data_raw) if isinstance(stream_data_raw, str) else stream_data_raw
    except Exception:
        return urls
    data_map = parsed.get("data") if isinstance(parsed, dict) else None
    if not isinstance(data_map, dict):
        return urls

    key_map = {
        "origin": "origin",
        "original": "origin",
        "uhd": "h264_uhd",
        "uhd_60": "h264_uhd60",
        "full_hd": "h264_uhd",
        "full_hd_60": "h264_uhd60",
        "hd": "h264_hd",
        "hd_60": "h264_hd60",
        "sd": "h264_sd",
        "sd_60": "h264_sd",
        "md": "h264_md",
        "ld": "h264_ld",
        "auto": "best",
    }
    for qname, qobj in data_map.items():
        if not isinstance(qobj, dict):
            continue
        ql = qname.lower().strip()
        if ql in ("ao", "audio", "audio_only"):
            continue
        main_obj = qobj.get("main") or {}
        if not isinstance(main_obj, dict):
            continue
        mapped = key_map.get(ql, ql)
        flv_url = main_obj.get("flv")
        if isinstance(flv_url, str) and flv_url.startswith("http"):
            if mapped not in urls:
                urls[mapped] = flv_url
        hls_url = main_obj.get("hls")
        if isinstance(hls_url, str) and hls_url.startswith("http"):
            if mapped not in hls_urls:
                hls_urls[mapped] = f"hls+{hls_url}"
    if urls:
        high_keys = ("origin", "h264_uhd60", "h264_uhd", "h264_hd60", "h264_hd")
        if not any(k in urls for k in high_keys):
            for hk in high_keys:
                if hk in hls_urls and hk not in urls:
                    urls[hk] = hls_urls[hk]
        return urls
    return hls_urls


def _extract_stream_url_dict(stream_url: dict) -> dict[str, str]:
    if not isinstance(stream_url, dict):
        return {}
    sd_raw = ((stream_url.get("live_core_sdk_data") or {}).get("pull_data") or {}).get("stream_data")
    urls = _parse_stream_data_urls(sd_raw)
    if urls and not all(v.startswith("hls+") for v in urls.values()):
        return urls
    flv_pull = stream_url.get("flv_pull_url") or {}
    if isinstance(flv_pull, dict) and flv_pull:
        out: dict[str, str] = {}
        for k, v in flv_pull.items():
            if isinstance(v, str) and v.startswith("http"):
                kl = k.lower()
                if "origin" in kl:
                    out["origin"] = v
                elif "uhd" in kl or "full_hd" in kl:
                    out["h264_uhd"] = v
                elif "hd" in kl:
                    out["h264_hd"] = v
                elif "sd" in kl:
                    out["h264_sd"] = v
                elif "ld" in kl:
                    out["h264_ld"] = v
                else:
                    out[kl] = v
        if out:
            return out
    if urls:
        return urls
    hls_map = stream_url.get("hls_pull_url_map") or {}
    if isinstance(hls_map, dict) and hls_map:
        out = {}
        for k, v in hls_map.items():
            if isinstance(v, str) and v.startswith("http"):
                out[k.lower()] = f"hls+{v}"
        if out:
            return out
    hls_single = stream_url.get("hls_pull_url")
    if isinstance(hls_single, str) and hls_single.startswith("http"):
        return {"best": f"hls+{hls_single}"}
    return {}


def fetch_tiktok_direct_urls(http_session, user: str) -> dict[str, str]:
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/131.0.0.0 Safari/537.36"
        ),
        "Referer": "https://www.tiktok.com/",
        "Accept-Language": "en-US,en;q=0.9",
    }
    sess = http_session if http_session is not None else requests.Session()
    room_id = None
    page_url = f"https://www.tiktok.com/@{user}/live"
    try:
        resp = sess.get(page_url, headers=headers, timeout=10)
        if resp.status_code == 200:
            found_sigi = "SIGI_STATE" in resp.text
            last_status = None
            raw_keys = []
            for m in re.finditer(
                r'<script[^>]+id="(?:__UNIVERSAL_DATA_FOR_REHYDRATION__|SIGI_STATE)"[^>]*>(.*?)</script>',
                resp.text,
                re.DOTALL,
            ):
                try:
                    data = json.loads(m.group(1))
                except Exception:
                    continue
                default_scope = data.get("__DEFAULT_SCOPE__") or data
                live_detail = default_scope.get("webapp.live-detail") or {}
                live_room = (
                    (live_detail.get("liveInfo") or {}).get("liveRoom")
                    or (default_scope.get("LiveRoom") or {}).get("liveRoomUserInfo", {}).get("liveRoom")
                    or {}
                )
                if not room_id:
                    room_id = (
                        (((default_scope.get("webapp.user-detail") or {}).get("userInfo") or {}).get("user") or {}).get("roomId")
                    )
                if live_room:
                    last_status = live_room.get("status")
                    room_id = room_id or live_room.get("roomId") or live_room.get("id")
                    sd_raw = ((live_room.get("streamData") or {}).get("pull_data") or {}).get("stream_data")
                    if sd_raw:
                        try:
                            raw_keys = list((json.loads(sd_raw).get("data") or {}).keys())
                        except Exception:
                            pass
                        urls = _parse_stream_data_urls(sd_raw)
                        if urls and last_status in (2, None):
                            return urls
                    if last_status in (2, None) and isinstance(live_room.get("streamUrl"), dict):
                        urls = _extract_stream_url_dict(live_room["streamUrl"])
                        if urls:
                            return urls
            if not room_id:
                rm = re.search(r'"room(?:Id|_id)"\s*:\s*"?(\d{10,})"?', resp.text)
                if rm:
                    room_id = rm.group(1)
            log(f"[{user}] [HTML] 200 len={len(resp.text)} sigi={found_sigi} status={last_status} room={room_id} raw_keys={raw_keys}")
        else:
            log(f"[{user}] [HTML] HTTP {resp.status_code} len={len(resp.text)}")
    except Exception as exc:
        log(f"[{user}] [HTML] error: {exc}")

    try:
        for host in ("https://www.tiktok.com", "https://webcast.tiktok.com"):
            try:
                api_url = f"{host}/api-live/user/room/?aid=1988&uniqueId={user}&sourceType=54"
                resp = sess.get(api_url, headers=headers, timeout=8)
                if resp.status_code == 200 and resp.text.strip().startswith("{"):
                    payload = resp.json()
                    data_obj = payload.get("data") or {}
                    live_room = data_obj.get("liveRoom") or {}
                    room_id = room_id or live_room.get("roomId") or data_obj.get("roomId")
                    if live_room.get("status") == 2:
                        sd_raw = ((live_room.get("streamData") or {}).get("pull_data") or {}).get("stream_data")
                        urls = _parse_stream_data_urls(sd_raw)
                        if urls:
                            return urls
                        if isinstance(live_room.get("streamUrl"), dict):
                            urls = _extract_stream_url_dict(live_room["streamUrl"])
                            if urls:
                                return urls
            except Exception:
                pass
    except Exception:
        pass

    if room_id:
        for info_url in (
            f"https://webcast.tiktok.com/webcast/room/info/?aid=1988&room_id={room_id}",
            f"https://www.tiktok.com/api/live/detail/?aid=1988&roomID={room_id}",
        ):
            try:
                resp = sess.get(info_url, headers=headers, timeout=8)
                if resp.status_code == 200 and resp.text.strip().startswith("{"):
                    root = resp.json()
                    data_obj = root.get("data") or root.get("LiveRoomInfo") or {}
                    if data_obj.get("status") in (2, None):
                        urls = _extract_stream_url_dict(data_obj.get("stream_url") or {})
                        if urls:
                            return urls
                        sd_raw = ((data_obj.get("streamData") or {}).get("pull_data") or {}).get("stream_data")
                        urls = _parse_stream_data_urls(sd_raw)
                        if urls:
                            return urls
            except Exception:
                pass
    return {}

def _fetch_tiktok_ytdlp_urls(user: str) -> dict[str, str]:
    try:
        proc = subprocess.run(
            [sys.executable, "-m", "yt_dlp", "--no-warnings", "-j", f"https://www.tiktok.com/@{user}/live"],
            capture_output=True,
            text=True,
            timeout=20,
        )
        if proc.returncode != 0 or not proc.stdout.strip():
            err_tail = (proc.stderr or "").strip().splitlines()[-1:] or [""]
            log(f"[{user}] [YTDLP] rc={proc.returncode} {err_tail[0][:140]}")
            return {}
        info = json.loads(proc.stdout.strip().splitlines()[-1])
        urls: dict[str, str] = {}
        hls_urls: dict[str, str] = {}
        for fmt in info.get("formats") or []:
            u = fmt.get("url") or ""
            ext = (fmt.get("ext") or "").lower()
            fid = (fmt.get("format_id") or "").lower()
            if not u.startswith("http"):
                continue
            if "origin" in fid:
                qkey = "origin"
            elif "uhd" in fid or "full_hd" in fid:
                qkey = "h264_uhd"
            elif "hd" in fid:
                qkey = "h264_hd"
            elif "sd" in fid:
                qkey = "h264_sd"
            elif "ld" in fid:
                qkey = "h264_ld"
            else:
                qkey = "best"
            if ext == "flv" or ".flv" in u:
                urls.setdefault(qkey, u)
            elif ext == "m3u8" or ".m3u8" in u or "hls" in fid:
                hls_urls.setdefault(qkey, f"hls+{u}")
        return urls or hls_urls
    except Exception:
        return {}


def _fetch_tiktok_live_lib_urls(user: str) -> dict[str, str]:
    if TikTokLiveClient is None:
        return {}

    async def _query():
        client = TikTokLiveClient(unique_id=user.lstrip("@"))
        try:
            return await client.retrieve_room_info()
        finally:
            try:
                if hasattr(client, "close"):
                    await client.close()
                elif hasattr(client, "web") and hasattr(client.web, "close"):
                    await client.web.close()
            except Exception:
                pass

    try:
        info = asyncio.run(_query())
        if not isinstance(info, dict):
            return {}
        if info.get("status") not in (2, None):
            return {}
        return _extract_stream_url_dict(info.get("stream_url") or {})
    except Exception as exc:
        log(f"[{user}] [TIKTOKLIVE] error: {str(exc)[:140]}")
    return {}


def select_stream(
    streams: dict,
    needs_reencode: bool,
    skip_qualities: Optional[set[str]] = None,
):
    skipped = skip_qualities or set()
    ordered = ("origin", "h264_uhd60", "h264_uhd", "h264_hd60", "h264_hd", "hd", "best")
    if needs_reencode or ALLOW_H264_FALLBACK:
        ordered = ("origin", "h264_uhd60", "h264_uhd", "h264_hd60", "h264_hd", "hd", "best", "h264_sd", "h264_md", "h264_ld")

    for candidate in ordered:
        if candidate in streams and candidate not in skipped:
            return candidate, streams[candidate]
    if needs_reencode or ALLOW_H264_FALLBACK:
        for candidate in streams:
            if candidate not in skipped and str(candidate).lower() not in ("ao", "audio", "audio_only"):
                return candidate, streams[candidate]
    return None, None


class LiveEndMonitor(threading.Thread):
    """WebSocket monitor active only while a channel is actually live."""

    def __init__(self, owner: "ChannelRelay"):
        super().__init__(daemon=True, name=f"ws-{owner.user}")
        self.owner = owner

    def run(self) -> None:
        asyncio.run(self._main())

    async def _main(self) -> None:
        while not self.owner.stop_event.is_set() and not SHUTDOWN_EVENT.is_set():
            if not self.owner.ws_should_connect.is_set():
                self.owner.ws_connected.clear()
                self.owner.stop_event.wait(1.0)
                continue

            try:
                client = TikTokLiveClient(unique_id=self.owner.user.lstrip("@"))

                @client.on(ConnectEvent)
                async def on_connect(event):
                    self.owner.ws_connected.set()
                    log(f"[{self.owner.user}] [WS] Connected to TikTok LIVE event monitor.")

                @client.on(LiveEndEvent)
                async def on_live_end(event):
                    log(f"[{self.owner.user}] [WS] LiveEndEvent received; verifying source (3/5 offline checks)...")
                    offline_confirmations = 0
                    for attempt in range(1, 6):
                        if self.owner.stop_event.is_set() or SHUTDOWN_EVENT.is_set():
                            return
                        await asyncio.sleep(3)
                        streams = await asyncio.to_thread(
                            self.owner.fetch_source_streams, True
                        )
                        if streams is None:
                            continue
                        if streams:
                            log(f"[{self.owner.user}] [WS] False alarm ignored at check {attempt}/5.")
                            return
                        offline_confirmations += 1
                        if offline_confirmations >= 3:
                            self.owner.on_live_ended("تأكيد انتهاء البث عبر WebSocket + 3 فحوصات")
                            return

                if await client.is_live():
                    await client.connect()
                self.owner.ws_connected.clear()
            except Exception as exc:
                self.owner.ws_connected.clear()
                if not self.owner.stop_event.is_set() and not SHUTDOWN_EVENT.is_set():
                    log(f"[{self.owner.user}] [WS] Monitor reconnecting: {exc}")
            self.owner.stop_event.wait(5)



class ChannelRelay:
    def __init__(self, stream_data: dict, slate_thread: Optional[threading.Thread] = None):
        self.data = dict(stream_data)
        self.sid = stream_data["id"]
        self.user = stream_data["tiktok_user"]
        self.tiktok_url = f"https://www.tiktok.com/@{self.user}/live"
        self.target = stream_data["target_url"]
        self.platform = stream_data.get("platform", "YouTube")
        self.layout = stream_data.get("layout", "portrait_copy")
        self.slate_thread = slate_thread

        self.is_meta = False
        self.needs_reencode = (
            self.is_meta
            or (not COPY_VIDEO)
            or (self.layout in ("landscape_to_portrait_pad", "portrait_stable", "landscape_720p", "landscape_capcut", "landscape_720p60", "landscape_1440p60"))
        )
        self.force_reencode = False
        self.hevc_qualities: dict[str, float] = {}
        self.hevc_adapter: Optional[FlvHevcAdapter] = None
        self.last_hevc_error = False

        self.stop_event = threading.Event()
        self.live_ended_event = threading.Event()
        self.ws_should_connect = threading.Event()
        self.ws_connected = threading.Event()
        self.session_lock = threading.Lock()
        self.session = make_session()
        self.session_created_at = time.monotonic()

        self.proc_lock = threading.Lock()
        self.promote_lock = threading.Lock()
        self.proc: Optional[subprocess.Popen] = None
        self.current_fd = None
        self.current_fd_lock = threading.Lock()

        self.flv_splicer: Optional[FlvSessionSplicer] = None
        self.prewarm_ring: Optional[PrewarmRingBuffer] = None
        self.prewarm_sink: Optional[PrewarmSink] = None
        self.pipeline_live = False
        self.prewarming = False
        self.initial_check_done = False

        self.last_live_end: Optional[float] = None
        self.live_started_at: Optional[float] = None
        self.session_number = 0
        self.total_dup_skipped = 0
        self.last_memory_check = 0.0
        self.last_memory_cleanup = 0.0
        self.last_wait_log = 0.0
        self.last_quality_log = 0.0
        self.last_status_error_log = 0.0
        self.end_reason = ""
        self.last_error = ""
        self.last_downstream_notify = -1e9
        self.announced = False
        self.monitor_started = False

    def _rebuild_session_unlocked(self) -> None:
        old_session = self.session
        try:
            old_session.http.close()
        except Exception:
            pass
        self.session = make_session()
        self.session_created_at = time.monotonic()

    def fetch_source_streams(self, priority: bool = False):
        global LAST_TIKTOK_API_CALL
        with self.session_lock:
            now = time.monotonic()
            if now - self.session_created_at >= SESSION_TTL_SEC:
                self._rebuild_session_unlocked()
            if priority:
                LAST_TIKTOK_API_CALL = time.monotonic()
            else:
                with TIKTOK_API_LOCK:
                    wait = MIN_TIKTOK_API_GAP - (time.monotonic() - LAST_TIKTOK_API_CALL)
                    if wait > 0:
                        if self.stop_event.wait(wait) or SHUTDOWN_EVENT.is_set():
                            return None
                    LAST_TIKTOK_API_CALL = time.monotonic()
            direct = fetch_tiktok_direct_urls(self.session.http, self.user)
            if direct:
                log(f"[{self.user}] [CHECK] Live detected via HTML/direct: {', '.join(sorted(direct.keys()))}")
                return direct

            ytdlp_urls = _fetch_tiktok_ytdlp_urls(self.user)
            if ytdlp_urls:
                log(f"[{self.user}] [CHECK] Live detected via yt-dlp: {', '.join(sorted(ytdlp_urls.keys()))}")
                return ytdlp_urls

            lib_urls = _fetch_tiktok_live_lib_urls(self.user)
            if lib_urls:
                log(f"[{self.user}] [CHECK] Live detected via TikTokLive: {', '.join(sorted(lib_urls.keys()))}")
                return lib_urls

            try:
                sl_streams = self.session.streams(self.tiktok_url)
                if sl_streams:
                    normalized_sl = {}
                    for k, sobj in sl_streams.items():
                        s_url = getattr(sobj, "url", None)
                        s_type = type(sobj).__name__.lower()
                        if isinstance(s_url, str) and s_url.startswith("http") and ("hls" in s_type or ".m3u8" in s_url):
                            normalized_sl[k] = f"hls+{s_url}"
                        else:
                            normalized_sl[k] = sobj
                    log(f"[{self.user}] [CHECK] Live detected via Streamlink: {', '.join(sorted(normalized_sl.keys()))}")
                    return normalized_sl
            except Exception as exc:
                log(f"[{self.user}] [STREAMLINK] error: {str(exc)[:140]}")

            return {}

    def maintain_memory(self) -> None:
        now = time.monotonic()
        if now - self.last_memory_check < max(5, MEMORY_CHECK_INTERVAL):
            return
        self.last_memory_check = now

        with self.session_lock:
            if now - self.session_created_at >= SESSION_TTL_SEC:
                self._rebuild_session_unlocked()

            rss_mb = get_rss_mb()
            with WORKERS_LOCK:
                limit_mb = max(RSS_LIMIT_MB, 250 + 80 * max(1, len(WORKERS)))
            if rss_mb <= limit_mb:
                return

            if now - self.last_memory_cleanup < max(30, MEMORY_CLEANUP_COOLDOWN):
                return

            self.last_memory_cleanup = now
            log(
                f"[{self.user}] [MEM] RSS is {rss_mb:.1f} MiB (limit {limit_mb} MiB); "
                "rotating Streamlink session and collecting garbage."
            )
            self._rebuild_session_unlocked()
            gc.collect()

    def start_pipeline(self, use_slate: bool = False, handoff_fast: bool = False) -> None:
        with self.proc_lock:
            if self.proc is not None:
                return
            reencode_active = self.needs_reencode or self.force_reencode
            self.hevc_adapter = FlvHevcAdapter(self._raw_write_pipeline_bytes) if reencode_active else None
            mode_label = f"{self.layout}, hevc-reencode" if self.force_reencode else self.layout
            log(f"[{self.user} | {self.platform}] Starting ONE persistent FFmpeg/RTMP pipeline ({mode_label})...")
            err_file = f"/tmp/pipeline_err_{self.sid}.log"
            ef = open(err_file, "w", encoding="utf-8")
            try:
                self.proc = subprocess.Popen(
                    build_persistent_pipeline(
                        self.target,
                        self.platform,
                        self.layout,
                        use_slate=use_slate,
                        force_reencode=self.force_reencode,
                        handoff_fast=handoff_fast,
                    ),
                    shell=True,
                    executable="/bin/bash",
                    stdin=subprocess.PIPE,
                    stderr=ef,
                    start_new_session=True,
                )
            finally:
                ef.close()
            if self.proc.stdin is None:
                raise RuntimeError("Could not open persistent pipeline stdin")

    def _raw_write_pipeline_bytes(self, data: bytes) -> None:
        process = self.proc
        if process is None or process.stdin is None:
            raise BrokenPipeError("Persistent FFmpeg pipeline is not running")
        if process.poll() is not None:
            raise BrokenPipeError(f"Persistent pipeline exited with code {process.returncode}")
        process.stdin.write(data)
        process.stdin.flush()

    def write_pipeline_bytes(self, data: bytes) -> None:
        if self.hevc_adapter is not None:
            self.hevc_adapter.write(data)
        else:
            self._raw_write_pipeline_bytes(data)

    def stop_pipeline(self, reason: str = "shutdown", abrupt_handoff: bool = False) -> None:
        with self.proc_lock:
            process, self.proc = self.proc, None
        if process is None:
            return

        if abrupt_handoff:
            log(f"[{self.user}] [HANDOFF] Fast-terminating RTMP publisher without FCUnpublish ({reason}).")
            try:
                os.killpg(process.pid, signal.SIGKILL)
                process.wait(timeout=2)
            except Exception:
                pass
            return

        log(f"[{self.user} | {self.platform}] Closing persistent pipeline ({reason})...")
        try:
            if process.stdin:
                process.stdin.close()
        except (BrokenPipeError, OSError, ValueError):
            pass

        drain_timeout = (
            max(35.0, PACE_BUFFER_SEC * 5)
            if "ended" in reason
            else 8.0
        )
        try:
            process.wait(timeout=drain_timeout)
            log(f"[{self.user}] [PROC] Pipeline drained and exited with code {process.returncode}.")
            return
        except subprocess.TimeoutExpired:
            log(f"[{self.user}] [PROC] Pipeline did not exit within {drain_timeout:.0f}s; terminating.")

        try:
            os.killpg(process.pid, signal.SIGTERM)
            process.wait(timeout=4)
        except Exception:
            try:
                os.killpg(process.pid, signal.SIGKILL)
                process.wait(timeout=2)
            except Exception:
                pass

    def promote_from_standby(self) -> bool:
        """Promote a pre-warmed channel into an active persistent RTMP pipeline."""
        with self.promote_lock:
            if not self.prewarming or self.prewarm_sink is None or self.pipeline_live:
                return False
            try:
                self.start_pipeline(use_slate=False, handoff_fast=True)
                flushed = self.prewarm_sink.activate(self.write_pipeline_bytes)
                self.prewarming = False
                self.pipeline_live = True
                self.live_started_at = time.time()
                self.announced = True
                self.ws_should_connect.set()
                self._sync_status(True)
                log(f"[{self.user}] [PREWARM] Activated RTMP publisher cleanly (flushed {flushed}B IDR-aligned GOP).")
                return True
            except Exception as exc:
                self.last_error = str(exc)
                log(f"[{self.user}] [PREWARM] Activation failed: {exc}")
                self.stop_pipeline("prewarm activation failure")
                return False

    def is_prewarmed(self) -> bool:
        ring = self.prewarm_ring
        return bool(self.prewarming and ring is not None and ring.is_warm())

    def pipeline_error_tail(self, lines: int = 12) -> str:
        try:
            with open(f"/tmp/pipeline_err_{self.sid}.log", "r", encoding="utf-8", errors="replace") as f:
                data = f.read()[-2000:].strip().splitlines()[-lines:]
            return "\n".join(data)
        except Exception:
            return ""

    def report_downstream_exit(self, code) -> None:
        tail = self.pipeline_error_tail()
        self.last_error = tail.splitlines()[-1] if tail else f"exit={code}"
        log(f"[{self.user}] [PROC] Downstream exited ({code}); restarting. stderr tail:\n{tail}")
        now = time.monotonic()
        if now - self.last_downstream_notify >= 600:
            self.last_downstream_notify = now
            detail = html.escape(tail[-350:]) if tail else f"exit code {code}"
            notify_telegram(
                f"⚠️ <b>انقطع الإرسال إلى {self.platform} (@{self.user})</b>\n"
                f"<pre>{detail}</pre>\n🔄 جاري إعادة الاتصال تلقائياً..."
            )

    def _sync_status(self, is_live: bool) -> None:
        update_stream_status(
            self.sid,
            self.user,
            is_live,
            extra={
                "platform": self.platform,
                "layout": self.layout,
                "sessions": self.session_number,
                "dup_skipped": self.total_dup_skipped,
                "live_since": self.live_started_at if is_live else None,
                "prewarming": self.prewarming,
                "last_error": self.last_error,
            },
        )

    def on_live_ended(self, reason: str = "") -> None:
        if reason:
            self.end_reason = reason
            log(f"[{self.user}] [LIVE_END] {reason}")
        self.live_ended_event.set()
        with self.current_fd_lock:
            fd = self.current_fd
        if fd is not None:
            try:
                fd.close()
            except Exception:
                pass

    def stream_session(self, stream, session_number: int) -> bool:
        started = time.monotonic()
        ts_before = (
            self.flv_splicer.last_output_timestamp
            if self.flv_splicer is not None else -1
        )
        self.last_hevc_error = False
        try:
            if isinstance(stream, str):
                if stream.startswith("hls+"):
                    fd = _HlsFfmpegAdapter(stream[4:])
                else:
                    resp = self.session.http.get(stream, stream=True, timeout=15)
                    resp.raise_for_status()
                    fd = _HttpStreamAdapter(resp)
            else:
                fd = stream.open()
        except Exception as exc:
            log(f"[{self.user}] [SOURCE] Could not open source stream: {exc}")
            return False

        with self.current_fd_lock:
            self.current_fd = fd

        chunks: queue.Queue = queue.Queue(maxsize=max(4, SOURCE_QUEUE_CHUNKS))
        session_done = threading.Event()

        def should_stop() -> bool:
            return (
                self.stop_event.is_set()
                or self.live_ended_event.is_set()
                or SHUTDOWN_EVENT.is_set()
                or session_done.is_set()
            )

        def enqueue(item) -> bool:
            while not should_stop():
                try:
                    chunks.put(item, timeout=0.5)
                    return True
                except queue.Full:
                    continue
            return False

        def reader_thread() -> None:
            try:
                while not should_stop():
                    block = fd.read(64 * 1024)
                    if not block:
                        enqueue(("eof", None))
                        return
                    if not enqueue(("data", block)):
                        return
            except Exception as exc:
                if not should_stop():
                    enqueue(("error", exc))

        threading.Thread(
            target=reader_thread,
            name=f"sl-reader-{self.sid}-{session_number}",
            daemon=True,
        ).start()

        reader = QueueStreamReader(
            chunks,
            self.stop_event,
            self.live_ended_event,
            STREAM_STALL_SECONDS,
        )

        try:
            if self.flv_splicer is None:
                raise RuntimeError("FLV splicer was not initialized")

            result = self.flv_splicer.process_handle(
                reader,
                source_name=f"{self.user} session {session_number}",
            )
            if result.get("empty"):
                log(f"[{self.user}] [SOURCE] Session {session_number} ended before new media arrived.")
                return False

            self.total_dup_skipped += int(result.get("dropped_dup", 0))
            log(
                f"[{self.user}] [SPLICER] S{session_number}: offset={result['offset']}ms, "
                f"dup_skipped={result['dropped_dup']}, "
                f"dropped_video={result['dropped_video']}, "
                f"audio={result['audio_written']}, "
                f"video={result['video_written']}, "
                f"first_IDR={result['first_idr']}ms"
            )
        except StreamStalled as exc:
            log(f"[{self.user}] [SOURCE] {exc}; closing session and reconnecting.")
        except BrokenPipeError as exc:
            log(f"[{self.user}] [PROC] Persistent pipeline closed input: {exc}")
        except (EOFError, OSError, ValueError, RuntimeError, InterruptedError) as exc:
            msg = str(exc)
            if isinstance(exc, ValueError) and ("codec_id=12" in msg or "enhanced video tag" in msg or "H.264/AVC" in msg):
                self.last_hevc_error = True
            if not self.stop_event.is_set() and not self.live_ended_event.is_set() and not SHUTDOWN_EVENT.is_set():
                log(f"[{self.user}] [SOURCE] Session {session_number} ended: {exc}")
        finally:
            session_done.set()
            with self.current_fd_lock:
                if self.current_fd is fd:
                    self.current_fd = None
            try:
                fd.close()
            except Exception:
                pass

        wrote_media = (
            self.flv_splicer is not None
            and self.flv_splicer.last_output_timestamp > ts_before
        )
        return bool(
            wrote_media
            and time.monotonic() - started >= FAST_REOPEN_MIN_SESSION_SEC
        )

    def run(self) -> None:
        log(f"[{self.user} | {self.platform}] Channel relay started (layout={self.layout}).")
        if TikTokLiveClient and self.user and not self.monitor_started:
            LiveEndMonitor(self).start()
            self.monitor_started = True

        offline_count = 0
        offline_since = None

        try:
            while not self.stop_event.is_set() and not SHUTDOWN_EVENT.is_set():
                self.maintain_memory()

                if self.prewarming and CLUSTER_ACTIVE_EVENT.is_set():
                    if not self.promote_from_standby():
                        self.prewarming = False
                        self.prewarm_ring = None
                        self.prewarm_sink = None
                        self.flv_splicer = None
                        self.stop_event.wait(0.5 if self.is_meta else CRASH_DELAY)
                        continue

                if self.live_ended_event.is_set():
                    self.ws_should_connect.clear()
                    if self.pipeline_live:
                        self.stop_pipeline("TikTok LIVE ended")
                    self.pipeline_live = False
                    self.prewarming = False
                    self.prewarm_ring = None
                    self.prewarm_sink = None
                    self.flv_splicer = None
                    self.announced = False
                    self.live_started_at = None
                    self.last_live_end = time.time()
                    self._sync_status(False)

                    why = f"\n• <b>السبب:</b> {html.escape(self.end_reason)}" if self.end_reason else ""
                    self.end_reason = ""
                    if CLUSTER_ACTIVE_EVENT.is_set():
                        notify_telegram(
                            f"⏹️ <b>انتهى البث المباشر لحساب @{self.user}.</b>\n"
                            f"تم إيقاف النقل إلى {self.platform}.{why}"
                        )
                    self.force_reencode = False
                    self.hevc_qualities.clear()
                    self.hevc_adapter = None
                    self.session_number = 0
                    offline_count = 0
                    offline_since = None
                    self.live_ended_event.clear()
                    self.stop_event.wait(LIVE_END_COOLDOWN)
                    continue

                is_streaming = self.pipeline_live or self.prewarming
                streams = self.fetch_source_streams(priority=is_streaming)
                self.initial_check_done = True

                if streams is None:
                    if is_streaming and offline_since is not None:
                        if (
                            self.ws_connected.is_set()
                            and time.monotonic() - offline_since >= WS_OFFLINE_FAILSAFE_SECONDS
                        ):
                            self.on_live_ended(
                                f"تعذّر التحقق من TikTok وتجاوزت مهلة الأمان ({WS_OFFLINE_FAILSAFE_SECONDS:.0f}s)"
                            )
                            continue
                    self.stop_event.wait(RESTART_DELAY if is_streaming else CHECK_INTERVAL)
                    continue

                if not streams:
                    if not is_streaming:
                        if self.last_wait_log == 0 or time.time() - self.last_wait_log >= 120:
                            log(f"[{self.user}] Offline; waiting for TikTok LIVE.")
                            self.last_wait_log = time.time()
                        self._sync_status(False)
                        self.stop_event.wait(CHECK_INTERVAL)
                        continue

                    if offline_since is None:
                        offline_since = time.monotonic()
                    offline_count += 1
                    log(f"[{self.user}] [CHECK] No streams returned: {offline_count}/{OFFLINE_CONFIRMATIONS}")

                    if not self.ws_connected.is_set() and offline_count >= OFFLINE_CONFIRMATIONS:
                        self.on_live_ended("تأكد توقف البث من TikTok عبر الفحص الدوري")
                        continue

                    if (
                        self.ws_connected.is_set()
                        and time.monotonic() - offline_since >= WS_OFFLINE_FAILSAFE_SECONDS
                    ):
                        self.on_live_ended("تجاوزت مهلة انتظار WebSocket مع استمرار انقطاع البث")
                        continue

                    self.stop_event.wait(OFFLINE_CONFIRM_INTERVAL)
                    continue

                offline_count = 0
                offline_since = None
                self.last_wait_log = 0.0

                now_mono = time.monotonic()
                self.hevc_qualities = {
                    q: ts for q, ts in self.hevc_qualities.items() if now_mono - ts < 300.0
                }
                reencode_active = self.needs_reencode or self.force_reencode
                chosen_q, stream_obj = select_stream(
                    streams,
                    reencode_active,
                    skip_qualities=set(self.hevc_qualities) if not reencode_active else None,
                )
                if stream_obj is None and not reencode_active and streams:
                    self.force_reencode = True
                    reencode_active = True
                    chosen_q, stream_obj = select_stream(streams, True)
                    if stream_obj is not None:
                        log(
                            f"[{self.user}] [SOURCE] No non-HEVC HD stream available; "
                            f"auto-switching to HEVC re-encode ({self.layout}, quality={chosen_q})."
                        )
                        if self.pipeline_live:
                            self.stop_pipeline("switching to HEVC re-encode")
                            self.pipeline_live = False
                        self.prewarming = False
                        self.prewarm_ring = None
                        self.prewarm_sink = None
                        self.flv_splicer = None

                if stream_obj is None:
                    now = time.time()
                    if now - self.last_quality_log >= 30:
                        available = ", ".join(sorted(streams.keys()))
                        log(f"[{self.user}] [SOURCE] LIVE is up but {QUALITY} unavailable. Available: {available}")
                        self.last_quality_log = now
                    self.stop_event.wait(RESTART_DELAY)
                    continue

                if not self.pipeline_live and not self.prewarming:
                    self.live_ended_event.clear()
                    self.last_error = ""
                    self.session_number = 0
                    self.total_dup_skipped = 0

                    if not CLUSTER_ACTIVE_EVENT.is_set():
                        self.prewarm_ring = PrewarmRingBuffer()
                        self.prewarm_sink = PrewarmSink(self.prewarm_ring)
                        self.flv_splicer = FlvSessionSplicer(
                            self.prewarm_sink.write,
                            allow_hevc=reencode_active,
                        )
                        self.prewarming = True
                        self.ws_should_connect.set()
                        self._sync_status(False)
                        log(f"[{self.user}] [PREWARM] Buffering IDR-aligned GOP in standby (quality={chosen_q}).")
                    else:
                        offline_for = (
                            None if self.last_live_end is None
                            else time.time() - self.last_live_end
                        )
                        use_slate = bool(
                            not reencode_active
                            and FILLER_KBPS > 0
                            and SLATE_SEC > 0
                            and offline_for is not None
                            and offline_for >= SLATE_MIN_OFFLINE
                        )
                        if use_slate and self.slate_thread is not None and self.slate_thread.is_alive():
                            self.slate_thread.join(timeout=60)

                        self.flv_splicer = FlvSessionSplicer(
                            self.write_pipeline_bytes,
                            allow_hevc=reencode_active,
                        )
                        try:
                            self.start_pipeline(use_slate=use_slate)
                        except Exception as exc:
                            self.last_error = str(exc)
                            log(f"[{self.user}] [PROC] Could not start persistent pipeline: {exc}")
                            self.stop_pipeline("pipeline startup failure")
                            self.flv_splicer = None
                            self.stop_event.wait(0.5 if self.is_meta else CRASH_DELAY)
                            continue

                        self.pipeline_live = True
                        self.live_started_at = time.time()
                        self.ws_should_connect.set()
                        self._sync_status(True)
                        log(f"[{self.user}] [LIVE] Persistent RTMP publisher open (quality={chosen_q}).")
                        if not self.announced:
                            self.announced = True
                            notify_telegram(
                                f"🔴 <b>بدأ البث المباشر لحساب @{self.user}!</b>\n"
                                f"• <b>المنصة:</b> {self.platform}\n"
                                f"🚀 جاري البث المستمر بأعلى ثبات!"
                            )

                if self.pipeline_live and self.proc is not None and self.proc.poll() is not None:
                    self.report_downstream_exit(self.proc.returncode)
                    self.stop_pipeline("downstream exited")
                    self.pipeline_live = False
                    self.flv_splicer = None
                    self._sync_status(False)
                    self.stop_event.wait(0.5 if self.is_meta else CRASH_DELAY)
                    continue

                self.session_number += 1
                productive = self.stream_session(stream_obj, self.session_number)
                if self.last_hevc_error and not reencode_active:
                    self.hevc_qualities[chosen_q] = time.monotonic()
                    log(f"[{self.user}] [SOURCE] Quality {chosen_q} sent HEVC; marking skipped (300s) and retrying.")
                    if self.pipeline_live:
                        self.stop_pipeline("HEVC quality detected")
                        self.pipeline_live = False
                    self.prewarming = False
                    self.prewarm_ring = None
                    self.prewarm_sink = None
                    self.flv_splicer = None
                    self.stop_event.wait(RESTART_DELAY)
                    continue

                fast_tries = 0
                while (
                    productive
                    and fast_tries < FAST_REOPEN_TRIES
                    and not self.stop_event.is_set()
                    and not self.live_ended_event.is_set()
                    and not SHUTDOWN_EVENT.is_set()
                    and (self.prewarming or (self.proc is not None and self.proc.poll() is None))
                ):
                    fast_tries += 1
                    self.session_number += 1
                    productive = self.stream_session(stream_obj, self.session_number)

                if self.stop_event.is_set() or self.live_ended_event.is_set() or SHUTDOWN_EVENT.is_set():
                    continue

                if self.pipeline_live and self.proc is not None and self.proc.poll() is not None:
                    self.report_downstream_exit(self.proc.returncode)
                    self.stop_pipeline("downstream exited")
                    self.pipeline_live = False
                    self.flv_splicer = None
                    self._sync_status(False)
                    self.stop_event.wait(0.5 if self.is_meta else CRASH_DELAY)
                    continue

                if self.prewarming and CLUSTER_ACTIVE_EVENT.is_set():
                    self.promote_from_standby()

                self._sync_status(self.pipeline_live)
                self.stop_event.wait(RESTART_DELAY)

        finally:
            self.ws_should_connect.clear()
            with self.current_fd_lock:
                fd = self.current_fd
            if fd is not None:
                try:
                    fd.close()
                except Exception:
                    pass
            self.stop_pipeline(
                "handoff cutover" if HANDOFF_QUIESCE_EVENT.is_set() else "relay stopped",
                abrupt_handoff=HANDOFF_QUIESCE_EVENT.is_set(),
            )
            self._sync_status(False)
            log(f"[{self.user}] Channel relay stopped.")



def activate_cluster(notify_takeover: bool = True) -> dict:
    """Switch from STANDBY to ACTIVE and immediately promote pre-warmed streams."""
    was_standby = not CLUSTER_ACTIVE_EVENT.is_set()
    try:
        if os.path.exists(STANDBY_FLAG_PATH):
            os.remove(STANDBY_FLAG_PATH)
    except OSError:
        pass

    CLUSTER_ACTIVE_EVENT.set()
    promoted = 0
    with WORKERS_LOCK:
        for entry in WORKERS.values():
            relay: ChannelRelay = entry["relay"]
            if relay.promote_from_standby():
                promoted += 1

    if was_standby:
        log(f"[CLUSTER] Activated node {MY_NAME} (promoted {promoted} prewarmed stream(s)).")
        if notify_takeover and promoted > 0:
            notify_telegram(
                f"🔄 <b>تم تسليم القيادة واستلام البثوث على {MY_NAME} بنجاح</b>\n"
                f"• <b>البثوث المنقولة فوراً:</b> <code>{promoted}</code>"
            )
    return {"activated": True, "was_standby": was_standby, "promoted": promoted}


def trigger_handoff_quiesce() -> None:
    """Abort local publishers without FCUnpublish for sub-second peer cutover."""
    log("[HANDOFF] Quiesce signal received; cutting local publishers cleanly.")
    HANDOFF_QUIESCE_EVENT.set()
    SHUTDOWN_EVENT.set()
    with WORKERS_LOCK:
        entries = list(WORKERS.values())
    for entry in entries:
        relay: ChannelRelay = entry["relay"]
        relay.stop_event.set()
        relay.on_live_ended("handoff quiesce")
        relay.stop_pipeline("handoff quiesce", abrupt_handoff=True)


def is_cluster_ready() -> tuple[bool, dict]:
    if not DAEMON_READY_EVENT.is_set():
        return False, {"ok": False, "reason": "restreamer initializing"}
    if REQUIRE_BOT_READY and not os.path.exists(BOT_READY_PATH):
        return False, {"ok": False, "reason": "bot initializing"}

    mode = "active" if CLUSTER_ACTIVE_EVENT.is_set() else "standby"
    with WORKERS_LOCK:
        relays = [e["relay"] for e in WORKERS.values()]

    prewarmed = [r.user for r in relays if r.is_prewarmed()]
    live = [r.user for r in relays if r.pipeline_live]

    if mode == "standby" and relays:
        elapsed = time.monotonic() - DAEMON_BOOT_TIME
        if elapsed < PREWARM_READY_WAIT_SEC and len(prewarmed) < len(relays):
            any_initializing = any(
                (not r.initial_check_done) or (r.prewarming and not r.is_prewarmed())
                for r in relays
            )
            if any_initializing or elapsed < 4.0:
                return False, {
                    "ok": False,
                    "mode": mode,
                    "reason": "prewarming GOP buffers",
                    "prewarmed": prewarmed,
                }

    return True, {
        "ok": True,
        "node": MY_NAME,
        "mode": mode,
        "prewarmed": prewarmed,
        "live": live,
        "rss_mb": round(get_rss_mb(), 1),
        "uptime_sec": round(time.monotonic() - DAEMON_BOOT_TIME, 1),
    }


class _ControlHandler(http.server.BaseHTTPRequestHandler):
    def _send_json(self, code: int, payload: dict) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        parsed = urlsplit(self.path)
        req_path = parsed.path
        if req_path == "/pool_streams":
            qs = parse_qs(parsed.query)
            pool_id = (qs.get("pool") or ["master"])[0]
            all_streams = load_streams()
            matched = [
                s for s in all_streams
                if s.get("enabled", True)
                and (s.get("pool", "master") == pool_id or s.get("pending_pool") == pool_id)
            ]
            self._send_json(200, {"pool": pool_id, "streams": matched, "global": load_global_config()})
            return
        if req_path == "/ready":
            ready, info = is_cluster_ready()
            self._send_json(200 if ready else 503, info)
            return
        if req_path == "/status":
            _, info = is_cluster_ready()
            with WORKERS_LOCK:
                info["channels"] = [
                    {
                        "id": r.sid,
                        "user": r.user,
                        "platform": r.platform,
                        "layout": r.layout,
                        "live": r.pipeline_live,
                        "prewarming": r.prewarming,
                        "warm": r.is_prewarmed(),
                        "sessions": r.session_number,
                        "dup_skipped": r.total_dup_skipped,
                    }
                    for r in (e["relay"] for e in WORKERS.values())
                ]
            self._send_json(200, info)
            return
        self._send_json(404, {"error": "not found"})

    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length", "0") or "0")
        raw = self.rfile.read(min(length, 2 * 1024 * 1024)) if length > 0 else b""
        if self.path == "/sync":
            try:
                payload = json.loads(raw.decode("utf-8")) if raw else {}
                if isinstance(payload.get("streams"), list):
                    save_streams(payload["streams"], touch_reload=True)
                if isinstance(payload.get("global"), dict):
                    save_global_config(payload["global"])
                self._send_json(200, {"synced": True})
            except Exception as exc:
                self._send_json(400, {"error": str(exc)})
            return

        if self.path == "/activate":
            res = activate_cluster(notify_takeover=True)
            self._send_json(200, res)
            return

        if self.path == "/worker_status":
            try:
                payload = json.loads(raw.decode("utf-8")) if raw else {}
                pool_name = payload.get("pool") or "worker"
                if isinstance(payload.get("metrics"), dict):
                    update_cluster_metric(pool_name, payload["metrics"])
                for ch in payload.get("channels") or []:
                    sid = ch.get("id")
                    user = ch.get("user", "")
                    if not sid:
                        continue
                    update_stream_status(
                        sid,
                        user,
                        bool(ch.get("live")),
                        extra={
                            "platform": ch.get("platform", "YouTube"),
                            "layout": ch.get("layout", "portrait_copy"),
                            "sessions": ch.get("sessions", 0),
                            "dup_skipped": ch.get("dup_skipped", 0),
                            "live_since": ch.get("live_since"),
                            "prewarming": bool(ch.get("prewarming")),
                            "last_error": ch.get("last_error", ""),
                            "pool": payload.get("pool", "worker"),
                        },
                    )
                self._send_json(200, {"updated": True})
            except Exception as exc:
                self._send_json(400, {"error": str(exc)})
            return

        if self.path == "/quiesce":
            self._send_json(200, {"quiescing": True})
            threading.Thread(target=trigger_handoff_quiesce, daemon=True).start()
            return

        self._send_json(404, {"error": "not found"})

    def log_message(self, format: str, *args) -> None:
        return


class _ThreadingHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def start_control_server() -> None:
    try:
        server = _ThreadingHTTPServer(("0.0.0.0", CONTROL_PORT), _ControlHandler)
        threading.Thread(
            target=server.serve_forever,
            name="control-http",
            daemon=True,
        ).start()
        log(f"[CTRL] HTTP control server listening on port {CONTROL_PORT}.")
    except Exception as exc:
        log(f"[CTRL] Failed to start HTTP control server on {CONTROL_PORT}: {exc}")




def _read_sys_cpu_times() -> Optional[tuple[int, int]]:
    try:
        with open("/proc/stat", "r", encoding="utf-8") as handle:
            parts = handle.readline().split()
        if not parts or parts[0] != "cpu":
            return None
        vals = [int(x) for x in parts[1:8]]
        idle = vals[3] + (vals[4] if len(vals) > 4 else 0)
        return sum(vals), idle
    except Exception:
        return None



_NET_SAMPLE_LOCK = threading.Lock()
_LAST_NET_SAMPLE: Optional[tuple[float, int, int]] = None


def _collect_node_metrics(cpu_pct: Optional[float] = None) -> dict:
    global _LAST_NET_SAMPLE
    if cpu_pct is None:
        cpu_pct = float(psutil.cpu_percent(interval=0.1))
    ram = psutil.virtual_memory()
    net = psutil.net_io_counters()
    now = time.monotonic()
    up_mbps = 0.0
    down_mbps = 0.0
    with _NET_SAMPLE_LOCK:
        if _LAST_NET_SAMPLE is not None:
            prev_t, prev_sent, prev_recv = _LAST_NET_SAMPLE
            dt = max(0.2, now - prev_t)
            up_mbps = max(0.0, (net.bytes_sent - prev_sent) * 8.0 / dt / 1_000_000.0)
            down_mbps = max(0.0, (net.bytes_recv - prev_recv) * 8.0 / dt / 1_000_000.0)
        _LAST_NET_SAMPLE = (now, net.bytes_sent, net.bytes_recv)

    with WORKERS_LOCK:
        relays = [e["relay"] for e in WORKERS.values()]
    return {
        "node": MY_NAME,
        "cpu_pct": round(float(cpu_pct), 1),
        "ram_pct": round(float(ram.percent), 1),
        "ram_used_mb": int(ram.used // (1024 * 1024)),
        "ram_total_mb": int(ram.total // (1024 * 1024)),
        "up_mbps": round(up_mbps, 2),
        "down_mbps": round(down_mbps, 2),
        "total_streams": len(relays),
        "live_streams": sum(1 for r in relays if r.pipeline_live),
    }


def _discover_tailscale_ips(prefix: str) -> list[str]:
    try:
        proc = subprocess.run(
            ["sudo", "tailscale", "status", "--json"],
            capture_output=True,
            text=True,
            timeout=5,
        )
        if proc.returncode != 0 or not proc.stdout.strip():
            return []
        data = json.loads(proc.stdout)
        peers = (data.get("Peer") or {}).values()
        matches = []
        for peer in peers:
            if not peer.get("Online"):
                continue
            hn = str(peer.get("HostName") or "")
            if hn.startswith(prefix):
                ips = peer.get("TailscaleIPs") or []
                if ips:
                    matches.append((str(peer.get("Created") or ""), ips[0]))
        matches.sort(key=lambda x: x[0], reverse=True)
        return [ip for _, ip in matches]
    except Exception:
        return []


def _dispatch_worker_workflow(pool_id: str) -> bool:
    if not GH_PAT or not GITHUB_REPOSITORY:
        log(f"[OFFLOAD] Cannot dispatch {pool_id}: GH_PAT or GITHUB_REPOSITORY missing.")
        return False
    url = f"https://api.github.com/repos/{GITHUB_REPOSITORY}/actions/workflows/{WORKER_WORKFLOW_FILE}/dispatches"
    try:
        resp = requests.post(
            url,
            headers={
                "Authorization": f"Bearer {GH_PAT}",
                "Accept": "application/vnd.github+json",
            },
            json={
                "ref": WORKER_BRANCH,
                "inputs": {"pool_id": pool_id, "receive": "false"},
            },
            timeout=10,
        )
        ok = resp.status_code in (200, 201, 204)
        log(f"[OFFLOAD] Dispatched {WORKER_WORKFLOW_FILE} for {pool_id} -> HTTP {resp.status_code}")
        return ok
    except Exception as exc:
        log(f"[OFFLOAD] Failed to dispatch {pool_id}: {exc}")
        return False


def _choose_offload_target_pool(configured: list[dict]) -> Optional[str]:
    counts: dict[str, int] = {}
    for s in configured:
        if not s.get("enabled", True):
            continue
        p = s.get("pending_pool") or s.get("pool", "master")
        counts[p] = counts.get(p, 0) + 1
    for i in range(1, MAX_AUTO_WORKERS + 1):
        name = f"worker-{i}"
        if counts.get(name, 0) < MAX_STREAMS_PER_WORKER:
            return name
    return None


def _is_landscape_layout(layout: str) -> bool:
    return layout in ("landscape_720p", "landscape_capcut", "landscape_1440p60", "landscape_720p60")


def _pick_heaviest_local_stream(active_relays: list[ChannelRelay]) -> Optional[ChannelRelay]:
    portrait_relays = [r for r in active_relays if not _is_landscape_layout(r.layout)]
    if len(portrait_relays) <= 1:
        return None
    return portrait_relays[-1]


def _worker_sync_loop() -> None:
    last_status_push = 0.0
    cached_master_ip = None
    while not SHUTDOWN_EVENT.is_set():
        try:
            candidates = ([cached_master_ip] if cached_master_ip else []) + [
                ip for ip in _discover_tailscale_ips(MASTER_TS_PREFIX) if ip != cached_master_ip
            ]
            master_ip = None
            for ip in candidates:
                try:
                    r = requests.get(f"http://{ip}:{CONTROL_PORT}/pool_streams", params={"pool": WORKER_POOL_ID}, timeout=3)
                    if r.status_code == 200:
                        master_ip = ip
                        cached_master_ip = ip
                        payload_json = r.json()
                        remote_global = payload_json.get("global")
                        if isinstance(remote_global, dict) and remote_global:
                            save_global_config(remote_global)
                        remote_streams = payload_json.get("streams") or []
                        current_streams = load_streams()
                        if remote_streams != current_streams:
                            save_streams(remote_streams, touch_reload=True)
                        break
                except Exception:
                    continue

            now = time.monotonic()
            if master_ip and now - last_status_push >= 10.0:
                last_status_push = now
                with WORKERS_LOCK:
                    channels = [
                        {
                            "id": r.sid,
                            "user": r.user,
                            "platform": r.platform,
                            "layout": r.layout,
                            "live": r.pipeline_live,
                            "prewarming": r.prewarming,
                            "sessions": r.session_number,
                            "dup_skipped": r.total_dup_skipped,
                            "live_since": r.live_started_at if r.pipeline_live else None,
                            "last_error": r.last_error,
                        }
                        for r in (e["relay"] for e in WORKERS.values())
                    ]
                try:
                    requests.post(
                        f"http://{master_ip}:{CONTROL_PORT}/worker_status",
                        json={"pool": WORKER_POOL_ID, "channels": channels, "metrics": _collect_node_metrics()},
                        timeout=3,
                    )
                except Exception:
                    pass
        except Exception as exc:
            log(f"[{WORKER_POOL_ID}] Sync loop error: {exc}")
        SHUTDOWN_EVENT.wait(5.0)


def main() -> None:
    global REQUIRE_BOT_READY
    if WORKER_POOL_ID != "master":
        REQUIRE_BOT_READY = 0
    if hasattr(signal, "SIGPIPE"):
        signal.signal(signal.SIGPIPE, signal.SIG_IGN)

    if len(sys.argv) >= 3 and sys.argv[1] in ("--filler", "--test-files"):
        from flv_engine import main_cli

        main_cli()
        return

    ensure_data_dir()
    if os.path.exists(STANDBY_FLAG_PATH):
        CLUSTER_ACTIVE_EVENT.clear()
        log(f"[{MY_NAME}] Starting in STANDBY/PREWARM mode (waiting for /activate cutover).")
    else:
        CLUSTER_ACTIVE_EVENT.set()
        log(f"[{MY_NAME}] Starting in ACTIVE mode.")

    slate_thread = None
    if COPY_VIDEO and FILLER_KBPS > 0 and SLATE_SEC > 0:
        slate_thread = threading.Thread(
            target=ensure_slate, name="slate-builder", daemon=True
        )
        slate_thread.start()

    start_control_server()
    if WORKER_POOL_ID != "master":
        threading.Thread(target=_worker_sync_loop, name="worker-sync", daemon=True).start()

    def stop_channel(sid: str, join_timeout: float = 25.0) -> None:
        with WORKERS_LOCK:
            entry = WORKERS.pop(sid, None)
        if not entry:
            return
        relay: ChannelRelay = entry["relay"]
        th: threading.Thread = entry["thread"]
        try:
            relay.stop_event.set()
            relay.on_live_ended("stopped by supervisor")
            th.join(timeout=join_timeout)
            if th.is_alive():
                log(f"[MAIN] Channel {sid} did not stop in {join_timeout}s; killing pipeline.")
                relay.stop_pipeline("forced stop")
                th.join(timeout=5.0)
        except Exception as exc:
            log(f"[MAIN] stop_channel({sid}) error: {exc!r}")

    def handle_signal(_signum, _frame) -> None:
        SHUTDOWN_EVENT.set()
        with WORKERS_LOCK:
            sids = list(WORKERS.keys())
        for sid in sids:
            stop_channel(sid, join_timeout=12.0)
        sys.exit(0)

    def handle_handoff_signal(_signum, _frame) -> None:
        trigger_handoff_quiesce()
        sys.exit(0)

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)
    if hasattr(signal, "SIGUSR1"):
        signal.signal(signal.SIGUSR1, handle_handoff_signal)

    standby_started_at = time.monotonic()
    prev_cpu = _read_sys_cpu_times()
    high_cpu_since: Optional[float] = None
    last_offload_at = -1e9
    offload_inflight: set[str] = set()
    offload_lock = threading.Lock()
    landscape_dispatch_at: dict[str, float] = {}

    while not SHUTDOWN_EVENT.is_set():
        try:
            if not CLUSTER_ACTIVE_EVENT.is_set():
                if not os.path.exists(STANDBY_FLAG_PATH):
                    activate_cluster(notify_takeover=True)
                elif time.monotonic() - standby_started_at >= STANDBY_MAX_SEC:
                    log(f"[CLUSTER] Standby timeout ({STANDBY_MAX_SEC:.0f}s) reached; auto-activating.")
                    activate_cluster(notify_takeover=True)

            if os.path.exists("/tmp/reload_restreamer"):
                try:
                    os.remove("/tmp/reload_restreamer")
                except OSError:
                    pass

            if os.path.exists("/tmp/restart_all_streams"):
                try:
                    os.remove("/tmp/restart_all_streams")
                except OSError:
                    pass
                with WORKERS_LOCK:
                    sids = list(WORKERS.keys())
                for sid in sids:
                    stop_channel(sid)

            configured = load_streams()
            prune_statuses({s["id"] for s in configured})
            if WORKER_POOL_ID == "master":
                for s in configured if not ALLOW_LOCAL_LANDSCAPE else []:
                    if not s.get("enabled", True):
                        continue
                    if _is_landscape_layout(s.get("layout", "")):
                        sid = s["id"]
                        dedicated_pool = f"landscape-{sid}"
                        if s.get("pool") != dedicated_pool:
                            def _assign_dedicated(streams_list: list, target_id=sid, pool_name=dedicated_pool):
                                for item in streams_list:
                                    if item.get("id") == target_id:
                                        item["pool"] = pool_name
                                        item.pop("pending_pool", None)
                                        return True
                                return False
                            mutate_streams(_assign_dedicated, touch_reload=False)
                            s["pool"] = dedicated_pool
                        now_ls = time.monotonic()
                        if now_ls - landscape_dispatch_at.get(sid, -1e9) >= 180.0:
                            landscape_dispatch_at[sid] = now_ls
                            def _ensure_landscape_runner(pool_name=dedicated_pool):
                                if not _discover_tailscale_ips(f"worker-{pool_name}-"):
                                    _dispatch_worker_workflow(pool_name)
                            threading.Thread(
                                target=_ensure_landscape_runner,
                                name=f"disp-{sid}",
                                daemon=True,
                            ).start()

                active_map = {
                    s["id"]: s for s in configured
                    if s.get("enabled", True)
                    and s.get("pool", "master") == "master"
                    and (ALLOW_LOCAL_LANDSCAPE or not _is_landscape_layout(s.get("layout", "")))
                }
            else:
                active_map = {
                    s["id"]: s for s in configured
                    if s.get("enabled", True)
                    and (s.get("pool", "master") == WORKER_POOL_ID or s.get("pending_pool") == WORKER_POOL_ID)
                }

            with WORKERS_LOCK:
                existing_sids = list(WORKERS.keys())

            for sid in existing_sids:
                if sid not in active_map:
                    stop_channel(sid)

            for sid, sdata in active_map.items():
                with WORKERS_LOCK:
                    entry = WORKERS.get(sid)
                if entry is not None:
                    old = entry["relay"].data
                    if (
                        old.get("target_url") != sdata.get("target_url")
                        or old.get("layout") != sdata.get("layout")
                        or old.get("platform") != sdata.get("platform")
                    ):
                        log(f"[MAIN] Updating stream @{sdata.get('tiktok_user')} without interrupting other channels.")
                        stop_channel(sid)

            for sid, sdata in active_map.items():
                with WORKERS_LOCK:
                    entry = WORKERS.get(sid)
                    need_start = entry is None or not entry["thread"].is_alive()
                if need_start:
                    try:
                        relay = ChannelRelay(sdata, slate_thread=slate_thread)
                        th = threading.Thread(
                            target=relay.run,
                            daemon=True,
                            name=f"relay-{sid}",
                        )
                        with WORKERS_LOCK:
                            WORKERS[sid] = {"relay": relay, "thread": th}
                        th.start()
                    except Exception as exc:
                        log(f"[MAIN] Could not start channel {sid}: {exc!r}")

            if not DAEMON_READY_EVENT.is_set():
                try:
                    with open("/tmp/daemon_ready", "w", encoding="utf-8") as handle:
                        handle.write("ok")
                except OSError:
                    pass
                DAEMON_READY_EVENT.set()

            if WORKER_POOL_ID == "master" and CLUSTER_ACTIVE_EVENT.is_set() and not DISABLE_WORKER_OFFLOAD:
                if int(time.monotonic()) % 10 < 2:
                    try:
                        update_cluster_metric("master", _collect_node_metrics())
                    except Exception:
                        pass
                cur_cpu = _read_sys_cpu_times()
                cpu_pct = 0.0
                if cur_cpu is not None and prev_cpu is not None:
                    dt = cur_cpu[0] - prev_cpu[0]
                    di = cur_cpu[1] - prev_cpu[1]
                    if dt > 0:
                        cpu_pct = max(0.0, min(100.0, 100.0 * (dt - di) / dt))
                prev_cpu = cur_cpu

                now_m = time.monotonic()
                if cpu_pct >= CPU_OFFLOAD_THRESHOLD:
                    if high_cpu_since is None:
                        high_cpu_since = now_m
                    elif (
                        now_m - high_cpu_since >= CPU_OFFLOAD_SUSTAINED_SEC
                        and now_m - last_offload_at >= CPU_OFFLOAD_COOLDOWN_SEC
                    ):
                        with WORKERS_LOCK:
                            local_relays = [
                                e["relay"] for e in WORKERS.values()
                                if e["relay"].sid not in offload_inflight
                            ]
                        victim = _pick_heaviest_local_stream(local_relays)
                        target_pool = _choose_offload_target_pool(configured) if victim else None
                        if victim is not None and target_pool is not None:
                            last_offload_at = now_m
                            high_cpu_since = None
                            v_sid = victim.sid
                            v_user = victim.user
                            with offload_lock:
                                offload_inflight.add(v_sid)
                            log(
                                f"[OFFLOAD] CPU {cpu_pct:.1f}% >= {CPU_OFFLOAD_THRESHOLD:.0f}% for "
                                f"{CPU_OFFLOAD_SUSTAINED_SEC:.0f}s; offloading @{v_user} -> {target_pool}"
                            )

                            def _mark_pending(streams_list: list):
                                for item in streams_list:
                                    if item.get("id") == v_sid:
                                        item["pending_pool"] = target_pool
                                        return True
                                return False

                            mutate_streams(_mark_pending, touch_reload=False)

                            def _run_offload(sid=v_sid, uname=v_user, pool=target_pool, cp=cpu_pct):
                                try:
                                    ts_prefix = f"worker-{pool}-"
                                    ips = _discover_tailscale_ips(ts_prefix)
                                    if not ips:
                                        _dispatch_worker_workflow(pool)
                                    deadline = time.monotonic() + WORKER_HANDOFF_WAIT_SEC
                                    worker_ip = None
                                    while time.monotonic() < deadline and not SHUTDOWN_EVENT.is_set():
                                        for ip in _discover_tailscale_ips(ts_prefix):
                                            try:
                                                rr = requests.get(f"http://{ip}:{CONTROL_PORT}/ready", timeout=3)
                                                if rr.status_code == 200:
                                                    worker_ip = ip
                                                    break
                                            except Exception:
                                                continue
                                        if worker_ip:
                                            break
                                        SHUTDOWN_EVENT.wait(3.0)

                                    if not worker_ip:
                                        log(f"[OFFLOAD] Worker {pool} did not become ready in time; keeping @{uname} on master.")
                                        def _clear_pending(streams_list: list):
                                            for item in streams_list:
                                                if item.get("id") == sid:
                                                    item.pop("pending_pool", None)
                                                    return True
                                            return False
                                        mutate_streams(_clear_pending, touch_reload=False)
                                        return

                                    def _commit_pool(streams_list: list):
                                        for item in streams_list:
                                            if item.get("id") == sid:
                                                item["pool"] = pool
                                                item.pop("pending_pool", None)
                                                return True
                                        return False

                                    mutate_streams(_commit_pool, touch_reload=True)
                                    with WORKERS_LOCK:
                                        ent = WORKERS.pop(sid, None)
                                    if ent is not None:
                                        rel: ChannelRelay = ent["relay"]
                                        rel.stop_event.set()
                                        rel.on_live_ended("offload to worker")
                                        rel.stop_pipeline("offload cutover", abrupt_handoff=True)
                                    try:
                                        requests.post(f"http://{worker_ip}:{CONTROL_PORT}/activate", timeout=5)
                                    except Exception:
                                        pass
                                    notify_telegram(
                                        f"⚡ <b>تم نقل بث @{html.escape(uname)} إلى {html.escape(pool)} تلقائياً</b>\n"
                                        f"• <b>السبب:</b> ضغط المعالج ({cp:.0f}% &gt;= {CPU_OFFLOAD_THRESHOLD:.0f}%)"
                                    )
                                finally:
                                    with offload_lock:
                                        offload_inflight.discard(sid)

                            threading.Thread(target=_run_offload, name=f"offload-{v_sid}", daemon=True).start()
                else:
                    high_cpu_since = None

        except Exception as exc:
            log(f"[MAIN] Supervisor loop error: {exc!r}")

        SHUTDOWN_EVENT.wait(2.0)


if __name__ == "__main__":
    main()
