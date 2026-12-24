"""
================================================================================
POLAR-AERO OMEGA TELEMETRY, LIVE DOPPLER SKYVIEW & ICE-HORIZON WORKBENCH v6
(polar_omega_v6.py)

Architecture:
  1) WeatherFeedWorker (QThread):
     - Fetches real current observations & 7-day hourly forecasts from
       Open-Meteo (no API key required) for global localities with TTL caching.
  2) DopplerSkyViewWorker (QThread):
     - Fetches live past-2h Doppler radar frames (10-min intervals) from the
       RainViewer public Weather Maps API (Universal Blue + snow mode, z <= 7)
       aligned over NASA GIBS Blue Marble or darkened OpenStreetMap basemaps.
     - Disk-caches tiles and manifests to respect API rate/usage policies.
  3) SimulationEngine (QThread):
     - Fuses real global weather (or pure synthetic mode) with Cold-As-Ice
       Emitter simulation biases (cryo-bias, wind-chill, dew-point, opacity).
     - Stateful SciPy SOS bandpass filtering + Hann-windowed Welch PSD.
     - WGS84 Skyfield ephemeris/Doppler & antimeridian-split ground tracks.
     - Vectorized Omega & 132.EmYY4Dd286+91 transforms.
     - Multi-horizon damped forecast projector (24h / 72h / 168h) overlaid
       against live Open-Meteo 7-day projections when available.
  4) AIAnalystWorker (QThread):
     - Hot-reconfigurable Gemini API key & model via the in-app control card.
     - Uses google-genai (>=2.34.0) Interactions API with Pydantic JSON schema
       and non-blocking auth verification (local heuristic fallback offline).
  5) PersistenceWorker (QThread):
     - Dedicated SQLite WAL batch writer, JSONL stream, rotating logs, UDP bus.
  6) MainWindow (PyQt6):
     - Doppler SkyView composited radar image tab (loop playback, opacity, zoom,
       PPI sweep, emitter plume, satellite reticle, dBZ legend, PNG export).
     - Telemetry/DSP, Sky Radar & Ground Track, Long-Term Forecast, Pass Table,
       and AI Diagnostics tabs.

Note: Integrates real atmospheric observations, live public Doppler radar
imagery, and orbital Doppler telemetry with an interactive weather/RF bias
simulation model. Does not emit physical energy or control real-world weather.
================================================================================
"""

from __future__ import annotations

import argparse
from collections import deque
import csv
from dataclasses import astuple, dataclass, fields
from datetime import datetime, timedelta, timezone
import hashlib
import json
import logging
from logging.handlers import RotatingFileHandler
import math
import os
from pathlib import Path
import queue
import socket
import sqlite3
import sys
import threading
import time
import urllib.error
import urllib.request

import numpy as np
from PyQt6.QtCore import QPointF, QRectF, Qt, QThread, QTimer, pyqtSignal, pyqtSlot
from PyQt6.QtGui import (
    QBrush,
    QColor,
    QFont,
    QImage,
    QLinearGradient,
    QPainter,
    QPainterPath,
    QPen,
    QPolygonF,
    QRadialGradient,
)
from PyQt6.QtWidgets import (
    QAbstractItemView,
    QApplication,
    QCheckBox,
    QComboBox,
    QDial,
    QDialog,
    QDialogButtonBox,
    QDoubleSpinBox,
    QFileDialog,
    QFormLayout,
    QFrame,
    QGridLayout,
    QGroupBox,
    QHBoxLayout,
    QHeaderView,
    QLabel,
    QLineEdit,
    QMainWindow,
    QMessageBox,
    QPlainTextEdit,
    QPushButton,
    QScrollArea,
    QSlider,
    QSpinBox,
    QSplitter,
    QTabWidget,
    QTableWidget,
    QTableWidgetItem,
    QVBoxLayout,
    QWidget,
)
import pyqtgraph as pg
from scipy import signal
from skyfield.api import EarthSatellite, load, wgs84

# Optional Google GenAI + Pydantic integration (clean offline fallback if absent)
try:
    from google import genai
    from pydantic import BaseModel

    class TelemetryAdvice(BaseModel):
        # Strictly flat, required fields for reliable constrained decoding
        summary: str
        duty_shift: float
        forecast_trend: str
        projected_24h_wc_delta_c: float

    GENAI_AVAILABLE = True
except Exception:  # pragma: no cover
    genai = None
    TelemetryAdvice = None
    GENAI_AVAILABLE = False


# --- CONSTANTS & DEFAULTS ---
APP_USER_AGENT = "PolarAeroOmegaWorkbench/6.0 (desktop weather-telemetry simulator)"
CACHE_DIR = Path.home() / ".polar_omega_v6_cache"

DEFAULT_DB_PATH = "polar_arctic_omega_telemetry_v6.db"
DEFAULT_LOG_PATH = "polar_omega_communicator_v6.log"
DEFAULT_JSONL_PATH = "polar_omega_stream_v6.jsonl"
DEFAULT_UDP_HOST = "127.0.0.1"
DEFAULT_UDP_PORT = 50505
DEFAULT_GEMINI_MODEL = "gemini-4-hydrogen"

RAINVIEWER_MANIFEST_URL = "https://api.rainviewer.com/public/weather-maps.json"
RAINVIEWER_COLOR_UNIVERSAL_BLUE = 2
RAINVIEWER_OPTIONS = "1_1"  # smoothed + separate snow color
RAINVIEWER_MAX_ZOOM = 7
OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
NASA_GIBS_BLUEMARBLE_TMPL = (
    "https://gibs.earthdata.nasa.gov/wmts/epsg3857/best/"
    "BlueMarble_NextGeneration/default/EPSG3857_500m/{z}/{y}/{x}.jpeg"
)
OSM_TILE_TMPL = "https://tile.openstreetmap.org/{z}/{x}/{y}.png"

SPEED_OF_LIGHT_M_S = 299_792_458.0
SFREQ = 500.0
N_CHANNELS = 21
CHUNK_DURATION_S = 1.5
BATCH_SIZE = 10
HISTORY_LEN = 240
AI_EVAL_INTERVAL = 5

PROFILE_TAGS: tuple[str, ...] = (
    "ROUTE_ALPHA_01",
    "ROUTE_BETA_02",
    "ROUTE_GAMMA_03",
    "ROUTE_DELTA_04",
    "ROUTE_LOCAL_00",
)

ANTENNA_PULSE_SEQ: tuple[str, ...] = ("IN", "OUT", "OUT", "IN")

GLOBAL_NODES: dict[str, tuple[float, float]] = {
    "ARCTIC_INUVIK_POLAR": (68.3607, -133.5238),
    "ARCTIC_SVALBARD_HORIZON": (78.2232, 15.6267),
    "ARCTIC_ALERT_NUNAVUT": (82.5018, -62.3481),
    "ARCTIC_TROMSO_FJORD": (69.6492, 18.9553),
    "PACIFIC_VANCOUVER_COAST": (49.2827, -123.1207),
    "ATLANTIC_REYKJAVIK_FJORD": (64.1466, -21.9426),
    "GREENLAND_THULE_ICE": (76.5312, -68.7032),
    "ANTARCTIC_MCMURDO_RIDGE": (-77.8419, 166.6863),
    "ANTARCTIC_VOSTOK_PLATEAU": (-78.4645, 106.8373),
    "SIBERIA_YAKUTSK_PERMAFROST": (62.0397, 129.7422),
}

DEFAULT_TLES: list[tuple[str, str, str]] = [
    (
        "ISS (ZARYA)",
        "1 25544U 98067A   26085.51234567  .00016717  00000-0  10270-3 0  9993",
        "2 25544  51.6416  30.2981 0005423 147.2351 213.0882 15.49415352445121",
    ),
    (
        "NOAA-19 (REF)",
        "1 33591U 09005A   26085.50000000  .00000056  00000-0  34125-4 0  9992",
        "2 33591  99.1456 120.4567 0014234  45.1234 315.1234 14.12345678912345",
    ),
    (
        "METOP-B (REF)",
        "1 38771U 12049A   26085.40000000  .00000045  00000-0  28143-4 0  9990",
        "2 38771  98.7123  45.1234 0001234 120.1234 240.1234 14.21345678912345",
    ),
]

WMO_CODES: dict[int, str] = {
    0: "Clear sky",
    1: "Mainly clear",
    2: "Partly cloudy",
    3: "Overcast",
    45: "Fog",
    48: "Depositing rime fog",
    51: "Light drizzle",
    53: "Moderate drizzle",
    55: "Dense drizzle",
    56: "Light freezing drizzle",
    57: "Dense freezing drizzle",
    61: "Slight rain",
    63: "Moderate rain",
    65: "Heavy rain",
    66: "Light freezing rain",
    67: "Heavy freezing rain",
    71: "Slight snow fall",
    73: "Moderate snow fall",
    75: "Heavy snow fall",
    77: "Snow grains",
    80: "Slight rain showers",
    81: "Moderate rain showers",
    82: "Violent rain showers",
    85: "Slight snow showers",
    86: "Heavy snow showers",
    95: "Thunderstorm",
    96: "Thunderstorm w/ slight hail",
    99: "Thunderstorm w/ heavy hail",
}

DARK_QSS = """
QMainWindow, QWidget {
    background-color: #0b0f14;
    color: #d6e2ef;
    font-family: "Segoe UI", "Inter", "Consolas", sans-serif;
    font-size: 11px;
}
QGroupBox {
    border: 1px solid #1e2d3d;
    border-radius: 6px;
    margin-top: 8px;
    padding: 8px 6px 6px 6px;
    font-weight: 600;
    color: #6cc5f0;
}
QGroupBox#ApiBox {
    border: 1px solid #285d7a;
    background-color: #0e1924;
    color: #5ee2ff;
}
QGroupBox#LiveBox {
    border: 1px solid #245b4f;
    background-color: #0c1b18;
    color: #59f0c8;
}
QGroupBox::title {
    subcontrol-origin: margin;
    left: 10px;
    padding: 0 4px;
}
QFrame#KpiCard {
    background-color: #111923;
    border: 1px solid #1f3144;
    border-radius: 6px;
}
QFrame#DialCard {
    background-color: #101720;
    border: 1px solid #1c2a3a;
    border-radius: 6px;
}
QPushButton {
    background-color: #172331;
    border: 1px solid #2b4259;
    border-radius: 4px;
    padding: 5px 8px;
    color: #d6e2ef;
    font-weight: 600;
}
QPushButton:hover {
    background-color: #1f3247;
    border-color: #4aa3df;
}
QPushButton:checked {
    background-color: #0e4a5e;
    border-color: #36d6f5;
    color: #e6fbff;
}
QPushButton#MasterRunBtn:checked {
    background-color: #135e3b;
    border-color: #3de091;
    color: #e9fff4;
}
QPushButton#ConnectBtn {
    background-color: #143f54;
    border-color: #39bce6;
    color: #e3f9ff;
}
QPushButton#ConnectBtn:hover {
    background-color: #1a5470;
}
QComboBox, QSpinBox, QDoubleSpinBox, QLineEdit {
    background-color: #0f161f;
    border: 1px solid #283c50;
    border-radius: 4px;
    padding: 4px 6px;
    color: #e4eef7;
}
QPlainTextEdit, QTableWidget {
    background-color: #0c1219;
    border: 1px solid #1e2d3d;
    border-radius: 4px;
    gridline-color: #1a2735;
}
QHeaderView::section {
    background-color: #14202c;
    color: #7ccaf5;
    border: 1px solid #1e2d3d;
    padding: 4px;
    font-weight: 600;
}
QTabWidget::pane {
    border: 1px solid #1e2d3d;
    border-radius: 4px;
}
QTabBar::tab {
    background-color: #121a24;
    color: #8fa6bc;
    padding: 6px 12px;
    border: 1px solid #1e2d3d;
    border-bottom: none;
    border-top-left-radius: 4px;
    border-top-right-radius: 4px;
    margin-right: 2px;
}
QTabBar::tab:selected {
    background-color: #182738;
    color: #62d8ff;
    font-weight: 600;
}
QStatusBar {
    background-color: #0e151d;
    border-top: 1px solid #1e2d3d;
    color: #8fb8d8;
}
"""


# --- DATA CONTRACTS ---
@dataclass(frozen=True)
class EmitterControls:
    node_name: str = "ARCTIC_INUVIK_POLAR"
    satellite_mode: str = "AUTO_MAX_EL"
    auto_cycle_nodes: bool = False
    use_live_weather: bool = True
    pulse_mode: str = "AUTO"
    filter_enabled: bool = True
    filter_low_hz: float = 0.8
    filter_high_hz: float = 48.0
    temp_offset_c: float = 0.0
    cold_emitter_bias_c: float = -6.0
    wind_speed_kmh: float = 28.0
    grey_opacity_bias_pct: float = 0.0
    moisture_bias_pct: float = 0.0
    pressure_anomaly_hpa: float = 0.0
    carrier_offset_mhz: float = 0.0
    manual_duty_override: bool = False
    manual_duty_ratio: float = 0.50
    max_duty_slew: float = 0.04
    polar_gain: float = 1.6
    harmonic_freq_hz: float = 12.0
    gate_freq_hz: float = 10.0
    cadence_ms: int = 1000
    forecast_horizon_h: int = 72
    ai_enabled: bool = True
    ai_interval: int = AI_EVAL_INTERVAL
    udp_enabled: bool = True
    recording_enabled: bool = True


@dataclass(frozen=True)
class LiveWeatherObs:
    node_name: str
    lat: float
    lon: float
    fetched_utc: str
    temp_c: float
    apparent_c: float
    dew_point_c: float
    rh_pct: float
    pressure_msl_hpa: float
    cloud_cover_pct: float
    wind_speed_kmh: float
    wind_dir_deg: float
    precip_mm: float
    snowfall_cm: float
    weather_code: int
    hourly_hours: np.ndarray
    hourly_wc_c: np.ndarray
    hourly_cloud_pct: np.ndarray


@dataclass(frozen=True)
class TelemetryPacket:
    utc_timestamp: str
    node_location: str
    data_source_mode: str
    antenna_pulse_state: str
    profile_tag: str
    satellite_identifier: str
    sub_satellite_latitude: float
    sub_satellite_longitude: float
    topocentric_elevation: float
    topocentric_azimuth: float
    orbital_range_km: float
    doppler_shift_khz: float
    ambient_temp_c: float
    arctic_wind_chill_c: float
    dew_point_c: float
    vapor_pressure_hpa: float
    sky_grey_opacity_pct: float
    cloud_optical_depth: float
    atmospheric_moisture_rh: float
    barometric_pressure_hpa: float
    wind_speed_kmh: float
    wind_dir_deg: float
    radar_frame_utc: str
    radar_dbz_est: float
    carrier_freq_mhz: float
    wavelength_m: float
    fspl_db: float
    transistor_duty_ratio: float
    spectral_peak_hz: float
    e21_spatial_energy: float
    x3_spectral_moment: float
    bc2x_coupling_coeff: float
    bd_dynamics_peak: float
    omega_acid_complexity: float
    algo_132_em_yy_4dd: float
    forecast_24h_wc_c: float
    forecast_72h_wc_c: float
    ai_learning_summary: str
    ai_recommended_duty_shift: float


PACKET_FIELDS: tuple[str, ...] = tuple(f.name for f in fields(TelemetryPacket))
INSERT_SQL = (
    f"INSERT INTO polar_telemetry_stream ({', '.join(PACKET_FIELDS)}) "
    f"VALUES ({', '.join('?' for _ in PACKET_FIELDS)})"
)

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS polar_telemetry_stream (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    utc_timestamp TEXT NOT NULL,
    node_location TEXT NOT NULL,
    data_source_mode TEXT NOT NULL,
    antenna_pulse_state TEXT NOT NULL,
    profile_tag TEXT NOT NULL,
    satellite_identifier TEXT NOT NULL,
    sub_satellite_latitude REAL,
    sub_satellite_longitude REAL,
    topocentric_elevation REAL,
    topocentric_azimuth REAL,
    orbital_range_km REAL,
    doppler_shift_khz REAL,
    ambient_temp_c REAL,
    arctic_wind_chill_c REAL,
    dew_point_c REAL,
    vapor_pressure_hpa REAL,
    sky_grey_opacity_pct REAL,
    cloud_optical_depth REAL,
    atmospheric_moisture_rh REAL,
    barometric_pressure_hpa REAL,
    wind_speed_kmh REAL,
    wind_dir_deg REAL,
    radar_frame_utc TEXT,
    radar_dbz_est REAL,
    carrier_freq_mhz REAL,
    wavelength_m REAL,
    fspl_db REAL,
    transistor_duty_ratio REAL,
    spectral_peak_hz REAL,
    e21_spatial_energy REAL,
    x3_spectral_moment REAL,
    bc2x_coupling_coeff REAL,
    bd_dynamics_peak REAL,
    omega_acid_complexity REAL,
    algo_132_em_yy_4dd REAL,
    forecast_24h_wc_c REAL,
    forecast_72h_wc_c REAL,
    ai_learning_summary TEXT,
    ai_recommended_duty_shift REAL
);
CREATE INDEX IF NOT EXISTS idx_polar_v6_ts_node
    ON polar_telemetry_stream(utc_timestamp, node_location);
"""


@dataclass(frozen=True)
class SatelliteSnapshot:
    name: str
    sub_lat: float
    sub_lon: float
    alt_deg: float
    az_deg: float
    range_km: float
    doppler_khz: float
    fspl_db: float
    track_lons: np.ndarray
    track_lats: np.ndarray


@dataclass(frozen=True)
class ForecastBundle:
    hours: np.ndarray
    wc_median: np.ndarray
    wc_low: np.ndarray
    wc_high: np.ndarray
    grey_proj: np.ndarray
    omega_proj: np.ndarray
    live_hours: np.ndarray
    live_wc: np.ndarray


@dataclass(frozen=True)
class SkyViewBundle:
    node_name: str
    lat: float
    lon: float
    zoom: int
    basemap_kind: str
    basemap_img: QImage | None
    radar_frames: list[tuple[str, QImage]]
    status_text: str


@dataclass(frozen=True)
class CycleBundle:
    cycle: int
    packet: TelemetryPacket
    t_axis: np.ndarray
    ch_preview: np.ndarray
    gate_wave: np.ndarray
    freqs: np.ndarray
    psd_db: np.ndarray
    ch_rms: np.ndarray
    sat_snapshots: list[SatelliteSnapshot]
    forecast: ForecastBundle
    live_obs: LiveWeatherObs | None


# --- PURE MATH, PHYSICS & TILE HELPERS ---
def wind_chill_c(temp_c: float, wind_kmh: float) -> float:
    if temp_c > 10.0 or wind_kmh < 4.8:
        return temp_c
    v016 = wind_kmh**0.16
    return 13.12 + (0.6215 * temp_c) - (11.37 * v016) + (0.3965 * temp_c * v016)


def magnus_dew_point_and_vp(temp_c: float, rh_pct: float) -> tuple[float, float]:
    rh = max(1.0, min(100.0, rh_pct))
    a, b = 17.625, 243.04
    e_s = 6.1094 * math.exp((a * temp_c) / (temp_c + b))
    e_act = e_s * (rh / 100.0)
    gamma = math.log(rh / 100.0) + ((a * temp_c) / (b + temp_c))
    td = (b * gamma) / max(a - gamma, 1e-6)
    return td, e_act


def fspl_db_calc(range_km: float, freq_mhz: float) -> float:
    d = max(0.01, range_km)
    f = max(1.0, freq_mhz)
    return 20.0 * math.log10(d) + 20.0 * math.log10(f) + 32.44


def split_antimeridian(lons: np.ndarray, lats: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    if lons.size < 2:
        return lons, lats
    jumps = np.where(np.abs(np.diff(lons)) > 180.0)[0] + 1
    if jumps.size == 0:
        return lons, lats
    return np.insert(lons, jumps, np.nan), np.insert(lats, jumps, np.nan)


def latlon_to_tile_float(lat: float, lon: float, zoom: int) -> tuple[float, float]:
    lat_c = max(-85.05112878, min(85.05112878, lat))
    n = 2**zoom
    x = ((lon + 180.0) / 360.0) * n
    lat_rad = math.radians(lat_c)
    y = (1.0 - math.asinh(math.tan(lat_rad)) / math.pi) * 0.5 * n
    return x, y


def fetch_url_cached(url: str, ttl_seconds: float, timeout: float = 10.0) -> bytes:
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    digest = hashlib.sha256(url.encode("utf-8")).hexdigest()[:24]
    cache_path = CACHE_DIR / f"{digest}.bin"
    if cache_path.exists():
        age = time.time() - cache_path.stat().st_mtime
        if age <= ttl_seconds:
            return cache_path.read_bytes()

    req = urllib.request.Request(url, headers={"User-Agent": APP_USER_AGENT})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            data = resp.read()
        cache_path.write_bytes(data)
        return data
    except Exception:
        if cache_path.exists():
            return cache_path.read_bytes()
        raise


def compute_omega_and_132(
    tensor: np.ndarray,
    sfreq: float,
    alt_deg: float,
    wc_c: float,
    sky_opacity: float,
    moisture_rh: float,
    duty_ratio: float,
) -> tuple[float, float, float, float, float, float, float, np.ndarray, np.ndarray]:
    clean = np.nan_to_num(tensor, nan=0.0, posinf=0.0, neginf=0.0)
    nperseg = min(512, clean.shape[1])
    freqs, psd = signal.welch(clean[0], fs=sfreq, window="hann", nperseg=nperseg)
    psd_db = 10.0 * np.log10(np.maximum(psd, 1e-24))
    peak_hz = float(freqs[int(np.argmax(psd))])

    e21 = float(np.mean(clean * clean))
    q75, q25 = np.percentile(clean, [75, 25])
    x3 = float(q75 - q25)
    bc2x = float(np.std(clean) / (np.mean(np.abs(clean)) + 1e-12))
    bd = float(np.max(clean) - np.min(clean))
    bd_sq = bd * bd

    polar_weight = (
        1.0
        + (abs(wc_c) * 0.001)
        + (0.002 * max(0.0, alt_deg))
        + (0.25 * duty_ratio)
        + (0.0015 * sky_opacity)
    )
    omega = float(((e21 * x3 * bc2x * polar_weight) + (21.0 * bd_sq)) * 1e12)

    em = np.sqrt(np.mean(np.square(clean), axis=1))
    yy = np.mean(np.abs(np.gradient(clean, axis=1)), axis=1) * (1.0 + moisture_rh * 0.01)
    d4 = np.mean(np.abs(np.diff(clean, n=4, axis=1)), axis=1)
    raw_132 = np.mean(132.0 * (em * yy) * (4.0 * d4)) * 1e18
    algo_132 = float(raw_132 + (286.0 * (polar_weight * 1e-2)) + 91.0)

    return peak_hz, e21, x3, bc2x, bd, omega, algo_132, freqs, psd_db


def compute_long_term_forecast(
    wc_hist: list[float],
    grey_hist: list[float],
    omega_hist: list[float],
    horizon_h: int,
    ai_wc_delta_c: float,
    live_obs: LiveWeatherObs | None,
    cold_bias_c: float,
) -> ForecastBundle:
    hours = np.linspace(0.0, float(horizon_h), 73)
    if len(wc_hist) >= 6:
        y = np.asarray(wc_hist[-30:], dtype=np.float64)
        x = np.arange(y.size, dtype=np.float64)
        slope = float(np.polyfit(x, y, 1)[0])
        base_wc = float(y[-1])
        sigma = max(1.2, float(np.std(y)))
    else:
        slope = -0.05
        base_wc = wc_hist[-1] if wc_hist else -35.0
        sigma = 2.0

    damping = 1.0 - np.exp(-hours / 36.0)
    diurnal = 2.4 * np.sin((2.0 * np.pi * hours) / 24.0)
    ai_guide = ai_wc_delta_c * (1.0 - np.exp(-hours / 24.0))
    wc_med = base_wc + (slope * 8.0 * damping) + diurnal + ai_guide

    spread = sigma * np.sqrt(1.0 + (hours / 24.0)) * 0.85
    wc_low = wc_med - spread
    wc_high = wc_med + spread

    base_grey = grey_hist[-1] if grey_hist else 80.0
    grey_proj = np.clip(base_grey + 4.5 * np.cos((2.0 * np.pi * hours) / 36.0), 5.0, 99.5)

    base_om = omega_hist[-1] if omega_hist else 12.0
    omega_proj = np.maximum(0.1, base_om + (np.abs(wc_med - base_wc) * 0.08))

    if live_obs is not None and live_obs.hourly_hours.size > 0:
        mask = live_obs.hourly_hours <= horizon_h
        l_hrs = live_obs.hourly_hours[mask]
        l_wc = live_obs.hourly_wc_c[mask] + cold_bias_c
    else:
        l_hrs = np.array([], dtype=np.float64)
        l_wc = np.array([], dtype=np.float64)

    return ForecastBundle(
        hours=hours,
        wc_median=wc_med,
        wc_low=wc_low,
        wc_high=wc_high,
        grey_proj=grey_proj,
        omega_proj=omega_proj,
        live_hours=l_hrs,
        live_wc=l_wc,
    )


def estimate_mean_dbz_near_center(radar_img: QImage | None) -> float:
    """Approximates local reflectivity intensity from non-transparent center pixels."""
    if radar_img is None or radar_img.isNull():
        return 0.0
    img = radar_img.convertToFormat(QImage.Format.Format_ARGB32)
    w, h = img.width(), img.height()
    cx, cy = w // 2, h // 2
    r = max(12, min(w, h) // 10)
    vals: list[float] = []
    for y in range(max(0, cy - r), min(h, cy + r), 3):
        for x in range(max(0, cx - r), min(w, cx + r), 3):
            c = img.pixelColor(x, y)
            if c.alpha() > 25:
                # Universal Blue maps higher reflectivity from blue->cyan->yellow->red
                lum = (0.3 * c.red() + 0.59 * c.green() + 0.11 * c.blue()) / 255.0
                vals.append(10.0 + lum * 55.0)
    if not vals:
        return 0.0
    return float(np.percentile(vals, 85))


def darken_basemap(img: QImage) -> QImage:
    """Tints OSM light tiles into a polar dark radar-display backdrop."""
    argb = img.convertToFormat(QImage.Format.Format_ARGB32)
    ptr = argb.bits()
    ptr.setsize(argb.sizeInBytes())
    arr = np.frombuffer(ptr, dtype=np.uint8).reshape((argb.height(), argb.width(), 4)).copy()
    # Format_ARGB32 on little-endian stores bytes as B, G, R, A
    b = arr[:, :, 0].astype(np.float32)
    g = arr[:, :, 1].astype(np.float32)
    r = arr[:, :, 2].astype(np.float32)
    gray = 0.299 * r + 0.587 * g + 0.114 * b
    inv = 255.0 - gray
    arr[:, :, 2] = np.clip(inv * 0.14 + 6.0, 0, 255).astype(np.uint8)  # R
    arr[:, :, 1] = np.clip(inv * 0.24 + 12.0, 0, 255).astype(np.uint8)  # G
    arr[:, :, 0] = np.clip(inv * 0.34 + 20.0, 0, 255).astype(np.uint8)  # B
    arr[:, :, 3] = 255
    out = QImage(arr.data, argb.width(), argb.height(), argb.bytesPerLine(), QImage.Format.Format_ARGB32)
    return out.copy()


# --- WORKER 1: REAL GLOBAL WEATHER FEED (OPEN-METEO) ---
class WeatherFeedWorker(QThread):
    weather_ready = pyqtSignal(object)  # LiveWeatherObs
    status_msg = pyqtSignal(str)

    def __init__(self) -> None:
        super().__init__()
        self._q: queue.Queue[tuple[str, float, float, bool]] = queue.Queue(maxsize=8)
        self._stop_evt = threading.Event()
        self._cache: dict[str, tuple[float, LiveWeatherObs]] = {}

    def request_node(self, node_name: str, lat: float, lon: float, force: bool = False) -> None:
        try:
            self._q.put_nowait((node_name, lat, lon, force))
        except queue.Full:
            try:
                self._q.get_nowait()
                self._q.put_nowait((node_name, lat, lon, force))
            except queue.Empty:
                pass

    def stop(self) -> None:
        self._stop_evt.set()
        self.wait(3000)

    def run(self) -> None:
        while not self._stop_evt.is_set():
            try:
                node_name, lat, lon, force = self._q.get(timeout=0.3)
            except queue.Empty:
                continue

            now = time.monotonic()
            cached = self._cache.get(node_name)
            if cached and not force and (now - cached[0]) < 180.0:
                self.weather_ready.emit(cached[1])
                continue

            url = (
                f"{OPEN_METEO_URL}?latitude={lat:.4f}&longitude={lon:.4f}"
                "&current=temperature_2m,relative_humidity_2m,dew_point_2m,"
                "apparent_temperature,pressure_msl,cloud_cover,wind_speed_10m,"
                "wind_direction_10m,precipitation,snowfall,weather_code"
                "&hourly=temperature_2m,relative_humidity_2m,cloud_cover,"
                "wind_speed_10m,precipitation"
                "&forecast_days=7&timezone=UTC"
            )
            try:
                raw = fetch_url_cached(url, ttl_seconds=0 if force else 180.0, timeout=10.0)
                data = json.loads(raw.decode("utf-8"))
                cur = data.get("current", {})
                hr = data.get("hourly", {})
                temps = hr.get("temperature_2m", []) or []
                winds = hr.get("wind_speed_10m", []) or []
                clouds = hr.get("cloud_cover", []) or []
                n = min(len(temps), len(winds), len(clouds))
                if n > 0:
                    h_hours = np.arange(n, dtype=np.float64)
                    h_wc = np.array(
                        [wind_chill_c(float(temps[i]), float(winds[i])) for i in range(n)],
                        dtype=np.float64,
                    )
                    h_cl = np.array([float(clouds[i]) for i in range(n)], dtype=np.float64)
                else:
                    h_hours = np.array([], dtype=np.float64)
                    h_wc = np.array([], dtype=np.float64)
                    h_cl = np.array([], dtype=np.float64)

                obs = LiveWeatherObs(
                    node_name=node_name,
                    lat=lat,
                    lon=lon,
                    fetched_utc=str(cur.get("time", datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%MZ"))),
                    temp_c=float(cur.get("temperature_2m", -15.0)),
                    apparent_c=float(cur.get("apparent_temperature", -20.0)),
                    dew_point_c=float(cur.get("dew_point_2m", -18.0)),
                    rh_pct=float(cur.get("relative_humidity_2m", 75.0)),
                    pressure_msl_hpa=float(cur.get("pressure_msl", 1013.2)),
                    cloud_cover_pct=float(cur.get("cloud_cover", 50.0)),
                    wind_speed_kmh=float(cur.get("wind_speed_10m", 15.0)),
                    wind_dir_deg=float(cur.get("wind_direction_10m", 0.0)),
                    precip_mm=float(cur.get("precipitation", 0.0)),
                    snowfall_cm=float(cur.get("snowfall", 0.0)),
                    weather_code=int(cur.get("weather_code", 0)),
                    hourly_hours=h_hours,
                    hourly_wc_c=h_wc,
                    hourly_cloud_pct=h_cl,
                )
                self._cache[node_name] = (now, obs)
                self.weather_ready.emit(obs)
                self.status_msg.emit(f"Open-Meteo live obs updated: {node_name} ({obs.temp_c:.1f}C)")
            except Exception as exc:
                self.status_msg.emit(f"Open-Meteo fetch failed ({node_name}): {type(exc).__name__}")


# --- WORKER 2: REAL DOPPLER RADAR SKYVIEW FETCHER (RAINVIEWER + NASA GIBS / OSM) ---
class DopplerSkyViewWorker(QThread):
    skyview_ready = pyqtSignal(object)  # SkyViewBundle
    status_msg = pyqtSignal(str)

    def __init__(self) -> None:
        super().__init__()
        self._q: queue.Queue[tuple[str, float, float, int, str, bool]] = queue.Queue(maxsize=4)
        self._stop_evt = threading.Event()
        self._manifest_cache: tuple[float, dict] | None = None

    def request_view(
        self, node_name: str, lat: float, lon: float, zoom: int, basemap_kind: str, force: bool = False
    ) -> None:
        z = max(2, min(RAINVIEWER_MAX_ZOOM, int(zoom)))
        while True:
            try:
                self._q.put_nowait((node_name, lat, lon, z, basemap_kind, force))
                break
            except queue.Full:
                try:
                    self._q.get_nowait()
                except queue.Empty:
                    pass

    def stop(self) -> None:
        self._stop_evt.set()
        self.wait(3000)

    def _stitch_3x3_cropped(
        self, lat: float, lon: float, zoom: int, tile_fetcher, tile_size: int = 256, out_size: int = 512
    ) -> QImage:
        fx, fy = latlon_to_tile_float(lat, lon, zoom)
        cx_tile = int(math.floor(fx))
        cy_tile = int(math.floor(fy))
        sub_px = (fx - cx_tile) * tile_size
        sub_py = (fy - cy_tile) * tile_size
        n = 2**zoom

        canvas = QImage(tile_size * 3, tile_size * 3, QImage.Format.Format_ARGB32)
        canvas.fill(Qt.GlobalColor.transparent)
        painter = QPainter(canvas)
        for dy in (-1, 0, 1):
            ty = cy_tile + dy
            if ty < 0 or ty >= n:
                continue
            for dx in (-1, 0, 1):
                tx = (cx_tile + dx) % n
                tile_img = tile_fetcher(zoom, tx, ty)
                if tile_img is not None and not tile_img.isNull():
                    if tile_img.width() != tile_size or tile_img.height() != tile_size:
                        tile_img = tile_img.scaled(
                            tile_size,
                            tile_size,
                            Qt.AspectRatioMode.IgnoreAspectRatio,
                            Qt.TransformationMode.SmoothTransformation,
                        )
                    painter.drawImage((dx + 1) * tile_size, (dy + 1) * tile_size, tile_img)
        painter.end()

        crop_x = int(round(tile_size + sub_px - out_size * 0.5))
        crop_y = int(round(tile_size + sub_py - out_size * 0.5))
        crop_x = max(0, min(canvas.width() - out_size, crop_x))
        crop_y = max(0, min(canvas.height() - out_size, crop_y))
        return canvas.copy(crop_x, crop_y, out_size, out_size)

    def _load_qimage_url(self, url: str, ttl_seconds: float) -> QImage | None:
        try:
            raw = fetch_url_cached(url, ttl_seconds=ttl_seconds, timeout=9.0)
            img = QImage()
            if img.loadFromData(raw):
                return img
        except Exception:
            return None
        return None

    def _get_rainviewer_manifest(self, force: bool) -> dict | None:
        now = time.monotonic()
        if not force and self._manifest_cache and (now - self._manifest_cache[0]) < 300.0:
            return self._manifest_cache[1]
        try:
            raw = fetch_url_cached(RAINVIEWER_MANIFEST_URL, ttl_seconds=0 if force else 300.0, timeout=10.0)
            manifest = json.loads(raw.decode("utf-8"))
            self._manifest_cache = (now, manifest)
            return manifest
        except Exception:
            return self._manifest_cache[1] if self._manifest_cache else None

    def run(self) -> None:
        while not self._stop_evt.is_set():
            try:
                node_name, lat, lon, zoom, basemap_kind, force = self._q.get(timeout=0.3)
            except queue.Empty:
                continue

            self.status_msg.emit(f"Fetching SkyView basemap ({basemap_kind}) & Doppler radar z={zoom}...")

            basemap_img: QImage | None = None
            base_note = "Grid"
            if basemap_kind == "NASA_GIBS":
                def fetch_gibs(z: int, tx: int, ty: int) -> QImage | None:
                    url = NASA_GIBS_BLUEMARBLE_TMPL.format(z=z, y=ty, x=tx)
                    return self._load_qimage_url(url, ttl_seconds=30 * 86400)
                stitched = self._stitch_3x3_cropped(lat, lon, zoom, fetch_gibs)
                # Verify image isn't completely transparent
                basemap_img = stitched
                base_note = "NASA GIBS"
            elif basemap_kind == "OSM_DARK":
                def fetch_osm(z: int, tx: int, ty: int) -> QImage | None:
                    url = OSM_TILE_TMPL.format(z=z, x=tx, y=ty)
                    raw_tile = self._load_qimage_url(url, ttl_seconds=7 * 86400)
                    return darken_basemap(raw_tile) if raw_tile is not None else None
                basemap_img = self._stitch_3x3_cropped(lat, lon, zoom, fetch_osm)
                base_note = "OSM Dark"

            radar_frames: list[tuple[str, QImage]] = []
            radar_note = "Radar offline"
            manifest = self._get_rainviewer_manifest(force)
            if manifest and isinstance(manifest.get("radar"), dict):
                host = str(manifest.get("host", "https://tilecache.rainviewer.com")).rstrip("/")
                past = manifest["radar"].get("past", []) or []
                # Take up to last 6 frames (past ~50-60 min) to keep startup snappy & polite on rate limit
                selected = past[-6:]
                for frame in selected:
                    if self._stop_evt.is_set():
                        break
                    ts_epoch = int(frame.get("time", 0))
                    path = str(frame.get("path", "")).strip()
                    if not path:
                        continue
                    ts_str = datetime.fromtimestamp(ts_epoch, tz=timezone.utc).strftime("%H:%MZ")

                    def fetch_rv(z: int, tx: int, ty: int, p: str = path) -> QImage | None:
                        url = (
                            f"{host}{p}/256/{z}/{tx}/{ty}/"
                            f"{RAINVIEWER_COLOR_UNIVERSAL_BLUE}/{RAINVIEWER_OPTIONS}.png"
                        )
                        return self._load_qimage_url(url, ttl_seconds=600.0)

                    frame_img = self._stitch_3x3_cropped(lat, lon, zoom, fetch_rv)
                    radar_frames.append((ts_str, frame_img))
                if radar_frames:
                    radar_note = f"{len(radar_frames)} live frames ({radar_frames[0][0]}–{radar_frames[-1][0]})"
                else:
                    radar_note = "No frames returned"

            status = f"{base_note} | RainViewer: {radar_note}"
            self.skyview_ready.emit(
                SkyViewBundle(
                    node_name=node_name,
                    lat=lat,
                    lon=lon,
                    zoom=zoom,
                    basemap_kind=basemap_kind,
                    basemap_img=basemap_img,
                    radar_frames=radar_frames,
                    status_text=status,
                )
            )
            self.status_msg.emit(f"SkyView updated for {node_name}: {status}")


# --- WORKER 3: ASYNC PERSISTENCE & TELEMETRY BUS ---
class PersistenceWorker(QThread):
    status_msg = pyqtSignal(str)

    def __init__(self, db_path: str, log_path: str, jsonl_path: str, udp_host: str, udp_port: int) -> None:
        super().__init__()
        self.db_path = db_path
        self.log_path = log_path
        self.jsonl_path = jsonl_path
        self.udp_target = (udp_host, udp_port)
        self._q: queue.Queue[tuple[str, object]] = queue.Queue(maxsize=256)
        self._stop_evt = threading.Event()
        self.rows_written = 0

    def enqueue_packet(self, packet: TelemetryPacket, send_udp: bool) -> None:
        try:
            self._q.put_nowait(("packet", (packet, send_udp)))
        except queue.Full:
            pass

    def request_flush(self) -> None:
        try:
            self._q.put_nowait(("flush", None))
        except queue.Full:
            pass

    def stop(self) -> None:
        self._stop_evt.set()
        try:
            self._q.put_nowait(("stop", None))
        except queue.Full:
            pass
        self.wait(3000)

    def run(self) -> None:
        conn = sqlite3.connect(self.db_path)
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.executescript(SCHEMA_SQL)
        conn.commit()
        cursor = conn.cursor()

        jsonl_fh = Path(self.jsonl_path).open("a", encoding="utf-8")

        logger = logging.getLogger("PolarOmegaV6")
        logger.setLevel(logging.INFO)
        logger.handlers.clear()
        handler = RotatingFileHandler(self.log_path, maxBytes=5 * 1024 * 1024, backupCount=3, encoding="utf-8")
        handler.setFormatter(logging.Formatter("%(asctime)s | %(levelname)s | %(message)s"))
        logger.addHandler(handler)

        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        pending: list[tuple] = []

        def flush_db() -> None:
            if pending:
                cursor.executemany(INSERT_SQL, pending)
                conn.commit()
                self.rows_written += len(pending)
                pending.clear()
                self.status_msg.emit(f"DB flushed ({self.rows_written} rows total)")

        try:
            while not self._stop_evt.is_set() or not self._q.empty():
                try:
                    kind, payload = self._q.get(timeout=0.25)
                except queue.Empty:
                    continue

                if kind == "stop":
                    break
                if kind == "flush":
                    flush_db()
                    continue

                packet, send_udp = payload  # type: ignore[misc]
                pending.append(astuple(packet))
                if len(pending) >= BATCH_SIZE:
                    flush_db()

                raw_json = json.dumps({f: getattr(packet, f) for f in PACKET_FIELDS}, separators=(",", ":"))
                jsonl_fh.write(raw_json + "\n")
                jsonl_fh.flush()

                if send_udp:
                    try:
                        sock.sendto(raw_json.encode("utf-8"), self.udp_target)
                    except OSError:
                        pass

                logger.info(
                    "src=%s node=%s sat=%s wc=%.1fC dbz=%.1f grey=%.1f%% duty=%.3f ai=%s",
                    packet.data_source_mode,
                    packet.node_location,
                    packet.satellite_identifier,
                    packet.arctic_wind_chill_c,
                    packet.radar_dbz_est,
                    packet.sky_grey_opacity_pct,
                    packet.transistor_duty_ratio,
                    packet.ai_learning_summary,
                )
        finally:
            flush_db()
            conn.close()
            jsonl_fh.close()
            sock.close()
            handler.close()


# --- WORKER 4: HOT-CONFIGURABLE GOOGLE GENAI ANALYST ---
class AIAnalystWorker(QThread):
    advice_ready = pyqtSignal(str, float, float, str)
    auth_status = pyqtSignal(bool, str)

    def __init__(self, model_name: str, initial_key: str = "") -> None:
        super().__init__()
        self._lock = threading.Lock()
        self.model_name = model_name
        self._client = None
        self._q: queue.Queue[tuple[str, list[dict[str, float]], int, bool]] = queue.Queue(maxsize=1)
        self._stop_evt = threading.Event()

        key = initial_key.strip() or os.getenv("GEMINI_API_KEY") or os.getenv("GOOGLE_API_KEY") or ""
        if key:
            self.configure_client_async(key, model_name, verify=False)

    @property
    def is_live(self) -> bool:
        with self._lock:
            return self._client is not None

    def configure_client_async(self, api_key: str, model_name: str, verify: bool = True) -> None:
        threading.Thread(
            target=self._configure_impl, args=(api_key, model_name, verify), daemon=True
        ).start()

    def _configure_impl(self, api_key: str, model_name: str, verify: bool) -> None:
        clean_key = api_key.strip()
        clean_model = model_name.strip() or DEFAULT_GEMINI_MODEL
        if not GENAI_AVAILABLE:
            with self._lock:
                self._client = None
            self.auth_status.emit(False, "google-genai / pydantic not installed")
            return

        if not clean_key:
            with self._lock:
                self._client = None
                self.model_name = clean_model
            self.auth_status.emit(False, "No API key — local heuristic active")
            return

        try:
            new_client = genai.Client(api_key=clean_key)
            if verify:
                new_client.interactions.create(
                    model=clean_model,
                    input="Reply OK",
                    generation_config={"max_output_tokens": 8},
                )
            with self._lock:
                self._client = new_client
                self.model_name = clean_model
            self.auth_status.emit(True, f"Connected ({clean_model})")
        except Exception as exc:
            self.auth_status.emit(False, f"Auth/Model error: {type(exc).__name__}")

    def submit_window(self, node_name: str, window: list[dict[str, float]], horizon_h: int, use_cloud: bool) -> None:
        while True:
            try:
                self._q.put_nowait((node_name, window, horizon_h, use_cloud))
                break
            except queue.Full:
                try:
                    self._q.get_nowait()
                except queue.Empty:
                    pass

    def stop(self) -> None:
        self._stop_evt.set()
        self.wait(3000)

    def _local_heuristic(self, window: list[dict[str, float]], reason: str) -> tuple[str, float, float, str]:
        avg_wc = float(np.mean([h["wind_chill_c"] for h in window]))
        avg_op = float(np.mean([h["sky_opacity_pct"] for h in window]))
        avg_132 = float(np.mean([h["algo_132"] for h in window]))
        shift = float(np.clip(((avg_op - 80.0) * 0.002) - ((avg_wc + 40.0) * 0.001), -0.10, 0.10))
        wc_delta = float(np.clip(-0.08 * (avg_op - 70.0), -8.0, 4.0))
        summary = f"{reason} | WC={avg_wc:.1f}C Grey={avg_op:.1f}% 132={avg_132:.2f}"
        return summary, round(shift, 4), round(wc_delta, 2), "LOCAL"

    def run(self) -> None:
        while not self._stop_evt.is_set():
            try:
                node_name, window, horizon_h, use_cloud = self._q.get(timeout=0.25)
            except queue.Empty:
                continue

            if not window:
                continue

            with self._lock:
                client = self._client
                model = self.model_name

            if not use_cloud or client is None:
                reason = "Heuristic" if client is None else "AI paused"
                self.advice_ready.emit(*self._local_heuristic(window, reason))
                continue

            prompt = (
                "You are a polar telemetry & long-term cold-horizon forecast analyst. "
                f"Active node: {node_name}. Forecast horizon: {horizon_h}h. "
                f"Rolling window JSON: {json.dumps(window)}. "
                "Provide a concise summary (under 18 words), duty_shift in [-0.10, 0.10], "
                "forecast_trend (COOLING/STABLE/WARMING), and projected_24h_wc_delta_c in [-12, 8]."
            )
            try:
                interaction = client.interactions.create(
                    model=model,
                    input=prompt,
                    response_format={
                        "type": "text",
                        "mime_type": "application/json",
                        "schema": TelemetryAdvice.model_json_schema(),
                    },
                )
                parsed = TelemetryAdvice.model_validate_json(interaction.output_text)
                summary = f"[{parsed.forecast_trend}] {parsed.summary.strip()[:140]}"
                shift = float(np.clip(parsed.duty_shift, -0.10, 0.10))
                wc_delta = float(np.clip(parsed.projected_24h_wc_delta_c, -12.0, 8.0))
                self.advice_ready.emit(summary, round(shift, 4), round(wc_delta, 2), f"LIVE:{model}")
            except Exception as exc:
                self.advice_ready.emit(*self._local_heuristic(window, f"Fallback({type(exc).__name__})"))


# --- WORKER 5: REAL-TIME COLD-AS-ICE EMITTER & DSP ENGINE ---
class SimulationEngine(QThread):
    cycle_ready = pyqtSignal(object)  # CycleBundle
    log_event = pyqtSignal(str)

    def __init__(
        self,
        initial_controls: EmitterControls,
        ai_worker: AIAnalystWorker,
        persister: PersistenceWorker,
    ) -> None:
        super().__init__()
        self._lock = threading.Lock()
        self._controls = initial_controls
        self._ai_worker = ai_worker
        self._persister = persister

        self._stop_evt = threading.Event()
        self._paused = False
        self._wake_evt = threading.Event()
        self._rng = np.random.default_rng()

        self._ai_history: deque[dict[str, float]] = deque(maxlen=16)
        self._wc_hist: list[float] = []
        self._grey_hist: list[float] = []
        self._omega_hist: list[float] = []
        self._live_weather_map: dict[str, LiveWeatherObs] = {}
        self._radar_frame_utc = "N/A"
        self._radar_dbz_est = 0.0

        self._ai_summary = "AI analyst ready — enter API key or run local heuristic."
        self._ai_shift = 0.0
        self._ai_wc_delta_c = -1.2
        self._prev_duty = 0.50

        self._ts = load.timescale(builtin=True)
        self._satellites: list[EarthSatellite] = [
            EarthSatellite(l1, l2, name, self._ts) for name, l1, l2 in DEFAULT_TLES
        ]

        self._n_times = int(SFREQ * CHUNK_DURATION_S)
        self._t_vec = np.linspace(0.0, CHUNK_DURATION_S, self._n_times, endpoint=False)
        self._filter_cfg: tuple[float, float] = (0.0, 0.0)
        self._sos: np.ndarray | None = None
        self._zi: np.ndarray | None = None
        self._rebuild_filter(initial_controls.filter_low_hz, initial_controls.filter_high_hz)

        self._node_keys = list(GLOBAL_NODES.keys())
        self._cycle = 0
        self._track_cache_cycle = -999
        self._track_cache_node = ""
        self._cached_tracks: dict[str, tuple[np.ndarray, np.ndarray]] = {}

    def update_controls(self, controls: EmitterControls) -> None:
        with self._lock:
            self._controls = controls

    def set_live_weather(self, obs: LiveWeatherObs) -> None:
        with self._lock:
            self._live_weather_map[obs.node_name] = obs

    def set_radar_meta(self, frame_utc: str, dbz_est: float) -> None:
        with self._lock:
            self._radar_frame_utc = frame_utc
            self._radar_dbz_est = dbz_est

    def register_custom_node(self, node_name: str, lat: float, lon: float) -> None:
        GLOBAL_NODES[node_name] = (lat, lon)
        with self._lock:
            if node_name not in self._node_keys:
                self._node_keys.append(node_name)

    def set_paused(self, paused: bool) -> None:
        with self._lock:
            self._paused = paused
        self._wake_evt.set()

    def set_ai_result(self, summary: str, duty_shift: float, wc_delta_c: float) -> None:
        with self._lock:
            self._ai_summary = summary
            self._ai_shift = duty_shift
            self._ai_wc_delta_c = wc_delta_c

    def trigger_ai_now(self) -> None:
        with self._lock:
            node = self._controls.node_name
            horizon = self._controls.forecast_horizon_h
            ai_on = self._controls.ai_enabled
            window = list(self._ai_history)
        if window:
            self._ai_worker.submit_window(node, window, horizon, ai_on)
            self.log_event.emit("Manual AI forecast evaluation queued.")

    def replace_satellites(self, tle_triplets: list[tuple[str, str, str]]) -> list[str]:
        sats = [EarthSatellite(l1, l2, name, self._ts) for name, l1, l2 in tle_triplets]
        with self._lock:
            self._satellites = sats
            self._track_cache_cycle = -999
        names = [s.name for s in sats]
        self.log_event.emit(f"Loaded {len(sats)} TLE satellite(s): {', '.join(names)}")
        return names

    def get_satellite_names(self) -> list[str]:
        with self._lock:
            return [s.name for s in self._satellites]

    def stop(self) -> None:
        self._stop_evt.set()
        self._wake_evt.set()
        self.wait(3000)

    def _rebuild_filter(self, low_hz: float, high_hz: float) -> None:
        nyq = SFREQ * 0.5
        lo = max(0.2, min(low_hz, nyq - 2.0))
        hi = max(lo + 1.0, min(high_hz, nyq - 0.5))
        sos = signal.butter(4, [lo, hi], btype="bandpass", fs=SFREQ, output="sos")
        self._sos = sos
        self._zi = np.zeros((sos.shape[0], N_CHANNELS, 2), dtype=np.float64)
        self._filter_cfg = (low_hz, high_hz)

    def _compute_sat_snapshots(
        self,
        sats: list[EarthSatellite],
        lat: float,
        lon: float,
        dt_utc: datetime,
        node_key: str,
        carrier_mhz: float,
    ) -> list[SatelliteSnapshot]:
        t = self._ts.from_datetime(dt_utc)
        observer = wgs84.latlon(lat, lon)

        if self._track_cache_node != node_key or (self._cycle - self._track_cache_cycle) >= 12:
            future_dts = [dt_utc + timedelta(minutes=m) for m in range(0, 96, 3)]
            t_arr = self._ts.from_datetimes(future_dts)
            new_cache: dict[str, tuple[np.ndarray, np.ndarray]] = {}
            for sat in sats:
                sub = wgs84.subpoint_of(sat.at(t_arr))
                new_cache[sat.name] = split_antimeridian(
                    np.asarray(sub.longitude.degrees, dtype=np.float64),
                    np.asarray(sub.latitude.degrees, dtype=np.float64),
                )
            self._cached_tracks = new_cache
            self._track_cache_cycle = self._cycle
            self._track_cache_node = node_key

        snapshots: list[SatelliteSnapshot] = []
        for sat in sats:
            topo = (sat - observer).at(t)
            alt, az, dist = topo.altaz()
            sp = wgs84.subpoint_of(sat.at(t))
            pos = topo.xyz.km
            vel = topo.velocity.km_per_s
            range_rate = float(np.dot(pos, vel) / (np.linalg.norm(pos) + 1e-12))
            doppler_khz = -(range_rate * 1000.0 / SPEED_OF_LIGHT_M_S) * carrier_mhz * 1000.0
            range_km = float(dist.km)
            tlons, tlats = self._cached_tracks.get(sat.name, (np.array([]), np.array([])))
            snapshots.append(
                SatelliteSnapshot(
                    name=sat.name,
                    sub_lat=float(sp.latitude.degrees),
                    sub_lon=float(sp.longitude.degrees),
                    alt_deg=float(alt.degrees),
                    az_deg=float(az.degrees),
                    range_km=range_km,
                    doppler_khz=doppler_khz,
                    fspl_db=fspl_db_calc(range_km, carrier_mhz),
                    track_lons=tlons,
                    track_lats=tlats,
                )
            )
        return snapshots

    def run(self) -> None:
        while not self._stop_evt.is_set():
            cycle_start = time.monotonic()
            with self._lock:
                paused = self._paused
                ctrl = self._controls
                sats = list(self._satellites)
                ai_summary = self._ai_summary
                ai_shift = self._ai_shift
                ai_wc_delta = self._ai_wc_delta_c
                live_map = dict(self._live_weather_map)
                radar_ts = self._radar_frame_utc
                radar_dbz = self._radar_dbz_est

            if paused:
                self._wake_evt.wait(0.15)
                self._wake_evt.clear()
                continue

            self._cycle += 1
            dt_utc = datetime.now(tz=timezone.utc)
            node_name = (
                self._node_keys[self._cycle % len(self._node_keys)]
                if ctrl.auto_cycle_nodes
                else ctrl.node_name
            )
            lat, lon = GLOBAL_NODES.get(node_name, (68.3607, -133.5238))
            carrier_mhz = 137.5 + ctrl.carrier_offset_mhz

            snapshots = self._compute_sat_snapshots(sats, lat, lon, dt_utc, node_name, carrier_mhz)
            if ctrl.satellite_mode == "AUTO_MAX_EL":
                active_sat = max(snapshots, key=lambda s: s.alt_deg)
            else:
                active_sat = next((s for s in snapshots if s.name == ctrl.satellite_mode), snapshots[0])

            if ctrl.pulse_mode == "AUTO":
                pulse_state = ANTENNA_PULSE_SEQ[(self._cycle - 1) % len(ANTENNA_PULSE_SEQ)]
            else:
                pulse_state = ctrl.pulse_mode

            profile_tag = PROFILE_TAGS[(self._cycle - 1) % len(PROFILE_TAGS)]
            live_obs = live_map.get(node_name) if ctrl.use_live_weather else None

            if live_obs is not None:
                data_mode = "LIVE_OM+BIAS"
                base_temp = live_obs.temp_c
                base_wind = live_obs.wind_speed_kmh
                wind_dir = live_obs.wind_dir_deg
                base_rh = live_obs.rh_pct
                base_cloud = live_obs.cloud_cover_pct
                base_press = live_obs.pressure_msl_hpa
            else:
                data_mode = "SYNTHETIC"
                lat_factor = abs(lat) / 90.0
                diurnal_t = 3.2 * math.sin(2.0 * math.pi * (dt_utc.hour + dt_utc.minute / 60.0) / 24.0)
                base_temp = (-38.0 * lat_factor) + 8.0 + diurnal_t + self._rng.normal(0.0, 0.35)
                base_wind = max(0.0, ctrl.wind_speed_kmh + self._rng.normal(0.0, 1.5))
                wind_dir = (self._cycle * 4.5 + abs(lon)) % 360.0
                base_rh = 72.0 + 18.0 * lat_factor + self._rng.normal(0.0, 1.2)
                base_cloud = 62.0 + 24.0 * math.sin(self._cycle * 0.09)
                base_press = 1009.0 + 9.0 * math.cos(self._cycle * 0.05)

            ambient_temp = base_temp + ctrl.temp_offset_c + ctrl.cold_emitter_bias_c
            eff_wind = max(0.0, base_wind + (0.0 if live_obs is None else 0.0))
            if live_obs is None:
                eff_wind = max(0.0, ctrl.wind_speed_kmh + self._rng.normal(0.0, 1.2))
            else:
                eff_wind = max(0.0, live_obs.wind_speed_kmh)
            wc_val = wind_chill_c(ambient_temp, eff_wind)
            rh_val = float(np.clip(base_rh + ctrl.moisture_bias_pct, 5.0, 100.0))
            dew_pt, vp_hpa = magnus_dew_point_and_vp(ambient_temp, rh_val)
            sky_opacity = float(np.clip(base_cloud + ctrl.grey_opacity_bias_pct, 2.0, 99.8))
            cloud_od = float(max(0.05, -math.log(max(1.0 - sky_opacity / 100.0, 0.01)) * 0.45))
            pressure_hpa = base_press + ctrl.pressure_anomaly_hpa
            wavelength_m = SPEED_OF_LIGHT_M_S / (carrier_mhz * 1e6)

            if ctrl.manual_duty_override:
                target_duty = ctrl.manual_duty_ratio
            else:
                auto_duty = 0.50 + 0.14 * ((sky_opacity - 50.0) / 50.0) + ai_shift
                target_duty = float(np.clip(auto_duty, 0.10, 0.90))
            delta_d = float(np.clip(target_duty - self._prev_duty, -ctrl.max_duty_slew, ctrl.max_duty_slew))
            duty_ratio = float(np.clip(self._prev_duty + delta_d, 0.05, 0.95))
            self._prev_duty = duty_ratio

            # Synthesize 21-channel Cold-As-Ice Emitter RF/acoustic sensor tensor
            t = self._t_vec
            gate_wave = (signal.square(2.0 * np.pi * ctrl.gate_freq_hz * t, duty=duty_ratio) + 1.0) * 0.5
            ch_idx = np.arange(N_CHANNELS, dtype=np.float64)[:, None]
            phases = ch_idx * 0.31 + (self._cycle * 0.17)
            pulse_gain = 1.18 if pulse_state == "IN" else 0.90
            cold_amp = 1.0 + max(0.0, -wc_val) * 0.015
            radar_mod = 1.0 + (radar_dbz / 120.0)
            sig = (
                ctrl.polar_gain
                * pulse_gain
                * cold_amp
                * radar_mod
                * (
                    0.55 * np.sin(2.0 * np.pi * ctrl.harmonic_freq_hz * t[None, :] + phases)
                    + 0.25 * np.sin(2.0 * np.pi * (ctrl.harmonic_freq_hz * 2.15) * t[None, :] - phases * 0.5)
                    + 0.20 * (gate_wave[None, :] - 0.5)
                )
            )
            noise_scale = 0.09 + (sky_opacity / 100.0) * 0.08
            raw_tensor = (sig + self._rng.normal(0.0, noise_scale, size=sig.shape)) * 1e-3

            if ctrl.filter_enabled:
                if (ctrl.filter_low_hz, ctrl.filter_high_hz) != self._filter_cfg:
                    self._rebuild_filter(ctrl.filter_low_hz, ctrl.filter_high_hz)
                proc_tensor, self._zi = signal.sosfilt(self._sos, raw_tensor, axis=1, zi=self._zi)
            else:
                proc_tensor = raw_tensor

            peak_hz, e21, x3, bc2x, bd, omega, algo_132, freqs, psd_db = compute_omega_and_132(
                proc_tensor, SFREQ, active_sat.alt_deg, wc_val, sky_opacity, rh_val, duty_ratio
            )

            self._wc_hist.append(wc_val)
            self._grey_hist.append(sky_opacity)
            self._omega_hist.append(omega)
            if len(self._wc_hist) > HISTORY_LEN:
                self._wc_hist = self._wc_hist[-HISTORY_LEN:]
                self._grey_hist = self._grey_hist[-HISTORY_LEN:]
                self._omega_hist = self._omega_hist[-HISTORY_LEN:]

            forecast = compute_long_term_forecast(
                self._wc_hist,
                self._grey_hist,
                self._omega_hist,
                ctrl.forecast_horizon_h,
                ai_wc_delta,
                live_obs,
                ctrl.cold_emitter_bias_c,
            )
            idx_24 = int(np.argmin(np.abs(forecast.hours - 24.0)))
            idx_72 = int(np.argmin(np.abs(forecast.hours - 72.0)))
            fc24 = float(forecast.wc_median[idx_24])
            fc72 = float(forecast.wc_median[idx_72])

            self._ai_history.append(
                {
                    "wind_chill_c": round(wc_val, 2),
                    "sky_opacity_pct": round(sky_opacity, 2),
                    "rh_pct": round(rh_val, 2),
                    "radar_dbz": round(radar_dbz, 1),
                    "omega": round(omega, 2),
                    "algo_132": round(algo_132, 2),
                    "duty": round(duty_ratio, 3),
                }
            )
            if ctrl.ai_enabled and self._cycle % max(1, ctrl.ai_interval) == 0:
                self._ai_worker.submit_window(
                    node_name, list(self._ai_history), ctrl.forecast_horizon_h, True
                )

            packet = TelemetryPacket(
                utc_timestamp=dt_utc.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
                node_location=node_name,
                data_source_mode=data_mode,
                antenna_pulse_state=pulse_state,
                profile_tag=profile_tag,
                satellite_identifier=active_sat.name,
                sub_satellite_latitude=round(active_sat.sub_lat, 4),
                sub_satellite_longitude=round(active_sat.sub_lon, 4),
                topocentric_elevation=round(active_sat.alt_deg, 2),
                topocentric_azimuth=round(active_sat.az_deg, 2),
                orbital_range_km=round(active_sat.range_km, 2),
                doppler_shift_khz=round(active_sat.doppler_khz, 3),
                ambient_temp_c=round(ambient_temp, 2),
                arctic_wind_chill_c=round(wc_val, 2),
                dew_point_c=round(dew_pt, 2),
                vapor_pressure_hpa=round(vp_hpa, 3),
                sky_grey_opacity_pct=round(sky_opacity, 2),
                cloud_optical_depth=round(cloud_od, 3),
                atmospheric_moisture_rh=round(rh_val, 2),
                barometric_pressure_hpa=round(pressure_hpa, 2),
                wind_speed_kmh=round(eff_wind, 2),
                wind_dir_deg=round(wind_dir, 1),
                radar_frame_utc=radar_ts,
                radar_dbz_est=round(radar_dbz, 1),
                carrier_freq_mhz=round(carrier_mhz, 4),
                wavelength_m=round(wavelength_m, 4),
                fspl_db=round(active_sat.fspl_db, 2),
                transistor_duty_ratio=round(duty_ratio, 4),
                spectral_peak_hz=round(peak_hz, 2),
                e21_spatial_energy=float(f"{e21:.4e}"),
                x3_spectral_moment=float(f"{x3:.4e}"),
                bc2x_coupling_coeff=round(bc2x, 4),
                bd_dynamics_peak=float(f"{bd:.4e}"),
                omega_acid_complexity=round(omega, 3),
                algo_132_em_yy_4dd=round(algo_132, 3),
                forecast_24h_wc_c=round(fc24, 2),
                forecast_72h_wc_c=round(fc72, 2),
                ai_learning_summary=ai_summary,
                ai_recommended_duty_shift=round(ai_shift, 4),
            )

            if ctrl.recording_enabled:
                self._persister.enqueue_packet(packet, ctrl.udp_enabled)

            ch_rms = np.sqrt(np.mean(np.square(proc_tensor), axis=1)) * 1e3
            ch_preview = proc_tensor[:3, :300] * 1e3
            self.cycle_ready.emit(
                CycleBundle(
                    cycle=self._cycle,
                    packet=packet,
                    t_axis=t[:300],
                    ch_preview=ch_preview,
                    gate_wave=gate_wave[:300],
                    freqs=freqs,
                    psd_db=psd_db,
                    ch_rms=ch_rms,
                    sat_snapshots=snapshots,
                    forecast=forecast,
                    live_obs=live_obs,
                )
            )

            elapsed_ms = (time.monotonic() - cycle_start) * 1000.0
            sleep_s = max(0.05, (ctrl.cadence_ms - elapsed_ms) / 1000.0)
            self._wake_evt.wait(sleep_s)
            self._wake_evt.clear()


# --- CUSTOM WIDGET: COMPOSITED DOPPLER SKYVIEW CANVAS ---
class SkyViewCanvas(QWidget):
    def __init__(self, parent: QWidget | None = None) -> None:
        super().__init__(parent)
        self.setMinimumSize(520, 520)
        self._bundle: SkyViewBundle | None = None
        self._frame_idx = 0
        self._radar_opacity = 0.80
        self._show_ppi = True
        self._show_emitter_plume = True
        self._show_sats = True
        self._sweep_deg = 0.0
        self._wind_dir_deg = 270.0
        self._wind_spd_kmh = 28.0
        self._cloud_pct = 65.0
        self._cold_bias_c = -6.0
        self._wc_c = -25.0
        self._sat_snaps: list[SatelliteSnapshot] = []
        self._node_label = "ARCTIC_INUVIK_POLAR"

        self._sweep_timer = QTimer(self)
        self._sweep_timer.timeout.connect(self._advance_sweep)
        self._sweep_timer.start(80)

    def _advance_sweep(self) -> None:
        if self._show_ppi:
            self._sweep_deg = (self._sweep_deg + 3.2) % 360.0
            self.update()

    def set_bundle(self, bundle: SkyViewBundle) -> None:
        self._bundle = bundle
        self._frame_idx = max(0, len(bundle.radar_frames) - 1)
        self.update()

    def set_frame_index(self, idx: int) -> None:
        if self._bundle and self._bundle.radar_frames:
            self._frame_idx = idx % len(self._bundle.radar_frames)
            self.update()

    def set_radar_opacity(self, alpha: float) -> None:
        self._radar_opacity = max(0.0, min(1.0, alpha))
        self.update()

    def set_overlays(self, ppi: bool, plume: bool, sats: bool) -> None:
        self._show_ppi = ppi
        self._show_emitter_plume = plume
        self._show_sats = sats
        self.update()

    def update_live_telemetry(
        self,
        node_label: str,
        wc_c: float,
        wind_dir_deg: float,
        wind_spd_kmh: float,
        cloud_pct: float,
        cold_bias_c: float,
        sat_snaps: list[SatelliteSnapshot],
    ) -> None:
        self._node_label = node_label
        self._wc_c = wc_c
        self._wind_dir_deg = wind_dir_deg
        self._wind_spd_kmh = wind_spd_kmh
        self._cloud_pct = cloud_pct
        self._cold_bias_c = cold_bias_c
        self._sat_snaps = sat_snaps
        self.update()

    def current_frame_info(self) -> tuple[str, float]:
        if self._bundle and self._bundle.radar_frames:
            ts_str, img = self._bundle.radar_frames[self._frame_idx]
            return ts_str, estimate_mean_dbz_near_center(img)
        return "NO_RADAR", 0.0

    def paintEvent(self, _event) -> None:
        p = QPainter(self)
        p.setRenderHint(QPainter.RenderHint.Antialiasing, True)
        p.setRenderHint(QPainter.RenderHint.SmoothPixmapTransform, True)

        w, h = self.width(), self.height()
        side = min(w, h) - 16
        ox = (w - side) * 0.5
        oy = (h - side) * 0.5
        cx = w * 0.5
        cy = h * 0.5
        radius = side * 0.5
        view_rect = QRectF(ox, oy, side, side)

        # Background fill
        p.fillRect(self.rect(), QColor("#070c11"))

        # Clip to circular radar dome
        clip = QPainterPath()
        clip.addEllipse(view_rect)
        p.save()
        p.setClipPath(clip)

        # 1. Basemap image (NASA GIBS Blue Marble or darkened OSM)
        p.fillRect(view_rect, QColor("#0c1824"))
        if self._bundle and self._bundle.basemap_img is not None and not self._bundle.basemap_img.isNull():
            p.drawImage(view_rect, self._bundle.basemap_img)

        # 2. Live RainViewer Doppler radar frame overlay
        frame_ts = "Offline / Synthetic"
        if self._bundle and self._bundle.radar_frames:
            frame_ts, r_img = self._bundle.radar_frames[self._frame_idx]
            p.save()
            p.setOpacity(self._radar_opacity)
            p.drawImage(view_rect, r_img)
            p.restore()

        # 3. Synthetic Cold-As-Ice Emitter / Cloud Reflectivity plume overlay
        if self._show_emitter_plume:
            intensity = max(0.08, min(0.75, (self._cloud_pct / 130.0) + max(0.0, -self._cold_bias_c) * 0.015))
            # Drift plume slightly downwind from center
            downwind = math.radians((self._wind_dir_deg + 180.0) % 360.0)
            px = cx + math.sin(downwind) * radius * 0.16
            py = cy - math.cos(downwind) * radius * 0.16
            grad = QRadialGradient(px, py, radius * (0.45 + 0.35 * intensity))
            if self._cold_bias_c <= -10.0:
                grad.setColorAt(0.0, QColor(145, 235, 255, int(110 * intensity)))
                grad.setColorAt(0.45, QColor(45, 160, 240, int(75 * intensity)))
                grad.setColorAt(1.0, QColor(15, 70, 140, 0))
            else:
                grad.setColorAt(0.0, QColor(80, 200, 255, int(90 * intensity)))
                grad.setColorAt(0.55, QColor(30, 120, 210, int(50 * intensity)))
                grad.setColorAt(1.0, QColor(10, 40, 90, 0))
            p.setBrush(QBrush(grad))
            p.setPen(Qt.PenStyle.NoPen)
            p.drawEllipse(QPointF(px, py), radius * 0.80, radius * 0.80)

        # 4. Rotating Doppler PPI Sweep Beam
        if self._show_ppi:
            sweep_rad = math.radians(self._sweep_deg)
            trail_path = QPainterPath()
            trail_path.moveTo(cx, cy)
            # QPainter arcTo uses 0=East CCW; convert meteorological azimuth (0=North CW)
            start_qt_deg = 90.0 - self._sweep_deg
            trail_path.arcTo(view_rect, start_qt_deg, 28.0)
            trail_path.closeSubpath()
            sweep_grad = QRadialGradient(cx, cy, radius)
            sweep_grad.setColorAt(0.0, QColor(54, 242, 198, 95))
            sweep_grad.setColorAt(0.85, QColor(54, 214, 245, 45))
            sweep_grad.setColorAt(1.0, QColor(54, 214, 245, 10))
            p.fillPath(trail_path, QBrush(sweep_grad))

            ex = cx + math.sin(sweep_rad) * radius
            ey = cy - math.cos(sweep_rad) * radius
            p.setPen(QPen(QColor(110, 255, 224, 200), 1.6))
            p.drawLine(QPointF(cx, cy), QPointF(ex, ey))

        # 5. Range rings & azimuth crosshairs
        p.setBrush(Qt.BrushStyle.NoBrush)
        ring_pen = QPen(QColor(110, 200, 235, 105), 1.0, Qt.PenStyle.DashLine)
        p.setPen(ring_pen)
        for frac, km_lbl in ((0.33, "100 km"), (0.66, "200 km"), (0.99, "300 km")):
            rr = radius * frac
            p.drawEllipse(QPointF(cx, cy), rr, rr)
            p.setPen(QColor(150, 220, 245, 175))
            p.setFont(QFont("Consolas", 8))
            p.drawText(QPointF(cx + 5, cy - rr + 12), km_lbl)
            p.setPen(ring_pen)

        for deg in (0, 45, 90, 135):
            r_rad = math.radians(deg)
            dx, dy = math.sin(r_rad) * radius, math.cos(r_rad) * radius
            p.drawLine(QPointF(cx - dx, cy + dy), QPointF(cx + dx, cy - dy))

        # 6. Wind vector arrow from live/simulated wind
        w_rad = math.radians(self._wind_dir_deg)
        w_len = min(radius * 0.45, max(24.0, self._wind_spd_kmh * 1.4))
        wx = cx + math.sin(w_rad) * w_len
        wy = cy - math.cos(w_rad) * w_len
        p.setPen(QPen(QColor("#ffbe4f"), 2.2))
        p.drawLine(QPointF(cx, cy), QPointF(wx, wy))
        p.setBrush(QColor("#ffbe4f"))
        p.drawEllipse(QPointF(wx, wy), 3.5, 3.5)

        # 7. Active Skyfield Satellites projected onto Sky Dome
        if self._show_sats and self._sat_snaps:
            for sat in self._sat_snaps:
                el = max(-5.0, sat.alt_deg)
                r_frac = (90.0 - max(0.0, el)) / 90.0
                s_rad = math.radians(sat.az_deg)
                sx = cx + math.sin(s_rad) * radius * r_frac * 0.92
                sy = cy - math.cos(s_rad) * radius * r_frac * 0.92
                color = QColor("#45ff9e") if sat.alt_deg >= 0.0 else QColor("#ff7b7b")
                p.setPen(QPen(color, 1.4))
                p.setBrush(color)
                p.drawEllipse(QPointF(sx, sy), 4.5, 4.5)
                p.setFont(QFont("Consolas", 8, QFont.Weight.Bold))
                p.drawText(QPointF(sx + 7, sy - 4), f"{sat.name[:8]} {sat.alt_deg:+.0f}°")
                p.setFont(QFont("Consolas", 7))
                p.drawText(QPointF(sx + 7, sy + 7), f"Δf {sat.doppler_khz:+.2f}kHz")

        # Center station reticle
        p.setPen(QPen(QColor("#5ee2ff"), 2.0))
        p.setBrush(QColor("#0a141d"))
        p.drawEllipse(QPointF(cx, cy), 5.0, 5.0)
        p.restore()

        # Outer dome bezel + cardinal directions
        p.setPen(QPen(QColor("#2c5a78"), 2.4))
        p.setBrush(Qt.BrushStyle.NoBrush)
        p.drawEllipse(view_rect)

        p.setPen(QColor("#80dcff"))
        p.setFont(QFont("Consolas", 10, QFont.Weight.Bold))
        p.drawText(QPointF(cx - 5, oy + 14), "N")
        p.drawText(QPointF(cx - 5, oy + side - 5), "S")
        p.drawText(QPointF(ox + 6, cy + 4), "W")
        p.drawText(QPointF(ox + side - 16, cy + 4), "E")

        # Top-left HUD badge
        p.setFont(QFont("Consolas", 9, QFont.Weight.Bold))
        p.setPen(QColor("#a6ecff"))
        p.drawText(10, 18, f"DOPPLER SKYVIEW · {self._node_label}")
        p.setFont(QFont("Consolas", 8))
        p.setPen(QColor("#8db8cf"))
        p.drawText(10, 32, f"Frame: {frame_ts}  |  WC: {self._wc_c:.1f}°C  |  Wind: {self._wind_spd_kmh:.0f} km/h @ {self._wind_dir_deg:.0f}°")

        # Bottom dBZ legend bar (Universal Blue approximate scale)
        leg_x, leg_y, leg_w, leg_h = 12, h - 30, 160, 10
        grad_leg = QLinearGradient(leg_x, leg_y, leg_x + leg_w, leg_y)
        grad_leg.addColorStop(0.0, QColor("#2b6cb0"))
        grad_leg.addColorStop(0.35, QColor("#4fd1c5"))
        grad_leg.addColorStop(0.65, QColor("#f6e05e"))
        grad_leg.addColorStop(0.85, QColor("#ed8936"))
        grad_leg.addColorStop(1.0, QColor("#f56565"))
        p.fillRect(QRectF(leg_x, leg_y, leg_w, leg_h), grad_leg)
        p.setPen(QColor("#9fc5dc"))
        p.setFont(QFont("Consolas", 7))
        p.drawText(leg_x, leg_y + 22, "Light (10 dBZ)      Snow/Mod      Heavy (60+ dBZ)")

        # Attribution footer (required by RainViewer, OSM, Open-Meteo, NASA GIBS)
        p.setPen(QColor("#69869b"))
        p.drawText(w - 305, h - 8, "Radar: RainViewer | Weather: Open-Meteo | Map: NASA/OSM")


# --- DIALOGS ---
class TleLoaderDialog(QDialog):
    def __init__(self, current_tles: list[tuple[str, str, str]], parent: QWidget | None = None) -> None:
        super().__init__(parent)
        self.setWindowTitle("Load Custom 3-Line TLEs")
        self.resize(620, 320)
        layout = QVBoxLayout(self)
        layout.addWidget(QLabel("Paste 3-line TLE sets (Name / Line 1 / Line 2):"))
        self.editor = QPlainTextEdit()
        self.editor.setPlainText("\n".join(f"{n}\n{l1}\n{l2}" for n, l1, l2 in current_tles))
        layout.addWidget(self.editor)
        btns = QDialogButtonBox(QDialogButtonBox.StandardButton.Ok | QDialogButtonBox.StandardButton.Cancel)
        btns.accepted.connect(self.accept)
        btns.rejected.connect(self.reject)
        layout.addWidget(btns)

    def parsed_triplets(self) -> list[tuple[str, str, str]]:
        lines = [ln.strip() for ln in self.editor.toPlainText().splitlines() if ln.strip()]
        triplets: list[tuple[str, str, str]] = []
        i = 0
        while i + 2 < len(lines):
            if lines[i + 1].startswith("1 ") and lines[i + 2].startswith("2 "):
                triplets.append((lines[i], lines[i + 1], lines[i + 2]))
                i += 3
            else:
                i += 1
        return triplets


class CustomNodeDialog(QDialog):
    def __init__(self, parent: QWidget | None = None) -> None:
        super().__init__(parent)
        self.setWindowTitle("Add Custom Global Locality")
        form = QFormLayout(self)
        self.name_edit = QLineEdit("CUSTOM_LOCALITY")
        self.lat_spin = QDoubleSpinBox()
        self.lat_spin.setRange(-85.0, 85.0)
        self.lat_spin.setDecimals(4)
        self.lat_spin.setValue(49.2827)
        self.lon_spin = QDoubleSpinBox()
        self.lon_spin.setRange(-180.0, 180.0)
        self.lon_spin.setDecimals(4)
        self.lon_spin.setValue(-123.1207)
        form.addRow("Locality Name:", self.name_edit)
        form.addRow("Latitude (-85..85):", self.lat_spin)
        form.addRow("Longitude (-180..180):", self.lon_spin)
        btns = QDialogButtonBox(QDialogButtonBox.StandardButton.Ok | QDialogButtonBox.StandardButton.Cancel)
        btns.accepted.connect(self.accept)
        btns.rejected.connect(self.reject)
        form.addRow(btns)


# --- HELPER FACTORIES ---
def make_kpi_card(title: str, value: str = "--", sub: str = "") -> tuple[QFrame, QLabel, QLabel]:
    card = QFrame()
    card.setObjectName("KpiCard")
    vl = QVBoxLayout(card)
    vl.setContentsMargins(8, 6, 8, 6)
    vl.setSpacing(1)
    lbl_t = QLabel(title)
    lbl_t.setStyleSheet("color:#7da6c7; font-size:9px; font-weight:700;")
    lbl_v = QLabel(value)
    lbl_v.setStyleSheet("color:#e9f7ff; font-size:15px; font-weight:700; font-family:Consolas;")
    lbl_s = QLabel(sub)
    lbl_s.setStyleSheet("color:#6f93ad; font-size:9px;")
    vl.addWidget(lbl_t)
    vl.addWidget(lbl_v)
    vl.addWidget(lbl_s)
    return card, lbl_v, lbl_s


def make_dial_card(
    title: str, min_v: int, max_v: int, init_v: int, scale: float, unit: str, on_change
) -> tuple[QFrame, QDial, QLabel]:
    card = QFrame()
    card.setObjectName("DialCard")
    vl = QVBoxLayout(card)
    vl.setContentsMargins(4, 4, 4, 4)
    vl.setSpacing(2)
    lbl_t = QLabel(title)
    lbl_t.setAlignment(Qt.AlignmentFlag.AlignCenter)
    lbl_t.setStyleSheet("color:#7ccaf5; font-size:9px; font-weight:600;")
    dial = QDial()
    dial.setRange(min_v, max_v)
    dial.setValue(init_v)
    dial.setNotchesVisible(True)
    dial.setFixedSize(56, 56)
    lbl_v = QLabel(f"{init_v * scale:g} {unit}")
    lbl_v.setAlignment(Qt.AlignmentFlag.AlignCenter)
    lbl_v.setStyleSheet("color:#e3f5ff; font-size:10px; font-family:Consolas;")

    def _changed(val: int) -> None:
        lbl_v.setText(f"{val * scale:.1f} {unit}" if scale < 1 else f"{val * scale:g} {unit}")
        on_change()

    dial.valueChanged.connect(_changed)
    vl.addWidget(lbl_t)
    vl.addWidget(dial, alignment=Qt.AlignmentFlag.AlignCenter)
    vl.addWidget(lbl_v)
    return card, dial, lbl_v


# --- MAIN WINDOW ---
class MainWindow(QMainWindow):
    def __init__(self, args: argparse.Namespace) -> None:
        super().__init__()
        self.setWindowTitle("POLAR-AERO OMEGA v6 — Live Doppler SkyView & Ice-Horizon Workbench")
        self.resize(1540, 940)

        self._db_path = args.db
        self._last_sat_snaps: list[SatelliteSnapshot] = []
        self._current_tles = list(DEFAULT_TLES)
        self._ai_badge = "LOCAL"
        self._last_bundle: CycleBundle | None = None
        self._wc_trend: deque[float] = deque(maxlen=HISTORY_LEN)
        self._grey_trend: deque[float] = deque(maxlen=HISTORY_LEN)

        # Start workers
        self.persister = PersistenceWorker(args.db, args.log, args.jsonl, args.udp_host, args.udp_port)
        self.ai_worker = AIAnalystWorker(args.model, args.api_key or "")
        self.weather_worker = WeatherFeedWorker()
        self.skyview_worker = DopplerSkyViewWorker()
        self.engine = SimulationEngine(EmitterControls(), self.ai_worker, self.persister)

        self._build_ui()
        self._connect_signals()

        # Doppler loop playback timer
        self._radar_play_timer = QTimer(self)
        self._radar_play_timer.timeout.connect(self._step_radar_frame)

        # Periodic live weather refresh (every 5 minutes)
        self._wx_refresh_timer = QTimer(self)
        self._wx_refresh_timer.timeout.connect(lambda: self._trigger_live_refresh(force=False))
        self._wx_refresh_timer.start(300_000)

        # Start threads
        self.persister.start()
        self.ai_worker.start()
        self.weather_worker.start()
        self.skyview_worker.start()
        self.engine.start()

        self._trigger_live_refresh(force=False)
        self._push_controls()

    # --- UI CONSTRUCTION ---
    def _build_ui(self) -> None:
        central = QWidget()
        self.setCentralWidget(central)
        root = QHBoxLayout(central)
        root.setContentsMargins(6, 6, 6, 6)
        root.setSpacing(6)

        splitter = QSplitter(Qt.Orientation.Horizontal)
        root.addWidget(splitter)

        # Left control dock (scrollable)
        scroll = QScrollArea()
        scroll.setWidgetResizable(True)
        scroll.setMinimumWidth(330)
        scroll.setMaximumWidth(390)
        left_panel = QWidget()
        left_layout = QVBoxLayout(left_panel)
        left_layout.setContentsMargins(4, 4, 4, 4)
        left_layout.setSpacing(6)
        scroll.setWidget(left_panel)
        splitter.addWidget(scroll)

        # 1) Gemini API control card
        api_box = QGroupBox("Enter Gemini API Key Here")
        api_box.setObjectName("ApiBox")
        api_l = QVBoxLayout(api_box)
        key_row = QHBoxLayout()
        self.api_key_edit = QLineEdit()
        self.api_key_edit.setEchoMode(QLineEdit.EchoMode.Password)
        self.api_key_edit.setPlaceholderText("AIza... (or leave blank for local heuristic)")
        self.api_show_btn = QPushButton("Show")
        self.api_show_btn.setCheckable(True)
        self.api_show_btn.setFixedWidth(48)
        key_row.addWidget(self.api_key_edit)
        key_row.addWidget(self.api_show_btn)
        api_l.addLayout(key_row)

        mod_row = QHBoxLayout()
        self.model_combo = QComboBox()
        self.model_combo.setEditable(True)
        self.model_combo.addItems([DEFAULT_GEMINI_MODEL, "gemini-helium", "gemini-2.5-flash"])
        self.api_connect_btn = QPushButton("Verify & Connect")
        self.api_connect_btn.setObjectName("ConnectBtn")
        mod_row.addWidget(self.model_combo, 1)
        mod_row.addWidget(self.api_connect_btn)
        api_l.addLayout(mod_row)
        self.api_status_lbl = QLabel("Mode: LOCAL heuristic (key unset)")
        self.api_status_lbl.setStyleSheet("color:#8ec5e0; font-size:10px;")
        api_l.addWidget(self.api_status_lbl)
        left_layout.addWidget(api_box)

        # 2) Global Locality & Live Feeds card
        live_box = QGroupBox("Global Locality & Live Data")
        live_box.setObjectName("LiveBox")
        live_l = QVBoxLayout(live_box)
        node_row = QHBoxLayout()
        self.node_combo = QComboBox()
        self.node_combo.addItems(list(GLOBAL_NODES.keys()))
        self.add_node_btn = QPushButton("+Loc")
        self.add_node_btn.setFixedWidth(44)
        node_row.addWidget(self.node_combo, 1)
        node_row.addWidget(self.add_node_btn)
        live_l.addLayout(node_row)

        chk_row = QHBoxLayout()
        self.chk_live_wx = QCheckBox("Live Open-Meteo")
        self.chk_live_wx.setChecked(True)
        self.chk_auto_cycle = QCheckBox("Auto-Cycle Nodes")
        chk_row.addWidget(self.chk_live_wx)
        chk_row.addWidget(self.chk_auto_cycle)
        live_l.addLayout(chk_row)

        feed_row = QHBoxLayout()
        self.btn_refresh_live = QPushButton("Refresh Radar & Weather")
        self.btn_load_tle = QPushButton("TLEs")
        self.btn_load_tle.setFixedWidth(52)
        feed_row.addWidget(self.btn_refresh_live, 1)
        feed_row.addWidget(self.btn_load_tle)
        live_l.addLayout(feed_row)

        sat_row = QHBoxLayout()
        sat_row.addWidget(QLabel("Sat:"))
        self.sat_combo = QComboBox()
        self.sat_combo.addItem("AUTO_MAX_EL")
        for s_name in self.engine.get_satellite_names():
            self.sat_combo.addItem(s_name)
        sat_row.addWidget(self.sat_combo, 1)
        live_l.addLayout(sat_row)
        left_layout.addWidget(live_box)

        # 3) Cold-As-Ice Emitter Tactile Dials
        dial_box = QGroupBox("Cold-As-Ice Emitter Dials (Simulation Bias)")
        dial_grid = QGridLayout(dial_box)
        dial_grid.setSpacing(4)
        c1, self.dial_cold_bias, _ = make_dial_card("Cryo Bias", -40, 20, -6, 1.0, "°C", self._push_controls)
        c2, self.dial_temp_off, _ = make_dial_card("Temp Off", -20, 20, 0, 1.0, "°C", self._push_controls)
        c3, self.dial_wind, _ = make_dial_card("Sim Wind", 0, 120, 28, 1.0, "km/h", self._push_controls)
        c4, self.dial_grey, _ = make_dial_card("Grey Bias", -50, 50, 0, 1.0, "%", self._push_controls)
        c5, self.dial_moist, _ = make_dial_card("RH Bias", -40, 40, 0, 1.0, "%", self._push_controls)
        c6, self.dial_press, _ = make_dial_card("Press Δ", -40, 40, 0, 1.0, "hPa", self._push_controls)
        c7, self.dial_gain, _ = make_dial_card("Polar Gain", 2, 40, 16, 0.1, "x", self._push_controls)
        c8, self.dial_harm, _ = make_dial_card("Harmonic", 2, 45, 12, 1.0, "Hz", self._push_controls)
        c9, self.dial_gate, _ = make_dial_card("Gate Freq", 1, 40, 10, 1.0, "Hz", self._push_controls)
        for idx, card in enumerate((c1, c2, c3, c4, c5, c6, c7, c8, c9)):
            dial_grid.addWidget(card, idx // 3, idx % 3)
        left_layout.addWidget(dial_box)

        # 4) DSP, Duty & Forecast Settings
        dsp_box = QGroupBox("DSP / Duty / Forecast Settings")
        dsp_form = QFormLayout(dsp_box)
        self.chk_filter = QCheckBox("SOS Bandpass Enabled")
        self.chk_filter.setChecked(True)
        self.spin_lo = QDoubleSpinBox()
        self.spin_lo.setRange(0.2, 100.0)
        self.spin_lo.setValue(0.8)
        self.spin_hi = QDoubleSpinBox()
        self.spin_hi.setRange(2.0, 240.0)
        self.spin_hi.setValue(48.0)
        fl_row = QHBoxLayout()
        fl_row.addWidget(self.spin_lo)
        fl_row.addWidget(QLabel("–"))
        fl_row.addWidget(self.spin_hi)
        dsp_form.addRow(self.chk_filter)
        dsp_form.addRow("Passband (Hz):", fl_row)

        self.pulse_combo = QComboBox()
        self.pulse_combo.addItems(["AUTO", "IN", "OUT"])
        dsp_form.addRow("Pulse Mode:", self.pulse_combo)

        self.chk_manual_duty = QCheckBox("Manual Duty Override")
        self.spin_duty = QDoubleSpinBox()
        self.spin_duty.setRange(0.05, 0.95)
        self.spin_duty.setSingleStep(0.05)
        self.spin_duty.setValue(0.50)
        dsp_form.addRow(self.chk_manual_duty, self.spin_duty)

        self.spin_carrier_off = QDoubleSpinBox()
        self.spin_carrier_off.setRange(-20.0, 20.0)
        self.spin_carrier_off.setValue(0.0)
        dsp_form.addRow("Carrier Δ (MHz):", self.spin_carrier_off)

        self.horizon_combo = QComboBox()
        self.horizon_combo.addItems(["24h", "72h", "168h (7d)"])
        self.horizon_combo.setCurrentIndex(1)
        dsp_form.addRow("Horizon:", self.horizon_combo)

        self.spin_cadence = QSpinBox()
        self.spin_cadence.setRange(200, 5000)
        self.spin_cadence.setSingleStep(100)
        self.spin_cadence.setValue(1000)
        dsp_form.addRow("Cadence (ms):", self.spin_cadence)
        left_layout.addWidget(dsp_box)

        # 5) Session Buttons
        sess_box = QGroupBox("Session & Persistence")
        sess_l = QVBoxLayout(sess_box)
        self.btn_run = QPushButton("RUNNING (Click to Pause)")
        self.btn_run.setObjectName("MasterRunBtn")
        self.btn_run.setCheckable(True)
        self.btn_run.setChecked(True)
        sess_l.addWidget(self.btn_run)

        b_row = QHBoxLayout()
        self.btn_ai_now = QPushButton("Run AI Now")
        self.btn_flush = QPushButton("Flush DB")
        self.btn_csv = QPushButton("Export CSV")
        b_row.addWidget(self.btn_ai_now)
        b_row.addWidget(self.btn_flush)
        b_row.addWidget(self.btn_csv)
        sess_l.addLayout(b_row)

        t_row = QHBoxLayout()
        self.chk_ai = QCheckBox("AI Eval")
        self.chk_ai.setChecked(True)
        self.chk_udp = QCheckBox("UDP Bus")
        self.chk_udp.setChecked(True)
        self.chk_rec = QCheckBox("SQLite Log")
        self.chk_rec.setChecked(True)
        t_row.addWidget(self.chk_ai)
        t_row.addWidget(self.chk_udp)
        t_row.addWidget(self.chk_rec)
        sess_l.addLayout(t_row)
        left_layout.addWidget(sess_box)
        left_layout.addStretch(1)

        # Right Workspace
        right_panel = QWidget()
        right_l = QVBoxLayout(right_panel)
        right_l.setContentsMargins(2, 2, 2, 2)
        right_l.setSpacing(6)
        splitter.addWidget(right_panel)
        splitter.setStretchFactor(1, 1)

        # KPI Strip (7 cards)
        kpi_row = QHBoxLayout()
        kpi_row.setSpacing(6)
        cards = [
            ("WIND CHILL", "-- °C", "Ambient"),
            ("DEW / VAPOR", "-- °C", "RH --%"),
            ("SKY OPACITY", "-- %", "OD --"),
            ("DOPPLER RADAR", "-- dBZ", "Frame --"),
            ("ACTIVE SAT", "--", "El --° | Δf --"),
            ("OMEGA / 132", "--", "Duty --"),
            ("24H / 72H FC", "--", "Mode: --"),
        ]
        self.kpi_labels: list[tuple[QLabel, QLabel]] = []
        for title, val, sub in cards:
            frame, lv, ls = make_kpi_card(title, val, sub)
            kpi_row.addWidget(frame, 1)
            self.kpi_labels.append((lv, ls))
        right_l.addLayout(kpi_row)

        # Main Tabs
        self.tabs = QTabWidget()
        right_l.addWidget(self.tabs, 1)

        self._build_skyview_tab()
        self._build_dsp_tab()
        self._build_orbit_tab()
        self._build_forecast_tab()
        self._build_pass_table_tab()
        self._build_log_tab()

        self.statusBar().showMessage("Initializing live Open-Meteo weather, RainViewer Doppler & Skyfield...")

    def _build_skyview_tab(self) -> None:
        tab = QWidget()
        hl = QHBoxLayout(tab)
        hl.setSpacing(8)

        left_col = QVBoxLayout()
        self.skyview_canvas = SkyViewCanvas()
        left_col.addWidget(self.skyview_canvas, 1)

        # SkyView Control Bar
        ctrl_bar = QHBoxLayout()
        self.basemap_combo = QComboBox()
        self.basemap_combo.addItem("NASA GIBS Blue Marble", "NASA_GIBS")
        self.basemap_combo.addItem("OpenStreetMap (Dark)", "OSM_DARK")
        self.basemap_combo.addItem("Grid Only (Offline)", "GRID")

        self.zoom_spin = QSpinBox()
        self.zoom_spin.setRange(2, RAINVIEWER_MAX_ZOOM)
        self.zoom_spin.setValue(5)
        self.zoom_spin.setPrefix("z")

        self.btn_radar_play = QPushButton("Play Loop")
        self.btn_radar_play.setCheckable(True)
        self.btn_radar_step = QPushButton("Next Frame")

        self.opacity_slider = QSlider(Qt.Orientation.Horizontal)
        self.opacity_slider.setRange(0, 100)
        self.opacity_slider.setValue(80)
        self.opacity_slider.setFixedWidth(90)

        self.btn_save_skyview = QPushButton("Save PNG")

        ctrl_bar.addWidget(self.basemap_combo)
        ctrl_bar.addWidget(self.zoom_spin)
        ctrl_bar.addWidget(self.btn_radar_play)
        ctrl_bar.addWidget(self.btn_radar_step)
        ctrl_bar.addWidget(QLabel("Radar α:"))
        ctrl_bar.addWidget(self.opacity_slider)
        ctrl_bar.addWidget(self.btn_save_skyview)
        left_col.addLayout(ctrl_bar)

        ov_bar = QHBoxLayout()
        self.chk_ppi = QCheckBox("Doppler PPI Sweep")
        self.chk_ppi.setChecked(True)
        self.chk_plume = QCheckBox("Emitter Cold Plume")
        self.chk_plume.setChecked(True)
        self.chk_sats_ov = QCheckBox("Skyfield Satellites")
        self.chk_sats_ov.setChecked(True)
        self.skyview_status_lbl = QLabel("Awaiting RainViewer frames...")
        self.skyview_status_lbl.setStyleSheet("color:#7fc7e8;")
        ov_bar.addWidget(self.chk_ppi)
        ov_bar.addWidget(self.chk_plume)
        ov_bar.addWidget(self.chk_sats_ov)
        ov_bar.addStretch(1)
        ov_bar.addWidget(self.skyview_status_lbl)
        left_col.addLayout(ov_bar)
        hl.addLayout(left_col, 3)

        # Right live locality summary panel
        side_box = QGroupBox("Live Locality Reality Feed (Open-Meteo)")
        side_box.setMinimumWidth(265)
        side_box.setMaximumWidth(330)
        sl = QVBoxLayout(side_box)
        self.wx_summary_lbl = QLabel("Fetching live weather...")
        self.wx_summary_lbl.setWordWrap(True)
        self.wx_summary_lbl.setStyleSheet("font-family:Consolas; font-size:11px; color:#d8f2ff;")
        sl.addWidget(self.wx_summary_lbl)

        self.wx_table = QTableWidget(10, 2)
        self.wx_table.setHorizontalHeaderLabels(["Metric", "Value"])
        self.wx_table.verticalHeader().setVisible(False)
        self.wx_table.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)
        self.wx_table.horizontalHeader().setSectionResizeMode(QHeaderView.ResizeMode.Stretch)
        sl.addWidget(self.wx_table, 1)

        attr_lbl = QLabel(
            "Data attributions:\n"
            "• Radar: RainViewer (rainviewer.com)\n"
            "• Weather: Open-Meteo (CC BY 4.0)\n"
            "• Imagery: NASA GIBS / © OpenStreetMap contributors"
        )
        attr_lbl.setStyleSheet("color:#6c8ca3; font-size:9px;")
        sl.addWidget(attr_lbl)
        hl.addWidget(side_box, 1)

        self.tabs.addTab(tab, "Doppler SkyView (LIVE)")

    def _build_dsp_tab(self) -> None:
        tab = QWidget()
        vl = QVBoxLayout(tab)
        top_sp = QSplitter(Qt.Orientation.Horizontal)

        self.osc_plot = pg.PlotWidget(title="Oscilloscope (Ch 0–2 & Emitter Gate)")
        self.osc_plot.showGrid(x=True, y=True, alpha=0.25)
        self.osc_plot.setLabel("bottom", "Time", "s")
        self.osc_plot.setLabel("left", "Amplitude", "mV")
        self.osc_curves = [
            self.osc_plot.plot(pen=pg.mkPen("#36d6f5", width=1.4), name="Ch0"),
            self.osc_plot.plot(pen=pg.mkPen("#45ff9e", width=1.1), name="Ch1"),
            self.osc_plot.plot(pen=pg.mkPen("#ffbe4f", width=1.1), name="Ch2"),
        ]
        self.gate_curve = self.osc_plot.plot(pen=pg.mkPen("#ff6d94", width=1.0, style=Qt.PenStyle.DashLine))
        top_sp.addWidget(self.osc_plot)

        self.psd_plot = pg.PlotWidget(title="Hann-Windowed Welch PSD (Ch 0)")
        self.psd_plot.showGrid(x=True, y=True, alpha=0.25)
        self.psd_plot.setLabel("bottom", "Frequency", "Hz")
        self.psd_plot.setLabel("left", "Power", "dB/Hz")
        self.psd_curve = self.psd_plot.plot(pen=pg.mkPen("#62d8ff", width=1.6))
        top_sp.addWidget(self.psd_plot)
        vl.addWidget(top_sp, 1)

        self.rms_plot = pg.PlotWidget(title="21-Channel RMS Matrix (mV)")
        self.rms_plot.showGrid(x=False, y=True, alpha=0.25)
        self.rms_bars = pg.BarGraphItem(x=np.arange(N_CHANNELS), height=np.zeros(N_CHANNELS), width=0.65, brush="#2a8ab8")
        self.rms_plot.addItem(self.rms_bars)
        vl.addWidget(self.rms_plot, 1)
        self.tabs.addTab(tab, "Telemetry & DSP")

    def _build_orbit_tab(self) -> None:
        tab = QWidget()
        hl = QHBoxLayout(tab)

        self.radar_plot = pg.PlotWidget(title="Topocentric Sky Radar (Azimuth / Elevation)")
        self.radar_plot.setAspectLocked(True)
        self.radar_plot.setXRange(-96, 96)
        self.radar_plot.setYRange(-96, 96)
        self.radar_plot.hideAxis("bottom")
        self.radar_plot.hideAxis("left")
        theta = np.linspace(0, 2 * np.pi, 180)
        for r_val in (30, 60, 90):
            self.radar_plot.plot(r_val * np.cos(theta), r_val * np.sin(theta), pen=pg.mkPen("#24445c", style=Qt.PenStyle.DashLine))
        self.radar_plot.plot([-90, 90], [0, 0], pen=pg.mkPen("#1d3547"))
        self.radar_plot.plot([0, 0], [-90, 90], pen=pg.mkPen("#1d3547"))
        self.radar_sat_scatter = pg.ScatterPlotItem(size=12, pen=pg.mkPen("#e6fbff", width=1.2))
        self.radar_plot.addItem(self.radar_sat_scatter)
        self.radar_sat_labels: list[pg.TextItem] = []
        hl.addWidget(self.radar_plot, 1)

        self.map_plot = pg.PlotWidget(title="WGS84 Ground Track (Antimeridian-Split)")
        self.map_plot.setXRange(-180, 180)
        self.map_plot.setYRange(-90, 90)
        self.map_plot.showGrid(x=True, y=True, alpha=0.25)
        self.map_plot.setLabel("bottom", "Longitude", "deg")
        self.map_plot.setLabel("left", "Latitude", "deg")
        for ref_lat, col in ((66.56, "#2c6b8c"), (0.0, "#3b4e5e"), (-66.56, "#2c6b8c")):
            self.map_plot.plot([-180, 180], [ref_lat, ref_lat], pen=pg.mkPen(col, style=Qt.PenStyle.DotLine))
        node_lons = [v[1] for v in GLOBAL_NODES.values()]
        node_lats = [v[0] for v in GLOBAL_NODES.values()]
        self.map_nodes_scatter = pg.ScatterPlotItem(
            x=node_lons, y=node_lats, size=8, brush="#ffbe4f", symbol="t", pen=pg.mkPen("#101720")
        )
        self.map_plot.addItem(self.map_nodes_scatter)
        self.map_track_curves: dict[str, pg.PlotDataItem] = {}
        self.map_sat_scatter = pg.ScatterPlotItem(size=11, brush="#45ff9e", pen=pg.mkPen("#0b0f14"))
        self.map_plot.addItem(self.map_sat_scatter)
        hl.addWidget(self.map_plot, 2)
        self.tabs.addTab(tab, "Sky Radar & Ground Track")

    def _build_forecast_tab(self) -> None:
        tab = QWidget()
        vl = QVBoxLayout(tab)
        self.fc_wc_plot = pg.PlotWidget(title="Multi-Horizon Wind-Chill Projection (+ Live Open-Meteo Overlay)")
        self.fc_wc_plot.showGrid(x=True, y=True, alpha=0.25)
        self.fc_wc_plot.setLabel("bottom", "Forecast Horizon", "hours")
        self.fc_wc_plot.setLabel("left", "Wind Chill", "°C")
        self.fc_low_curve = self.fc_wc_plot.plot(pen=pg.mkPen("#2c6282", width=1.0, style=Qt.PenStyle.DotLine))
        self.fc_high_curve = self.fc_wc_plot.plot(pen=pg.mkPen("#2c6282", width=1.0, style=Qt.PenStyle.DotLine))
        self.fc_fill = pg.FillBetweenItem(self.fc_low_curve, self.fc_high_curve, brush=QColor(54, 180, 235, 40))
        self.fc_wc_plot.addItem(self.fc_fill)
        self.fc_med_curve = self.fc_wc_plot.plot(pen=pg.mkPen("#5ee2ff", width=2.2), name="Projected Median")
        self.fc_live_curve = self.fc_wc_plot.plot(
            pen=pg.mkPen("#45ff9e", width=2.0, style=Qt.PenStyle.DashLine), name="Live Open-Meteo + Bias"
        )
        vl.addWidget(self.fc_wc_plot, 2)

        bot_sp = QSplitter(Qt.Orientation.Horizontal)
        self.fc_grey_plot = pg.PlotWidget(title="Projected Sky Grey Opacity (%)")
        self.fc_grey_plot.showGrid(x=True, y=True, alpha=0.25)
        self.fc_grey_curve = self.fc_grey_plot.plot(pen=pg.mkPen("#a4b8c8", width=1.8))
        bot_sp.addWidget(self.fc_grey_plot)

        self.fc_om_plot = pg.PlotWidget(title="Projected Omega Complexity")
        self.fc_om_plot.showGrid(x=True, y=True, alpha=0.25)
        self.fc_om_curve = self.fc_om_plot.plot(pen=pg.mkPen("#ffbe4f", width=1.8))
        bot_sp.addWidget(self.fc_om_plot)
        vl.addWidget(bot_sp, 1)
        self.tabs.addTab(tab, "Long-Term Forecast")

    def _build_pass_table_tab(self) -> None:
        tab = QWidget()
        vl = QVBoxLayout(tab)
        self.pass_table = QTableWidget(0, 8)
        self.pass_table.setHorizontalHeaderLabels(
            ["Satellite", "Sub-Lat", "Sub-Lon", "El (°)", "Az (°)", "Range (km)", "Doppler (kHz)", "FSPL (dB)"]
        )
        self.pass_table.verticalHeader().setVisible(False)
        self.pass_table.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)
        self.pass_table.horizontalHeader().setSectionResizeMode(QHeaderView.ResizeMode.Stretch)
        vl.addWidget(self.pass_table, 1)
        self.tabs.addTab(tab, "Pass Table")

    def _build_log_tab(self) -> None:
        tab = QWidget()
        vl = QVBoxLayout(tab)
        self.log_view = QPlainTextEdit()
        self.log_view.setReadOnly(True)
        self.log_view.setMaximumBlockCount(400)
        vl.addWidget(self.log_view, 2)
        self.json_preview = QPlainTextEdit()
        self.json_preview.setReadOnly(True)
        self.json_preview.setMaximumHeight(160)
        vl.addWidget(self.json_preview, 1)
        self.tabs.addTab(tab, "AI Log & Diagnostics")

    # --- SIGNALS ---
    def _connect_signals(self) -> None:
        self.api_show_btn.toggled.connect(
            lambda checked: self.api_key_edit.setEchoMode(
                QLineEdit.EchoMode.Normal if checked else QLineEdit.EchoMode.Password
            )
        )
        self.api_connect_btn.clicked.connect(self._on_connect_api)
        self.node_combo.currentTextChanged.connect(self._on_node_changed)
        self.add_node_btn.clicked.connect(self._on_add_custom_node)
        self.btn_refresh_live.clicked.connect(lambda: self._trigger_live_refresh(force=True))
        self.btn_load_tle.clicked.connect(self._on_load_tles)
        self.sat_combo.currentTextChanged.connect(self._push_controls)

        self.basemap_combo.currentIndexChanged.connect(lambda: self._trigger_skyview_refresh(force=False))
        self.zoom_spin.valueChanged.connect(lambda: self._trigger_skyview_refresh(force=False))
        self.btn_radar_play.toggled.connect(self._on_toggle_radar_loop)
        self.btn_radar_step.clicked.connect(self._step_radar_frame)
        self.opacity_slider.valueChanged.connect(lambda v: self.skyview_canvas.set_radar_opacity(v / 100.0))
        self.btn_save_skyview.clicked.connect(self._on_save_skyview_png)
        for chk in (self.chk_ppi, self.chk_plume, self.chk_sats_ov):
            chk.toggled.connect(
                lambda: self.skyview_canvas.set_overlays(
                    self.chk_ppi.isChecked(), self.chk_plume.isChecked(), self.chk_sats_ov.isChecked()
                )
            )

        for w in (
            self.chk_live_wx,
            self.chk_auto_cycle,
            self.chk_filter,
            self.chk_manual_duty,
            self.chk_ai,
            self.chk_udp,
            self.chk_rec,
        ):
            w.toggled.connect(self._push_controls)
        for w in (self.spin_lo, self.spin_hi, self.spin_duty, self.spin_carrier_off, self.spin_cadence):
            w.valueChanged.connect(self._push_controls)
        for w in (self.pulse_combo, self.horizon_combo):
            w.currentIndexChanged.connect(self._push_controls)

        self.btn_run.toggled.connect(self._on_toggle_run)
        self.btn_ai_now.clicked.connect(self.engine.trigger_ai_now)
        self.btn_flush.clicked.connect(self.persister.request_flush)
        self.btn_csv.clicked.connect(self._on_export_csv)

        self.engine.cycle_ready.connect(self._on_cycle_ready)
        self.engine.log_event.connect(self._append_log)
        self.ai_worker.advice_ready.connect(self._on_ai_advice)
        self.ai_worker.auth_status.connect(self._on_auth_status)
        self.persister.status_msg.connect(lambda m: self.statusBar().showMessage(m, 4000))
        self.weather_worker.weather_ready.connect(self._on_weather_ready)
        self.weather_worker.status_msg.connect(self._append_log)
        self.skyview_worker.skyview_ready.connect(self._on_skyview_ready)
        self.skyview_worker.status_msg.connect(self._append_log)

    # --- CONTROLS & ACTIONS ---
    def _current_controls(self) -> EmitterControls:
        h_map = {0: 24, 1: 72, 2: 168}
        return EmitterControls(
            node_name=self.node_combo.currentText(),
            satellite_mode=self.sat_combo.currentText(),
            auto_cycle_nodes=self.chk_auto_cycle.isChecked(),
            use_live_weather=self.chk_live_wx.isChecked(),
            pulse_mode=self.pulse_combo.currentText(),
            filter_enabled=self.chk_filter.isChecked(),
            filter_low_hz=float(self.spin_lo.value()),
            filter_high_hz=float(self.spin_hi.value()),
            temp_offset_c=float(self.dial_temp_off.value()),
            cold_emitter_bias_c=float(self.dial_cold_bias.value()),
            wind_speed_kmh=float(self.dial_wind.value()),
            grey_opacity_bias_pct=float(self.dial_grey.value()),
            moisture_bias_pct=float(self.dial_moist.value()),
            pressure_anomaly_hpa=float(self.dial_press.value()),
            carrier_offset_mhz=float(self.spin_carrier_off.value()),
            manual_duty_override=self.chk_manual_duty.isChecked(),
            manual_duty_ratio=float(self.spin_duty.value()),
            polar_gain=float(self.dial_gain.value()) * 0.1,
            harmonic_freq_hz=float(self.dial_harm.value()),
            gate_freq_hz=float(self.dial_gate.value()),
            cadence_ms=int(self.spin_cadence.value()),
            forecast_horizon_h=h_map.get(self.horizon_combo.currentIndex(), 72),
            ai_enabled=self.chk_ai.isChecked(),
            udp_enabled=self.chk_udp.isChecked(),
            recording_enabled=self.chk_rec.isChecked(),
        )

    def _push_controls(self) -> None:
        self.engine.update_controls(self._current_controls())

    def _trigger_live_refresh(self, force: bool = False) -> None:
        node = self.node_combo.currentText()
        lat, lon = GLOBAL_NODES.get(node, (68.3607, -133.5238))
        self.weather_worker.request_node(node, lat, lon, force=force)
        self._trigger_skyview_refresh(force=force)

    def _trigger_skyview_refresh(self, force: bool = False) -> None:
        node = self.node_combo.currentText()
        lat, lon = GLOBAL_NODES.get(node, (68.3607, -133.5238))
        zoom = self.zoom_spin.value()
        basemap = str(self.basemap_combo.currentData())
        self.skyview_worker.request_view(node, lat, lon, zoom, basemap, force=force)

    def _on_node_changed(self, _name: str) -> None:
        self._push_controls()
        self._trigger_live_refresh(force=False)

    def _on_add_custom_node(self) -> None:
        dlg = CustomNodeDialog(self)
        if dlg.exec() == QDialog.DialogCode.Accepted:
            raw_name = dlg.name_edit.text().strip().upper().replace(" ", "_") or "CUSTOM_LOC"
            lat = dlg.lat_spin.value()
            lon = dlg.lon_spin.value()
            self.engine.register_custom_node(raw_name, lat, lon)
            if self.node_combo.findText(raw_name) < 0:
                self.node_combo.addItem(raw_name)
            self.node_combo.setCurrentText(raw_name)
            self.map_nodes_scatter.setData(
                x=[v[1] for v in GLOBAL_NODES.values()], y=[v[0] for v in GLOBAL_NODES.values()]
            )
            self._append_log(f"Added custom locality {raw_name} ({lat:.4f}, {lon:.4f})")

    def _on_connect_api(self) -> None:
        self.api_status_lbl.setText("Verifying key & model...")
        self.ai_worker.configure_client_async(
            self.api_key_edit.text(), self.model_combo.currentText(), verify=True
        )

    def _on_load_tles(self) -> None:
        dlg = TleLoaderDialog(self._current_tles, self)
        if dlg.exec() == QDialog.DialogCode.Accepted:
            parsed = dlg.parsed_triplets()
            if not parsed:
                QMessageBox.warning(self, "Invalid TLEs", "No valid 3-line TLE sets found.")
                return
            self._current_tles = parsed
            names = self.engine.replace_satellites(parsed)
            self.sat_combo.blockSignals(True)
            self.sat_combo.clear()
            self.sat_combo.addItem("AUTO_MAX_EL")
            self.sat_combo.addItems(names)
            self.sat_combo.blockSignals(False)
            self._push_controls()

    def _on_toggle_run(self, checked: bool) -> None:
        self.engine.set_paused(not checked)
        self.btn_run.setText("RUNNING (Click to Pause)" if checked else "PAUSED (Click to Resume)")

    def _on_toggle_radar_loop(self, playing: bool) -> None:
        if playing:
            self._radar_play_timer.start(650)
            self.btn_radar_play.setText("Pause Loop")
        else:
            self._radar_play_timer.stop()
            self.btn_radar_play.setText("Play Loop")

    def _step_radar_frame(self) -> None:
        self.skyview_canvas.set_frame_index(self.skyview_canvas._frame_idx + 1)
        ts_str, dbz = self.skyview_canvas.current_frame_info()
        self.engine.set_radar_meta(ts_str, dbz)

    def _on_save_skyview_png(self) -> None:
        path, _ = QFileDialog.getSaveFileName(self, "Save Doppler SkyView", "skyview_doppler.png", "PNG Files (*.png)")
        if path:
            pix = self.skyview_canvas.grab()
            if pix.save(path, "PNG"):
                self._append_log(f"Saved SkyView image to {path}")

    def _on_export_csv(self) -> None:
        self.persister.request_flush()
        out_path, _ = QFileDialog.getSaveFileName(self, "Export Telemetry CSV", "polar_omega_v6_export.csv", "CSV Files (*.csv)")
        if not out_path:
            return
        try:
            conn = sqlite3.connect(self._db_path)
            cur = conn.execute(f"SELECT {', '.join(PACKET_FIELDS)} FROM polar_telemetry_stream ORDER BY id ASC")
            rows = cur.fetchall()
            conn.close()
            with Path(out_path).open("w", newline="", encoding="utf-8") as fh:
                writer = csv.writer(fh)
                writer.writerow(PACKET_FIELDS)
                writer.writerows(rows)
            self._append_log(f"Exported {len(rows)} rows to {out_path}")
        except Exception as exc:
            QMessageBox.warning(self, "Export Failed", str(exc))

    # --- SLOTS ---
    @pyqtSlot(bool, str)
    def _on_auth_status(self, ok: bool, msg: str) -> None:
        color = "#45ff9e" if ok else "#ffad60"
        self.api_status_lbl.setStyleSheet(f"color:{color}; font-size:10px;")
        self.api_status_lbl.setText(msg)
        self._append_log(f"[AI Auth] {msg}")

    @pyqtSlot(str, float, float, str)
    def _on_ai_advice(self, summary: str, duty_shift: float, wc_delta_c: float, badge: str) -> None:
        self._ai_badge = badge
        self.engine.set_ai_result(summary, duty_shift, wc_delta_c)
        self._append_log(f"[{badge}] shift={duty_shift:+.4f} wcΔ={wc_delta_c:+.2f}C | {summary}")

    @pyqtSlot(object)
    def _on_weather_ready(self, obs: LiveWeatherObs) -> None:
        self.engine.set_live_weather(obs)
        cond = WMO_CODES.get(obs.weather_code, f"WMO {obs.weather_code}")
        self.wx_summary_lbl.setText(f"{obs.node_name}\n({obs.lat:.3f}, {obs.lon:.3f})\n{cond} · {obs.fetched_utc}")
        rows = [
            ("Temp (2m)", f"{obs.temp_c:.1f} °C"),
            ("Apparent", f"{obs.apparent_c:.1f} °C"),
            ("Dew Point", f"{obs.dew_point_c:.1f} °C"),
            ("Rel. Humidity", f"{obs.rh_pct:.0f} %"),
            ("Pressure MSL", f"{obs.pressure_msl_hpa:.1f} hPa"),
            ("Cloud Cover", f"{obs.cloud_cover_pct:.0f} %"),
            ("Wind Speed", f"{obs.wind_speed_kmh:.1f} km/h"),
            ("Wind Dir", f"{obs.wind_dir_deg:.0f}°"),
            ("Precipitation", f"{obs.precip_mm:.2f} mm"),
            ("Snowfall", f"{obs.snowfall_cm:.2f} cm"),
        ]
        for r, (k, v) in enumerate(rows):
            self.wx_table.setItem(r, 0, QTableWidgetItem(k))
            self.wx_table.setItem(r, 1, QTableWidgetItem(v))

    @pyqtSlot(object)
    def _on_skyview_ready(self, bundle: SkyViewBundle) -> None:
        self.skyview_canvas.set_bundle(bundle)
        self.skyview_status_lbl.setText(bundle.status_text)
        ts_str, dbz = self.skyview_canvas.current_frame_info()
        self.engine.set_radar_meta(ts_str, dbz)

    @pyqtSlot(str)
    def _append_log(self, msg: str) -> None:
        ts = datetime.now(timezone.utc).strftime("%H:%M:%S")
        self.log_view.appendPlainText(f"[{ts}Z] {msg}")

    @pyqtSlot(object)
    def _on_cycle_ready(self, bundle: CycleBundle) -> None:
        self._last_bundle = bundle
        pk = bundle.packet
        self._last_sat_snaps = bundle.sat_snapshots
        self._wc_trend.append(pk.arctic_wind_chill_c)
        self._grey_trend.append(pk.sky_grey_opacity_pct)

        # KPI cards
        self.kpi_labels[0][0].setText(f"{pk.arctic_wind_chill_c:.1f} °C")
        self.kpi_labels[0][1].setText(f"Amb {pk.ambient_temp_c:.1f} °C | {pk.data_source_mode}")
        self.kpi_labels[1][0].setText(f"{pk.dew_point_c:.1f} °C")
        self.kpi_labels[1][1].setText(f"RH {pk.atmospheric_moisture_rh:.0f}% | VP {pk.vapor_pressure_hpa:.2f} hPa")
        self.kpi_labels[2][0].setText(f"{pk.sky_grey_opacity_pct:.1f} %")
        self.kpi_labels[2][1].setText(f"OD {pk.cloud_optical_depth:.2f} | {pk.barometric_pressure_hpa:.0f} hPa")
        self.kpi_labels[3][0].setText(f"{pk.radar_dbz_est:.1f} dBZ")
        self.kpi_labels[3][1].setText(f"Frame {pk.radar_frame_utc}")
        self.kpi_labels[4][0].setText(pk.satellite_identifier[:13])
        self.kpi_labels[4][1].setText(f"El {pk.topocentric_elevation:+.1f}° | Δf {pk.doppler_shift_khz:+.2f} kHz")
        self.kpi_labels[5][0].setText(f"Ω {pk.omega_acid_complexity:.1f}")
        self.kpi_labels[5][1].setText(f"132={pk.algo_132_em_yy_4dd:.1f} | D={pk.transistor_duty_ratio:.3f}")
        self.kpi_labels[6][0].setText(f"{pk.forecast_24h_wc_c:.1f} / {pk.forecast_72h_wc_c:.1f}°C")
        self.kpi_labels[6][1].setText(f"AI: {self._ai_badge} | FSPL {pk.fspl_db:.0f} dB")

        # Update Doppler SkyView overlay live
        self.skyview_canvas.update_live_telemetry(
            pk.node_location,
            pk.arctic_wind_chill_c,
            pk.wind_dir_deg,
            pk.wind_speed_kmh,
            pk.sky_grey_opacity_pct,
            float(self.dial_cold_bias.value()),
            bundle.sat_snapshots,
        )

        # DSP tab
        for i in range(3):
            self.osc_curves[i].setData(bundle.t_axis, bundle.ch_preview[i])
        self.gate_curve.setData(bundle.t_axis, (bundle.gate_wave - 0.5) * 1.5)
        self.psd_curve.setData(bundle.freqs, bundle.psd_db)
        self.rms_bars.setOpts(height=bundle.ch_rms)

        # Sky Radar + Ground Track tab
        spots = []
        for lbl in self.radar_sat_labels:
            self.radar_plot.removeItem(lbl)
        self.radar_sat_labels.clear()
        sat_lons, sat_lats = [], []
        palette = ["#45ff9e", "#62d8ff", "#ffbe4f", "#ff77a9", "#b794f4"]
        for idx, sat in enumerate(bundle.sat_snapshots):
            r_pos = 90.0 - max(0.0, sat.alt_deg)
            az_r = math.radians(sat.az_deg)
            rx = r_pos * math.sin(az_r)
            ry = r_pos * math.cos(az_r)
            col = palette[idx % len(palette)] if sat.alt_deg >= 0.0 else "#f56565"
            spots.append({"pos": (rx, ry), "brush": col})
            ti = pg.TextItem(f"{sat.name[:8]} ({sat.alt_deg:+.0f}°)", color=col, anchor=(0, 1))
            ti.setPos(rx + 2, ry + 2)
            self.radar_plot.addItem(ti)
            self.radar_sat_labels.append(ti)

            sat_lons.append(sat.sub_lon)
            sat_lats.append(sat.sub_lat)
            if sat.name not in self.map_track_curves:
                self.map_track_curves[sat.name] = self.map_plot.plot(pen=pg.mkPen(palette[idx % len(palette)], width=1.4))
            self.map_track_curves[sat.name].setData(sat.track_lons, sat.track_lats, connect="finite")
        self.radar_sat_scatter.setData(spots)
        self.map_sat_scatter.setData(x=sat_lons, y=sat_lats)

        # Long-Term Forecast tab
        fc = bundle.forecast
        self.fc_low_curve.setData(fc.hours, fc.wc_low)
        self.fc_high_curve.setData(fc.hours, fc.wc_high)
        self.fc_med_curve.setData(fc.hours, fc.wc_median)
        if fc.live_hours.size > 0:
            self.fc_live_curve.setData(fc.live_hours, fc.live_wc)
        else:
            self.fc_live_curve.clear()
        self.fc_grey_curve.setData(fc.hours, fc.grey_proj)
        self.fc_om_curve.setData(fc.hours, fc.omega_proj)

        # Pass table tab
        self.pass_table.setRowCount(len(bundle.sat_snapshots))
        for r, sat in enumerate(bundle.sat_snapshots):
            vals = (
                sat.name,
                f"{sat.sub_lat:.3f}",
                f"{sat.sub_lon:.3f}",
                f"{sat.alt_deg:+.2f}",
                f"{sat.az_deg:.1f}",
                f"{sat.range_km:.1f}",
                f"{sat.doppler_khz:+.3f}",
                f"{sat.fspl_db:.2f}",
            )
            for c, val in enumerate(vals):
                item = QTableWidgetItem(val)
                if c == 3 and sat.alt_deg >= 0.0:
                    item.setForeground(QColor("#45ff9e"))
                self.pass_table.setItem(r, c, item)

        # JSON preview in diagnostics tab
        self.json_preview.setPlainText(
            json.dumps({f: getattr(pk, f) for f in PACKET_FIELDS}, indent=2)
        )

    def closeEvent(self, event) -> None:
        self._radar_play_timer.stop()
        self._wx_refresh_timer.stop()
        self.engine.stop()
        self.weather_worker.stop()
        self.skyview_worker.stop()
        self.ai_worker.stop()
        self.persister.stop()
        super().closeEvent(event)


def parse_args() -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="POLAR-AERO OMEGA Telemetry & Doppler SkyView Workbench v6")
    ap.add_argument("--db", default=DEFAULT_DB_PATH)
    ap.add_argument("--log", default=DEFAULT_LOG_PATH)
    ap.add_argument("--jsonl", default=DEFAULT_JSONL_PATH)
    ap.add_argument("--udp-host", default=DEFAULT_UDP_HOST)
    ap.add_argument("--udp-port", type=int, default=DEFAULT_UDP_PORT)
    ap.add_argument("--model", default=DEFAULT_GEMINI_MODEL)
    ap.add_argument("--api-key", default="")
    return ap.parse_args()


def main() -> int:
    pg.setConfigOptions(antialias=True, background="#0c1219", foreground="#b8cde0")
    app = QApplication(sys.argv)
    app.setStyleSheet(DARK_QSS)
    win = MainWindow(parse_args())
    win.show()
    return app.exec()


if __name__ == "__main__":
    raise SystemExit(main())

