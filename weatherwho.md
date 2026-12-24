# POLAR-AERO OMEGA v6 — Live Doppler SkyView & Ice-Horizon Workbench

> **Interactive desktop telemetry workbench fusing real public weather observations, live composite Doppler radar imagery, WGS84 orbital satellite ephemeris, multi-channel DSP synthesis, and optional AI-assisted forecasting.**

[![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![GUI: PyQt6](https://img.shields.io/badge/GUI-PyQt6%20%2B%20PyQtGraph-41CD52)](https://pypi.org/project/PyQt6/)
[![Live Data: Open-Meteo + RainViewer](https://img.shields.io/badge/Live%20Feeds-Open--Meteo%20%7C%20RainViewer-00AEEF)](#live-data-feeds--caching)
[![License Notice](https://img.shields.io/badge/Scope-Simulation%20%26%20Visualization-orange)](#scope--circumference-what-it-is-and-is-not)

---

## 🌐 Languages / Idiomas / Langues / Sprachen / 语言 / 言語 / Idiomas

| Language | Jump to Section |
| :--- | :--- |
| 🇬🇧 **English** (Full Reference Manual) | [English Documentation](#english) |
| 🇪🇸 **Español** | [Documentación en Español](#español) |
| 🇫🇷 **Français** | [Documentation en Français](#français) |
| 🇩🇪 **Deutsch** | [Deutsche Dokumentation](#deutsch) |
| 🇨🇳 **中文 (简体)** | [简体中文文档](#中文-简体) |
| 🇯🇵 **日本語** | [日本語ドキュメント](#日本語) |
| 🇧🇷 **Português** | [Documentação em Português](#português) |

---

<a id="english"></a>

## 🇬🇧 English — Complete Reference Manual

### 1. Scope & Circumference (What It Is and Is Not)

**POLAR-AERO OMEGA v6** sits at the boundary between **real-world public meteorological / orbital observation** and **interactive synthetic RF/weather-bias simulation**. Understanding that boundary is essential before interpreting any readout:

| Domain | Status in v6 | What Actually Happens |
| :--- | :--- | :--- |
| **Surface Weather & 7-Day Forecast** | **REAL** (when `Live Open-Meteo` is enabled) | Fetches live 2 m temperature, apparent temperature, dew point, RH, MSL pressure, cloud cover, 10 m wind speed/direction, precipitation, snowfall, WMO weather code, and 168-hour forecasts from Open-Meteo. |
| **Composite Doppler Radar Imagery** | **REAL** (within RainViewer coverage) | Downloads up to 6 recent past composite radar frames (Universal Blue scheme + snow band, `z <= 7`) from RainViewer and overlays them pixel-aligned onto NASA GIBS Blue Marble or darkened OpenStreetMap tiles. |
| **Satellite Tracking & Doppler Shift** | **REAL physics on loaded TLEs** | Uses Skyfield WGS84 propagation (`EarthSatellite`, built-in timescale) to compute real sub-satellite lat/lon, topocentric azimuth/elevation, slant range, carrier Doppler shift, and free-space path loss (FSPL). Default bundled TLEs have a fixed epoch (`26085`) and should be updated via **TLEs** for exact current passes. |
| **Cold-As-Ice Emitter Dials & Plume** | **SIMULATED** | Applies mathematical offsets (`Cryo Bias`, `Temp Off`, `Grey Bias`, `RH Bias`, `Press Δ`) and draws a synthetic downwind reflectivity plume on the SkyView dome so polar stations outside ground radar coverage can still be modeled visually. |
| **21-Channel RF/Sensor Waveform & DSP** | **SIMULATED** | Generates a 21-channel synthetic signal tensor at 500 Hz modulated by simulated/live wind chill, radar dBZ estimate, sky opacity, pulse state (`IN`/`OUT`), and duty cycle, then applies real SciPy 4th-order Butterworth SOS filtering and Hann-windowed Welch PSD. |
| **AI Telemetry Analyst** | **HYBRID** | Sends a compact rolling window (up to 16 cycles) to the Google Gemini Interactions API (`google-genai >= 2.34.0`) for structured JSON advice, or seamlessly falls back to a deterministic local heuristic when offline or when no API key is set. |
| **Physical Weather Generation / Control** | **NOT POSSIBLE** | **This software cannot physically emit cold, ice, radio energy, or alter real-world weather in any locality.** It does not interface with physical antennas, transmitters, or weather hardware. |

#### Intended Use Cases ("Circumference")
* **Polar & High-Latitude Monitoring Workbench:** Visualize live surface conditions across Arctic, sub-Arctic, Antarctic, and coastal sites alongside custom coordinates (`-85°` to `+85°`).
* **Doppler Radar Visualization & Teaching:** Study composite radar tiling, Mercator alignment, reflectivity legends (10–60+ dBZ), rotating PPI sweep geometry, and wind-vector overlays.
* **Satellite Pass & RF Link Prototyping:** Experiment with carrier frequency offsets around `137.5 MHz` (APT/weather-sat band style), slant-range FSPL, antimeridian-split ground tracks, and Doppler shift calculations.
* **DSP & Telemetry Pipeline Engineering:** Test stateful SOS bandpass filters, Welch PSD estimation, multi-threaded PyQt6 architectures, SQLite WAL batch ingestion, JSONL logging, and local UDP telemetry consumers (`127.0.0.1:50505`).
* **Forecast Horizon Comparison:** Compare a local damped-trend + diurnal harmonic cold-horizon projection (`24h` / `72h` / `168h`) against live Open-Meteo hourly forecasts plus user-applied cryo biases.

---

### 2. Project Layout (`polar_omega_v6.py` → `main.py`)

If you saved the source file as `polar_omega_v6.py`, rename or copy it to `main.py` so every command below works directly:

```bash
# macOS / Linux
cp polar_omega_v6.py main.py

# Windows (PowerShell)
Copy-Item polar_omega_v6.py main.py
```

Recommended workspace layout after running:

```text
polar-aero-omega/
├── main.py                                 # Application entry point (v6 source)
├── README.md                               # This multi-language manual
├── polar_arctic_omega_telemetry_v6.db      # SQLite WAL telemetry database (auto-created)
├── polar_omega_communicator_v6.log         # Rotating text log (5 MB x 3 backups)
└── polar_omega_stream_v6.jsonl             # Append-only newline-delimited JSON stream

~/.polar_omega_v6_cache/                    # Shared HTTP disk cache (manifest, radar, map, weather)
```

---

### 3. Requirements & Installation

* **Python:** `3.10+` (uses PEP 604 union types and modern type annotations).
* **OS:** Windows 10/11, macOS 12+, or Linux desktop with X11/Wayland.
* **Internet access:** Optional. Required only for live Open-Meteo weather, RainViewer radar, NASA GIBS/OSM basemaps, and Gemini API analysis. Without internet, synthetic mode + offline grid + local heuristic run cleanly.

```bash
# 1. Create and activate a virtual environment
python -m venv .venv

# macOS / Linux
source .venv/bin/activate

# Windows (PowerShell)
.venv\Scripts\Activate.ps1

# 2. Install required core packages
pip install numpy scipy skyfield PyQt6 pyqtgraph

# 3. Optional: Enable live Gemini Interactions API analysis
pip install "google-genai>=2.34.0" pydantic
```

> **Linux desktop note:** If PyQt6 complains about missing platform plugins (`xcb`), install the system library package for your distribution (e.g., `libxcb-cursor0` on Debian/Ubuntu) before launching `main.py`.

---

### 4. How to Run `main.py`

#### Standard Launch (GUI + Live Open-Meteo + RainViewer + Local Heuristic AI)
```bash
python main.py
```

#### Launch with Custom Paths, UDP Target & Gemini API Key
```bash
# Pass API key via environment variable (recommended — avoids shell history exposure)
export GEMINI_API_KEY="YOUR_API_KEY"
python main.py \
  --db custom_telemetry.db \
  --log custom_runtime.log \
  --jsonl custom_stream.jsonl \
  --udp-host 127.0.0.1 \
  --udp-port 50505 \
  --model gemini-4-hydrogen
```

```powershell
# Windows PowerShell equivalent
$env:GEMINI_API_KEY="YOUR_API_KEY"
python main.py --udp-port 50505 --model gemini-4-hydrogen
```

#### CLI Arguments Reference

| Flag | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `--db` | `str` | `polar_arctic_omega_telemetry_v6.db` | SQLite WAL database path for batched writes (`BATCH_SIZE = 10`). |
| `--log` | `str` | `polar_omega_communicator_v6.log` | Rotating file logger (`5 MB` max size, `3` backups). |
| `--jsonl` | `str` | `polar_omega_stream_v6.jsonl` | Append-only JSON Lines telemetry output file. |
| `--udp-host` | `str` | `127.0.0.1` | UDP destination IP/hostname for real-time JSON packet broadcasts. |
| `--udp-port` | `int` | `50505` | UDP destination port. |
| `--model` | `str` | `gemini-4-hydrogen` | Initial Gemini model preselected in the AI worker. |
| `--api-key` | `str` | `""` | Optional Gemini API key override. If empty, reads `GEMINI_API_KEY`, then `GOOGLE_API_KEY`. |

#### Listening to the Live UDP Telemetry Stream
While `main.py` is running with **UDP Bus** checked, receive live JSON packets in another terminal:

```bash
python -c "import socket; s=socket.socket(socket.AF_INET, socket.SOCK_DGRAM); s.bind(('127.0.0.1', 50505)); print('Listening on 50505...'); [print(s.recv(65535).decode()) for _ in iter(int, 1)]"
```

---

### 5. Complete UI & Operational Usage Guide

#### Left Control Dock (5 Cards)
1. **Enter Gemini API Key Here**
   * Paste your key (masked by default; toggle with **Show**).
   * Pick or type a model (`gemini-4-hydrogen`, `gemini-helium`, `gemini-2.5-flash`, or custom ID).
   * Click **Verify & Connect** — runs a lightweight async Interactions API probe (`max_output_tokens: 8`) without freezing the GUI. Leave blank to stay in `LOCAL` heuristic mode.
2. **Global Locality & Live Data**
   * **Locality Selector:** 10 built-in nodes (Arctic Inuvik, Svalbard, Alert, Tromsø, Vancouver, Reykjavik, Thule, McMurdo, Vostok, Yakutsk).
   * **`+Loc`:** Opens `CustomNodeDialog` to register any location (`Lat -85..85`, `Lon -180..180`) and immediately pulls its live weather and radar mosaic.
   * **`Live Open-Meteo`:** Switches between `LIVE_OM+BIAS` (real weather + emitter bias) and `SYNTHETIC`.
   * **`Auto-Cycle Nodes`:** Steps through all registered localities one per simulation cycle.
   * **`Refresh Radar & Weather`:** Forces cache bypass for the active locality.
   * **`TLEs`:** Opens `TleLoaderDialog` to paste fresh 3-line TLE sets (`Name` / `1 ...` / `2 ...`) from CelesTrak or Space-Track.
   * **`Sat`:** Select `AUTO_MAX_EL` (highest elevation satellite) or pin a specific satellite.
3. **Cold-As-Ice Emitter Dials (Simulation Bias)**
   * **Cryo Bias (`-40..20 °C`)** & **Temp Off (`-20..20 °C`):** Added to ambient temperature before wind-chill and Magnus dew-point calculations.
   * **Sim Wind (`0..120 km/h`):** Drives wind speed in `SYNTHETIC` mode (in `LIVE_OM+BIAS` mode, real Open-Meteo 10 m wind is used directly).
   * **Grey Bias (`-50..50 %`), RH Bias (`-40..40 %`), Press Δ (`-40..40 hPa`):** Biases applied to sky opacity, relative humidity, and sea-level pressure.
   * **Polar Gain (`0.2..4.0x`), Harmonic (`2..45 Hz`), Gate Freq (`1..40 Hz`):** Shapes the 21-channel synthetic DSP tensor.
4. **DSP / Duty / Forecast Settings**
   * **SOS Bandpass Enabled & Passband (`Hz`):** Rebuilds the 4th-order Butterworth SOS filter on the fly (`low: 0.2..100`, `high: 2..240`).
   * **Pulse Mode:** `AUTO` cycles `("IN", "OUT", "OUT", "IN")`; or lock `IN` / `OUT`.
   * **Manual Duty Override (`0.05..0.95`):** Overrides the opacity/AI auto-duty controller (rate-limited by `max_duty_slew = 0.04` per cycle).
   * **Carrier Δ (`-20..20 MHz`):** Offsets the nominal `137.5 MHz` RF link carrier for Doppler shift, wavelength, and FSPL math.
   * **Horizon:** `24h`, `72h`, or `168h (7d)`.
   * **Cadence (`200..5000 ms`):** Target cycle interval.
5. **Session & Persistence**
   * **RUNNING / PAUSED** toggle, **Run AI Now**, **Flush DB**, **Export CSV** (dumps SQLite table ordered by `id ASC`), and toggles for **AI Eval**, **UDP Bus**, and **SQLite Log**.

#### Right Workspace (KPI Strip + 6 Tabs)
* **7 Live KPI Cards:** Wind Chill, Dew/Vapor, Sky Opacity/OD, Doppler Radar dBZ estimate, Active Satellite (El/Doppler), Omega / `132` / Duty, and `24h / 72h` Forecast + AI mode badge.
* **Tab 1 — `Doppler SkyView (LIVE)`:** Circular radar dome compositing NASA GIBS Blue Marble / darkened OSM / offline grid + live RainViewer radar frames (`Play Loop` at 650 ms, `Next Frame`, `Radar α` opacity, `z2–z7` zoom, **Save PNG**) + toggleable PPI Sweep, Emitter Cold Plume, wind vector arrow, range rings (100 / 200 / 300 km), and live Skyfield satellite markers. Right sidebar shows raw Open-Meteo metrics.
* **Tab 2 — `Telemetry & DSP`:** Oscilloscope (Ch 0–2 + dashed Emitter Gate), Hann-windowed Welch PSD (Ch 0), and 21-channel RMS bar matrix.
* **Tab 3 — `Sky Radar & Ground Track`:** Polar Az/El sky radar alongside WGS84 antimeridian-split ground tracks (dotted polar circles at `±66.56°`).
* **Tab 4 — `Long-Term Forecast`:** Projected wind-chill median with uncertainty band, dashed **Live Open-Meteo + Bias** curve, sky grey opacity projection, and Omega complexity projection.
* **Tab 5 — `Pass Table`:** Real-time Sub-Lat, Sub-Lon, El, Az, Range (km), Doppler (kHz), and FSPL (dB) for every loaded satellite.
* **Tab 6 — `AI Log & Diagnostics`:** Rolling 400-line event log and formatted JSON snapshot of the latest `TelemetryPacket`.

---

### 6. Architecture, Live Data Feeds & Caching

Five decoupled `QThread` workers keep the GUI responsive:

1. **`WeatherFeedWorker`** → Queries `https://api.open-meteo.com/v1/forecast` (current + 7-day hourly UTC). Cached in memory (`180 s`), on disk (`180 s`), and auto-refreshed every 5 minutes.
2. **`DopplerSkyViewWorker`** → Queries `https://api.rainviewer.com/public/weather-maps.json` (`color=2` Universal Blue, `options=1_1` smoothed + snow, max zoom `7`, last `6` frames stitched 3×3 and cropped to `512×512`). Disk cache: manifest `300 s`, radar tiles `600 s`, NASA GIBS `30 days`, OSM tiles `7 days`.
3. **`SimulationEngine`** → Executes DSP tensor synthesis, Skyfield orbital propagation (96-minute track cached for 12 cycles per node), wind-chill/Magnus formulas, `compute_omega_and_132`, and multi-horizon forecast projection.
4. **`AIAnalystWorker`** → Maintains hot-swappable `genai.Client` using `client.interactions.create(...)` with flat `TelemetryAdvice` JSON schema (`summary`, `duty_shift`, `forecast_trend`, `projected_24h_wc_delta_c`).
5. **`PersistenceWorker`** → Owns SQLite (`PRAGMA journal_mode=WAL`, `synchronous=NORMAL`), JSONL file handle, rotating log handler, and UDP socket.

#### Key Math Formulas Implemented
* **Wind Chill (°C):** $T_{wc} = 13.12 + 0.6215\,T - 11.37\,V^{0.16} + 0.3965\,T\,V^{0.16}$ (for $T \le 10\,^\circ\text{C}$ and $V \ge 4.8\text{ km/h}$).
* **Magnus Dew Point & Vapor Pressure:** $a=17.625$, $b=243.04$.
* **Free-Space Path Loss (dB):** $\text{FSPL} = 20\log_{10}(d_{\text{km}}) + 20\log_{10}(f_{\text{MHz}}) + 32.44$.
* **Doppler Shift (kHz):** $\Delta f = -(v_r / c) \cdot f_{\text{MHz}} \cdot 1000$.
* **Synthetic Transforms:** `omega_acid_complexity` and `algo_132_em_yy_4dd` derived from 21-channel RMS, IQR (`x3`), dispersion ratio (`bc2x`), peak-to-peak (`bd`), gradient (`yy`), and 4th-order finite difference (`d4`).

---

### 7. SQLite Schema & Quick Query

Table **`polar_telemetry_stream`** (indexed by `idx_polar_v6_ts_node` on `(utc_timestamp, node_location)`) stores `id` plus 39 typed columns (`utc_timestamp`, `node_location`, `data_source_mode`, `antenna_pulse_state`, `profile_tag`, `satellite_identifier`, orbital fields, weather/wind/dew-point fields, `radar_frame_utc`, `radar_dbz_est`, RF fields, DSP metrics, `omega_acid_complexity`, `algo_132_em_yy_4dd`, `forecast_24h_wc_c`, `forecast_72h_wc_c`, `ai_learning_summary`, `ai_recommended_duty_shift`).

```bash
python -c "import sqlite3; c=sqlite3.connect('polar_arctic_omega_telemetry_v6.db'); print(c.execute('SELECT utc_timestamp, node_location, data_source_mode, arctic_wind_chill_c, radar_dbz_est FROM polar_telemetry_stream ORDER BY id DESC LIMIT 5').fetchall())"
```

---

### 8. Operational Caveats & Troubleshooting

* **Blank radar at extreme latitudes:** RainViewer aggregates ground-based Doppler radars. Stations like `ARCTIC_ALERT_NUNAVUT`, `GREENLAND_THULE_ICE`, `ANTARCTIC_MCMURDO_RIDGE`, and `ANTARCTIC_VOSTOK_PLATEAU` sit outside physical radar domes; they still render live Open-Meteo metrics, basemaps, satellite overlays, and the synthetic plume. Try **`PACIFIC_VANCOUVER_COAST`** or **`ATLANTIC_REYKJAVIK_FJORD`** to see active reflectivity bands immediately.
* **Approximate dBZ reading:** `estimate_mean_dbz_near_center()` estimates reflectivity from rendered Universal Blue pixel luminance near the center crop—it is an indicator, not calibrated raw NEXRAD/Level-II radar reflectivity.
* **Clear cache:** Delete `~/.polar_omega_v6_cache/` if tiles become stale or corrupted.
* **Gemini error / offline:** Check `AI Log & Diagnostics`. Invalid keys, missing `google-genai`, or network blocks gracefully switch to `LOCAL` heuristic without interrupting plotting or persistence.
* **Data Attribution:** Radar: **RainViewer** (`rainviewer.com`) · Weather: **Open-Meteo** (CC BY 4.0) · Basemaps: **NASA GIBS** & **© OpenStreetMap contributors**.

---

<a id="español"></a>

## 🇪🇸 Español — Manual de Uso y Alcance

### Alcance y Límites ("Qué es y qué no es")
**POLAR-AERO OMEGA v6** es un entorno de escritorio en PyQt6 que combina **datos públicos reales** (clima actual y pronóstico de 7 días de **Open-Meteo**, imágenes compuestas de radar Doppler de **RainViewer** sobre **NASA GIBS** u **OpenStreetMap**, y propagación orbital **Skyfield WGS84**) con **simulación sintética** (diales *Cold-As-Ice Emitter*, forma de onda RF/acústica de 21 canales y análisis heurístico/Gemini).

> **Importante:** Este programa **no emite energía física, ni produce frío o hielo, ni modifica el clima real** en ninguna localidad. Solo visualiza observaciones reales y modela sesgos de simulación e ingeniería DSP/RF.

### Instalación y Ejecución de `main.py`
Renombra `polar_omega_v6.py` a `main.py`, instala las dependencias y ejecútalo:

```bash
cp polar_omega_v6.py main.py
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\Activate.ps1
pip install numpy scipy skyfield PyQt6 pyqtgraph
# Opcional para IA en vivo (sin esto usa heurística local):
pip install "google-genai>=2.34.0" pydantic

# Ejecución estándar
python main.py

# Con clave de Gemini y puertos personalizados
export GEMINI_API_KEY="TU_CLAVE"
python main.py --db telemetria.db --udp-host 127.0.0.1 --udp-port 50505 --model gemini-4-hydrogen
```

### Parámetros CLI y Variables
`--db` (`polar_arctic_omega_telemetry_v6.db`), `--log` (`polar_omega_communicator_v6.log`), `--jsonl` (`polar_omega_stream_v6.jsonl`), `--udp-host` (`127.0.0.1`), `--udp-port` (`50505`), `--model` (`gemini-4-hydrogen`), `--api-key` (alternativa a `GEMINI_API_KEY` / `GOOGLE_API_KEY`).

### Uso de la Interfaz
* **Panel izquierdo:** Tarjeta **Enter Gemini API Key Here** (verificación asíncrona), selector de 10 nodos globales + botón **`+Loc`** para coordenadas propias (`-85°` a `+85°`), carga de TLEs de 3 líneas (**TLEs**), 9 diales de sesgo (*Cryo Bias*, *Temp Off*, *Sim Wind*, *Grey Bias*, *RH Bias*, *Press Δ*, *Polar Gain*, *Harmonic*, *Gate Freq*), filtro paso banda SOS (`0.2–240 Hz`), modo de pulso (`AUTO`/`IN`/`OUT`), horizonte (`24h`/`72h`/`168h`), **Export CSV** y controles de sesión.
* **Pestaña `Doppler SkyView (LIVE)`:** Mapa circular con radar real RainViewer (máximo `z7`, últimos 6 fotogramas, reproducción en bucle cada `650 ms`, control de opacidad, **Save PNG**), barrido PPI, vector de viento, pluma sintética y satélites con desplazamiento Doppler.
* **Resto de pestañas:** `Telemetry & DSP` (osciloscopio, PSD Welch, matriz RMS de 21 canales), `Sky Radar & Ground Track` (radar polar + trazas WGS84 divididas en el antimeridiano), `Long-Term Forecast` (proyección amortiguada + curva real de Open-Meteo), `Pass Table` y `AI Log & Diagnostics`.

### Notas Operativas y Caché
Los tiles y respuestas se guardan en `~/.polar_omega_v6_cache/` para respetar los límites de uso. En latitudes extremas (Alert, Thule, McMurdo, Vostok) no hay cobertura de radar terrestre RainViewer; prueba **`PACIFIC_VANCOUVER_COAST`** o **`ATLANTIC_REYKJAVIK_FJORD`** para ver reflectividad en vivo. En modo `LIVE_OM+BIAS`, el viento proviene de Open-Meteo (`Sim Wind` actúa en modo `SYNTHETIC`).

---

<a id="français"></a>

## 🇫🇷 Français — Guide Complet d'Utilisation et Portée

### Portée et Limites
**POLAR-AERO OMEGA v6** réunit des **données publiques réelles** (observations et prévisions à 7 jours **Open-Meteo**, tuiles radar Doppler composites **RainViewer** alignées sur **NASA GIBS Blue Marble** ou **OpenStreetMap** sombre, et calcul d'éphémérides **Skyfield WGS84**) et une **simulation interactive synthétique** (molettes *Cold-As-Ice Emitter*, tenseur DSP 21 canaux à 500 Hz, analyse Gemini avec repli heuristique local).

> **Avertissement :** Ce logiciel **ne génère ni froid, ni glace, ni ondes physiques** et ne contrôle aucun équipement météorologique réel.

### Installation et Lancement de `main.py`
```bash
cp polar_omega_v6.py main.py
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\Activate.ps1
pip install numpy scipy skyfield PyQt6 pyqtgraph
# Optionnel pour l'API Google GenAI Interactions :
pip install "google-genai>=2.34.0" pydantic

python main.py
# Exemple avancé
GEMINI_API_KEY="VOTRE_CLE" python main.py --udp-port 50505 --model gemini-4-hydrogen
```

### Options CLI
`--db`, `--log`, `--jsonl`, `--udp-host` (`127.0.0.1`), `--udp-port` (`50505`), `--model` (`gemini-4-hydrogen`), `--api-key` (ou variables d'environnement `GEMINI_API_KEY` / `GOOGLE_API_KEY`).

### Fonctionnalités Principales
* **6 onglets :** `Doppler SkyView (LIVE)` (boucle radar `z2–z7`, opacité, export PNG, balayage PPI, satellites Skyfield), `Telemetry & DSP` (oscilloscope, PSD Welch, RMS 21 canaux), `Sky Radar & Ground Track` (traces WGS84 coupées à l'antiméridien), `Long-Term Forecast` (`24h / 72h / 168h` superposé à Open-Meteo), `Pass Table` (élévation, azimut, Doppler kHz, FSPL dB), `AI Log & Diagnostics`.
* **Localités & TLE :** 10 stations prédéfinies + ajout via **`+Loc`** et chargement de TLE à 3 lignes via **`TLEs`**.
* **Persistance & Cache :** Base SQLite WAL (`polar_telemetry_stream`, lots de 10 lignes), flux JSONL, journaux rotatifs (`5 Mo × 3`), diffusion UDP JSON, et cache disque sous `~/.polar_omega_v6_cache/`. Les zones polaires isolées hors portée radar affichent la météo réelle et le panache simulé ; utilisez `PACIFIC_VANCOUVER_COAST` ou `ATLANTIC_REYKJAVIK_FJORD` pour observer des précipitations radar actives.

---

<a id="deutsch"></a>

## 🇩🇪 Deutsch — Nutzungshandbuch und Einsatzbereich

### Zweck und Grenzen
**POLAR-AERO OMEGA v6** kombiniert **echte öffentliche Datenquellen** (**Open-Meteo** Live-Wetter & 7-Tage-Prognose, **RainViewer** Doppler-Kompositradar auf **NASA GIBS** oder abgedunkeltem **OpenStreetMap**, **Skyfield WGS84**-Satellitenbahnen) mit einer **synthetischen Telemetrie- und DSP-Simulation** (21 Kanäle bei 500 Hz, *Cold-As-Ice Emitter*-Bias-Regler, optionale Gemini-Auswertung).

> **Hinweis:** Die Software **erzeugt weder reales Wetter noch Kälte oder Eis** und steuert keine physische Funk- oder Wetterhardware.

### Installation & Start von `main.py`
```bash
cp polar_omega_v6.py main.py
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\Activate.ps1
pip install numpy scipy skyfield PyQt6 pyqtgraph
# Optional für Live-KI-Analyse:
pip install "google-genai>=2.34.0" pydantic

python main.py
# Mit benutzerdefinierten Optionen
GEMINI_API_KEY="DEIN_KEY" python main.py --db arctic.db --udp-port 50505 --model gemini-4-hydrogen
```

### Bedienung & Komponenten
* **Steuerleiste links:** API-Schlüssel-Karte (**Verify & Connect**), 10 globale Standorte + **`+Loc`** (eigene Lat/Lon `-85°..85°`), **`TLEs`**-Import (3-Zeilen-Format), 9 Bias-Drehregler, Butterworth-SOS-Bandpassfilter (`0.2–240 Hz`), Duty-Cycle-Steuerung, CSV-Export sowie Schalter für `Live Open-Meteo`, `AI Eval`, `UDP Bus` und `SQLite Log`.
* **6 Arbeitsbereiche:** `Doppler SkyView (LIVE)` (bis zu 6 aktuelle Radar-Frames, `z2–z7`, Schleife `650 ms`, Deckkraft, PNG-Export, PPI-Sweep), `Telemetry & DSP` (Oszilloskop, Welch-PSD, 21-Kanal-RMS), `Sky Radar & Ground Track`, `Long-Term Forecast` (`24h / 72h / 168h` inkl. Open-Meteo-Overlay), `Pass Table` und `AI Log & Diagnostics`.
* **Speicherung & Cache:** SQLite-WAL-Tabelle `polar_telemetry_stream`, JSONL, rotierende Logs (`5 MB × 3`), UDP (`127.0.0.1:50505`) und Cache in `~/.polar_omega_v6_cache/`. Polarstationen ohne Bodenradar zeigen Live-Wetterdaten und die simulierte Wolkenfahne; für echtes Niederschlagsradar eignen sich z. B. `PACIFIC_VANCOUVER_COAST` oder `ATLANTIC_REYKJAVIK_FJORD`.

---

<a id="中文-简体"></a>

## 🇨🇳 中文 (简体) — 完整使用说明与功能边界

### 定位与用途边界（能做什么 / 不能做什么）
**POLAR-AERO OMEGA v6** 是一个基于 PyQt6 的桌面遥测与雷达可视化工作台，将**真实公开数据**与**合成仿真模型**结合在一起：

* **真实数据部分：** **Open-Meteo** 实时地表气象与 7 天逐小时预报、**RainViewer** 公共多普勒雷达拼图（Universal Blue 配色 + 降雪区分，缩放上限 `z7`，叠加于 **NASA GIBS** 或暗色 **OpenStreetMap** 底图）以及 **Skyfield WGS84** 轨道星历、多普勒频移与自由空间路径损耗（FSPL）计算。
* **仿真模拟部分：** 左侧 9 个 *Cold-As-Ice Emitter* 旋钮仅为温度/风寒/云量/湿度/气压的**数学偏置**；21 通道 500 Hz 信号张量、PPI 合成冷羽流和 `omega / 132` 指标均用于 DSP 算法测试与可视化研究。
* **明确声明：** 本软件**无法在现实世界中发射冷气、制造冰雪或改变任何地区的实际天气**，也不连接任何物理气象设备。

### 安装与运行 `main.py`
```bash
# 将 polar_omega_v6.py 重命名或复制为 main.py
cp polar_omega_v6.py main.py

python -m venv .venv
source .venv/bin/activate          # Windows PowerShell: .venv\Scripts\Activate.ps1
pip install numpy scipy skyfield PyQt6 pyqtgraph

# 可选：启用 Google Gemini Interactions API 实时分析（未安装或未填密钥自动回退至本地启发式）
pip install "google-genai>=2.34.0" pydantic

# 默认启动
python main.py

# 指定环境变量、数据库和 UDP 端口
export GEMINI_API_KEY="你的API密钥"
python main.py --db custom.db --udp-host 127.0.0.1 --udp-port 50505 --model gemini-4-hydrogen
```

### 主要 CLI 参数与界面用法
* **CLI 参数：** `--db`（SQLite WAL 数据库）、`--log`（轮转日志 5 MB × 3）、`--jsonl`（逐行 JSON 流）、`--udp-host` / `--udp-port`（默认 `127.0.0.1:50505`）、`--model`（默认 `gemini-4-hydrogen`）、`--api-key`（或通过 `GEMINI_API_KEY` / `GOOGLE_API_KEY` 传入）。
* **6 大功能标签页：** `Doppler SkyView (LIVE)`（实时雷达帧循环播放、透明度调节、PNG 导出、PPI 扫描线、卫星投影）、`Telemetry & DSP`（示波器、Hann 窗 Welch PSD、21 通道 RMS 柱状图）、`Sky Radar & Ground Track`（方位/仰角极坐标 + 跨日界线分段地面轨迹）、`Long-Term Forecast`（24h/72h/168h 预测曲线叠加 Open-Meteo 实时预报）、`Pass Table` 与 `AI Log & Diagnostics`。
* **自定义地点与卫星：** 内置 10 个全球站点，点击 **`+Loc`** 可添加任意纬度（`-85° ~ 85°`）/经度；点击 **`TLEs`** 可粘贴最新三行轨道根数。
* **缓存与覆盖说明：** 缓存位于 `~/.polar_omega_v6_cache/`。高纬度极地站点（如 Alert、Vostok、McMurdo）不在地面多普勒雷达覆盖区内，建议选择 **`PACIFIC_VANCOUVER_COAST`** 或 **`ATLANTIC_REYKJAVIK_FJORD`** 查看实时降水回波。`LIVE_OM+BIAS` 模式下风速直接采用 Open-Meteo 实测风速。

---

<a id="日本語"></a>

## 🇯🇵 日本語 — 利用ガイドと適用範囲

### 適用範囲と制約
**POLAR-AERO OMEGA v6** は、**公開実データ**（**Open-Meteo** の現在気象・7日間時間別予報、**RainViewer** のドップラーレーダー合成画像、**NASA GIBS / OpenStreetMap** 背景地図、**Skyfield WGS84** 軌道計算）と、**合成シミュレーション**（*Cold-As-Ice Emitter* バイアス調整、21ch/500Hz DSP 波形、Gemini API またはローカルヒューリスティック解析）を統合した PyQt6 デスクトップツールです。

> **重要：** 本ソフトウェアは**実際の気象を発生・操作したり、物理的な冷気・氷を放出したりするものではありません**。観測可視化・DSP実験・リンク試算用のシミュレーターです。

### インストールおよび `main.py` の実行方法
```bash
cp polar_omega_v6.py main.py
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\Activate.ps1
pip install numpy scipy skyfield PyQt6 pyqtgraph
# 任意（Gemini Interactions API 連携用）：
pip install "google-genai>=2.34.0" pydantic

# 起動
python main.py

# 環境変数・CLIオプション指定例
GEMINI_API_KEY="YOUR_KEY" python main.py --db polar_v6.db --udp-port 50505 --model gemini-4-hydrogen
```

### 主な機能・タブ・注意点
* **左パネル：** Gemini API キー設定カード（非同期検証）、10か所のグローバル地点＋**`+Loc`** カスタム地点登録（緯度 `-85°..85°`）、**`TLEs`** 3行形式インポート、9個のバイアスダイヤル、Butterworth SOS バンドパス設定、CSV エクスポート、UDP/SQLite 切替。
* **6つのタブ：** `Doppler SkyView (LIVE)`（`z2–z7` 最大6フレーム再生・透過度・PNG保存・PPIスイープ）、`Telemetry & DSP`（オシロスコープ・Welch PSD・21ch RMS）、`Sky Radar & Ground Track`（極座標＋日付変更線分割軌道）、`Long-Term Forecast`（`24h / 72h / 168h` 予測と Open-Meteo 比較）、`Pass Table`、`AI Log & Diagnostics`。
* **キャッシュと制限：** データは `~/.polar_omega_v6_cache/` にキャッシュされます。極地の基地（Alert・Thule・McMurdo・Vostok 等）は地上レーダー圏外のため、実レーダー映像の確認には `PACIFIC_VANCOUVER_COAST` や `ATLANTIC_REYKJAVIK_FJORD` をご利用ください。

---

<a id="português"></a>

## 🇧🇷 Português — Guia Completo de Uso e Escopo

### Escopo e Limitações
O **POLAR-AERO OMEGA v6** integra **dados públicos reais** (**Open-Meteo** em tempo real + previsão de 7 dias, imagens de radar Doppler **RainViewer** sobre **NASA GIBS** ou **OpenStreetMap** escuro, e propagação orbital **Skyfield WGS84**) com **simulação sintética DSP/RF** (controles de viés *Cold-As-Ice Emitter*, matriz de 21 canais a 500 Hz e análise via Gemini API ou heurística local).

> **Aviso:** Este aplicativo **não altera o clima real, não emite frio/gelo nem controla hardware atmosférico físico**. Ele existe para visualização meteorológica, simulação de sinais e estudo de enlaces orbitais.

### Instalação e Execução de `main.py`
```bash
cp polar_omega_v6.py main.py
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\Activate.ps1
pip install numpy scipy skyfield PyQt6 pyqtgraph
# Opcional para análise Gemini ao vivo:
pip install "google-genai>=2.34.0" pydantic

python main.py
# Com opções personalizadas
GEMINI_API_KEY="SUA_CHAVE" python main.py --udp-host 127.0.0.1 --udp-port 50505 --model gemini-4-hydrogen
```

### Resumo de Recursos
* **Entradas CLI:** `--db`, `--log`, `--jsonl`, `--udp-host`, `--udp-port` (`50505`), `--model` (`gemini-4-hydrogen`), `--api-key` (ou variáveis `GEMINI_API_KEY` / `GOOGLE_API_KEY`).
* **6 Abas:** `Doppler SkyView (LIVE)` (loop de até 6 quadros `z2–z7`, opacidade, exportação PNG, varredura PPI e satélites Skyfield), `Telemetry & DSP` (osciloscópio, PSD Welch, RMS 21 canais), `Sky Radar & Ground Track`, `Long-Term Forecast` (`24h / 72h / 168h` + curva Open-Meteo), `Pass Table` e `AI Log & Diagnostics`.
* **Localidades e Persistência:** 10 estações nativas + coordenadas personalizadas via **`+Loc`** e importação de TLEs via **`TLEs`**. Banco SQLite WAL (`polar_telemetry_stream`), JSONL, logs rotativos (`5 MB × 3`), transmissão UDP e cache em `~/.polar_omega_v6_cache/`. Para ver ecos de radar reais, teste `PACIFIC_VANCOUVER_COAST` ou `ATLANTIC_REYKJAVIK_FJORD`.

---

## Attributions & Third-Party Policies

* **Weather Data:** [Open-Meteo](https://open-meteo.com/) (CC BY 4.0)
* **Doppler Radar Composite Tiles:** [RainViewer](https://www.rainviewer.com/) (free-tier public maps API: Universal Blue scheme, `z <= 7`, past radar frames)
* **Basemap Imagery:** [NASA GIBS](https://earthdata.nasa.gov/gibs) (`BlueMarble_NextGeneration`) and **© OpenStreetMap contributors** (cached locally with custom `User-Agent`)
* **Optional AI Analytics:** Google Gemini Interactions API via `google-genai` & `pydantic`
* **Orbital Mechanics & DSP:** Skyfield, SciPy, NumPy, PyQt6, PyQtGraph
