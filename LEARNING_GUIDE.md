# Panduan Belajar & Arsitektur: Automated IHSG Market Data ETL & Volume Anomaly Screener

Selamat datang! Dokumen ini ditulis sebagai pendamping belajarmu dari sudut pandang **Senior Data Engineer**. Tujuannya bukan sekadar membuat kode "jalan", tetapi memastikan kamu paham **mengapa** setiap folder, tabel, query SQL, dan pola arsitektur dibuat seperti ini — sehingga kamu siap menjelaskannya dengan percaya diri saat wawancara kerja maupun menuliskannya di CV/GitHub portfolio.

---

## BAGIAN 1: Arsitektur & "The Why" (Alasan di Balik Desain)

### 1. Bedah Struktur Folder & File

Setiap file di project ini mengikuti prinsip **Separation of Concerns** (setiap modul hanya punya satu tanggung jawab utama):

| Folder / File | Peran Utama | Kenapa Dipisahkan? |
|---|---|---|
| `config/settings.yaml` | Menyimpan watchlist saham `.JK`, jendela backfill, ambang batas Data Quality, dan threshold Z-score. | Memisahkan **konfigurasi bisnis** dari kode program. Kamu bisa menambah emiten baru atau mengubah threshold Z-score tanpa mengedit Python/SQL. |
| `data/raw/` | **Bronze Layer (Landing Zone)** — menyimpan file JSON mentah per tanggal ingest (`data/raw/YYYY-MM-DD/BBCA.JK.json`). | Menyimpan "kebenaran mentah" dari sumber eksternal untuk auditabilitas dan kemampuan *replay* jika logika transformasi berubah. |
| `data/processed/` | **Silver/Gold Storage** — lokasi file database lokal SQLite (`ihsg_market.db`). | Memisahkan data mentah dari data terkurasi yang sudah divalidasi dan siap di-query. |
| `sql/schema.sql` | Definisi tabel SQLite (`dim_tickers`, `fact_daily_ohlcv`, `etl_runs`, `data_quality_logs`) lengkap dengan PK, FK, `CHECK`, dan index. | Schema adalah kontrak data; menyimpannya di file `.sql` tersendiri membuat perubahan struktur mudah dilacak lewat Git. |
| `sql/schema_postgres.sql` | Referensi DDL versi PostgreSQL (`DATE`, `NUMERIC`, `BIGINT`, `TIMESTAMPTZ`). | Mempermudah migrasi ke database production (PostgreSQL lokal, Neon, atau Supabase) tanpa mendesain ulang model data. |
| `sql/analytics/volume_price_anomalies.sql` | Query analitik inti berisi CTE, `LAG()`, rolling 20 hari, volume ratio, Z-score, dan klasifikasi sinyal anomali. | Logika analitik tetap terpusat di SQL, bisa dipakai ulang oleh dashboard, notebook, maupun sistem alerting tanpa duplikasi kode pandas. |
| `sql/analytics/latest_market_summary.sql` | Query cakupan tanggal & harga penutupan terakhir per emiten. | Digunakan oleh tab Pipeline Health dan CLI inspector agar query ringkasan juga bersih di file `.sql`. |
| `src/config.py` | Memuat `settings.yaml` ke dalam `dataclass` bertipe ketat + helper zona waktu WIB (`Asia/Jakarta`). | *Fail-fast*: jika ada typo di YAML, error langsung muncul di awal; sekaligus menangani quirk timezone Windows dengan aman. |
| `src/extract.py` | Mengambil data OHLCV dari Yahoo Finance (`yfinance`) lalu menyimpannya sebagai strict JSON ke `data/raw/`. | Isolasi lapisan I/O API eksternal. Jika sumber data diganti nanti, cukup ubah modul ini. |
| `src/transform.py` | Membaca JSON mentah menjadi `pandas.DataFrame` dengan kolom, tipe data, tanggal ISO, dan lineage `raw_file_path` yang seragam. | Memisahkan parsing/normalisasi struktur dari aturan validasi bisnis. |
| `src/validate.py` | Menjalankan 6 pengecekan Data Quality otomatis (duplikat, harga null/negatif, konsistensi OHLC, volume nol, hari hilang, lonjakan ekstrem). | Menjaga kualitas data sebelum masuk DB, sekaligus memisahkan baris yang harus di-**quarantine** vs cukup diberi **WARNING**. |
| `src/db.py` | Repository database: koneksi SQLite (WAL mode + FK + custom `SQRT()`), idempotent upsert, audit log, dan eksekutor query `.sql`. | Abstraksi database tunggal. Saat migrasi ke PostgreSQL nanti, cukup ubah modul ini saja. |
| `src/run_pipeline.py` | Satu pintu masuk CLI (`python -m src.run_pipeline`) untuk mode `backfill`, `incremental`, dan `replay`. | Scheduler (GitHub Actions / Windows Task Scheduler) hanya perlu memanggil satu perintah deterministik. |
| `dashboard/app.py` | Aplikasi interaktif Streamlit + Plotly yang membaca langsung dari SQLite dan `.sql` analitik. | Lapisan presentasi murni — tidak mengulang rumus Z-score di kode UI. |
| `tests/test_pipeline.py` | Unit test offline (`pytest`) untuk transform, validasi DQ, idempotensi upsert, dan rumus SQL window function. | Membuktikan logika engineering benar secara otomatis tanpa bergantung koneksi internet. |
| `.github/workflows/daily_etl.yml` & `scripts/register_windows_task.ps1` | Blueprint otomatisasi harian pasca penutupan bursa IDX (17:30 WIB, Senin–Jumat). | Menunjukkan kesiapan operasional (*production readiness*) baik di cloud maupun mesin lokal Windows. |

---

### 2. Pilihan Tech Stack & Trade-off Desain ("The Why")

#### A. Kenapa Raw JSON Staging (Bronze) dulu, bukan langsung dari API ke Database?
Di dunia Data Engineering modern (arsitektur **Medallion: Bronze → Silver → Gold**), menuliskan payload mentah sebelum transformasi punya 3 manfaat besar:
1. **Replayability**: Kalau besok kamu menemukan bug di logika validasi atau ingin menambah kolom baru (`dividends`/`stock_splits`), kamu cukup jalankan `python -m src.run_pipeline --mode replay` dari JSON lokal tanpa harus menembak ulang API Yahoo Finance.
2. **Auditability & Data Lineage**: Setiap baris di `fact_daily_ohlcv` menyimpan `raw_file_path` yang menunjuk persis ke file JSON asalnya. Jika suatu saat angka harga tampak aneh, kamu bisa cek apakah salahnya di sumber (Yahoo Finance) atau di transformasimu.
3. **Strict JSON Compliance**: Modul `extract.py` mengubah `NaN` menjadi `null` (`allow_nan=False`) sehingga file JSON valid standar RFC-8259 dan siap diproses tool apa pun (`jq`, DuckDB, Spark, PostgreSQL JSONB).

#### B. Kenapa SQLite dulu baru PostgreSQL?
- **SQLite** tidak butuh instalasi server, tidak butuh Docker, dan langsung jalan di Windows hanya dengan Python bawaan — ideal untuk belajar cepat dan memudahkan recruiter menjalankan repo kamu dalam 2 menit.
- Namun kita tetap membangun kebiasaan **kelas produksi**:
  - Mengaktifkan `PRAGMA foreign_keys = ON` (di SQLite ini mati secara default!).
  - Mengaktifkan `PRAGMA journal_mode = WAL` agar Streamlit bisa membaca database bersamaan saat pipeline menulis tanpa error *database is locked*.
  - Memakai sintaks `ON CONFLICT (ticker, trade_date) DO UPDATE` yang **100% identik** dengan PostgreSQL, serta menyediakan `sql/schema_postgres.sql` dan mengisolasi seluruh kode DB di `src/db.py`.

#### C. Kenapa Logika Anomali ditaruh di SQL Window Functions (bukan di pandas)?
1. **Single Source of Truth**: Jika logika Z-score ditaruh di pandas di dalam file Streamlit, maka ketika nanti kamu membuat bot notifikasi Telegram atau notebook riset, kamu harus menyalin ulang kode pandas tersebut (rawan tidak konsisten). Dengan menaruhnya di `sql/analytics/volume_price_anomalies.sql`, semua consumer mendapat angka yang persis sama.
2. **Skalabilitas**: Database relasional dirancang untuk operasi *set-based* dan memanfaatkan composite index `(ticker, trade_date)` milik Primary Key kita untuk menjalankan `PARTITION BY ticker ORDER BY trade_date` dengan cepat.
3. **Portabilitas SQLite (Trik `SQRT` & Bessel-Corrected Variance)**: SQLite tidak punya fungsi bawaan `STDDEV()`. Di query kita, sample variance dihitung dengan identitas aljabar standar SQL:
   $$\text{Var}_{\text{samp}}(X) = \frac{N}{N-1}\left(E[X^2] - (E[X])^2\right)$$
   Volume juga diskalakan ke juta lembar (`volume / 1_000_000.0`) agar kuadratnya tetap stabil di floating-point 64-bit, lalu kita mendaftarkan fungsi `SQRT()` aman di `src/db.py` (`conn.create_function("SQRT", 1, _safe_sqrt)`) supaya tidak pernah crash di build SQLite Windows mana pun.

#### D. Kenapa Window Frame HARUS `ROWS BETWEEN 20 PRECEDING AND 1 PRECEDING`?
Ini salah satu pertanyaan wawancara Data Engineering & Quantitative Analytics yang sangat sering muncul:
- Jika kamu memakai `CURRENT ROW` (ikut memasukkan hari ini ke dalam rata-rata & standar deviasi 20 hari), maka **lonjakan volume hari ini akan ikut menaikkan rata-rata dan standar deviasinya sendiri**. Akibatnya Z-score hari ini mengecil secara artifisial (*self-contamination / masking effect*) dan anomali sejati bisa lolos tidak terdeteksi!
- Dengan `20 PRECEDING AND 1 PRECEDING`, kita membandingkan hari ini secara adil terhadap **20 hari bursa sebelumnya** (~1 bulan perdagangan penuh di BEI). Selain itu, 20 hari awal diberi label `INSUFFICIENT_HISTORY` agar tidak muncul alarm palsu saat data belum cukup.

#### E. Kenapa Idempotent Upsert + 5 Hari Overlap Incremental?
- **Idempotency** berarti: *menjalankan pipeline 1 kali atau 10 kali untuk tanggal yang sama menghasilkan kondisi database yang persis sama, tanpa baris duplikat*.
- Saat `--mode incremental` dijalankan, pipeline mengambil `MAX(trade_date)` tiap emiten lalu mundur **5 hari kalender** (`incremental_overlap_days: 5`). Kenapa mundur 5 hari? Karena penyedia data pasar kadang merevisi angka volume akhir atau memperbarui `adj_close` pasca tanggal *cum/ex-date* dividen/stock split. Dengan `ON CONFLICT (ticker, trade_date) DO UPDATE`, 5 hari tersebut ter-refresh rapi tanpa menduplikasi satu baris pun!

#### F. Penanganan Khusus Pasar Saham Indonesia (IDX / IHSG)
1. **Hari Libur Nasional & Cuti Bersama (Lebaran, Nyepi, dll.)**: BEI sering tutup di hari kerja (bahkan 5–7 hari kerja berturut-turut saat Idul Fitri). Di `src/validate.py`, kita membandingkan tanggal perdagangan terhadap **peer calendar** (gabungan tanggal di mana saham IDX lain dalam watchlist aktif diperdagangkan):
   - Jika **semua** saham `.JK` kosong pada hari kerja → dicatat sebagai `INFO` (hari libur bursa nasional), bukan error palsu.
   - Jika saham lain aktif berdagang tetapi **satu emiten tertentu** hilang → dicatat sebagai `WARNING`/`FAIL` (kemungkinan suspensi BEI atau data bolong di Yahoo Finance).
2. **Auto Rejection (ARA / ARB)**: BEI menerapkan batas kenaikan/penurunan harian (20%–35% tergantung fraksi harga). Karena itu, pengecekan `extreme_price_jumps` menandai pergerakan $\ge 25\%$ pada hari non-split sebagai `WARNING` untuk diaudit (membedakan guncangan pasar ekstrem vs error data corporate action).
3. **Volume Nol (Suspensi / Candle Belum Final)**: Hari dengan `volume = 0` tidak dibuang dari Silver table (tetap disimpan dengan log `WARNING`), namun di query SQL kita memakai `CASE WHEN volume > 0 THEN ... ELSE NULL END` agar hari volume-nol tidak merusak rata-rata volume 20 hari.
4. **Satuan Lot vs Lembar & Mata Uang IDR**: Di BEI, 1 lot = 100 lembar saham, sedangkan Yahoo Finance melaporkan volume dalam satuan **lembar saham** (*shares*) dan harga dalam **Rupiah (IDR)**.
5. **Jam Bursa WIB**: Sesi reguler IDX tutup pukul **16:00 WIB** (post-closing ~16:15 WIB). Karena itu jadwal otomatis diatur pukul **17:30 WIB** (`10:30 UTC`) agar candle harian sudah final.

---

### 3. Alur Data End-to-End (Data Flow)

```text
[1] Yahoo Finance API (yfinance)
        │  Ambil OHLCV harian (.JK) dalam jendela backfill / incremental (WIB)
        ▼
[2] Bronze Layer: data/raw/YYYY-MM-DD/<TICKER>.json
        │  Simpan JSON mentah valid RFC-8259 lengkap dengan metadata ekstraksi
        ▼
[3] Transform (src/transform.py — pandas)
        │  Parse JSON -> DataFrame standar + tanggal ISO + tipe numerik + lineage path
        ▼
[4] Automated Data Quality (src/validate.py — pandas)
        │  6 cek otomatis:
        │    - Hard failure (harga <= 0 / null, high < low)  -> Quarantine + FAIL log
        │    - Soft anomaly (volume 0, gap emiten, jump >25%) -> Load + WARNING/INFO log
        ▼
[5] Silver Layer: SQLite (data/processed/ihsg_market.db)
        │  - Upsert dim_tickers & fact_daily_ohlcv (ON CONFLICT DO UPDATE)
        │  - Catat metrik eksekusi di etl_runs & rincian cek di data_quality_logs
        ▼
[6] Analytical SQL Layer (sql/analytics/volume_price_anomalies.sql)
        │  LAG() + rolling 20D baseline (exclude hari ini) + Volume Ratio + Z-Scores
        ▼
[7] Interactive Dashboard (dashboard/app.py — Streamlit + Plotly)
           KPI pasar, screener filterable, chart harga+volume ber-marker, tab Pipeline Health
```

---

## BAGIAN 2: Panduan Praktik Langkah-demi-Langkah (Windows PowerShell)

Buka **PowerShell** (atau Terminal di VS Code) lalu jalankan setiap langkah di bawah ini secara berurutan.

### Langkah 1: Verifikasi Prasyarat & Masuk ke Folder Project

Masuk ke direktori project tempat seluruh kode berada:
```powershell
cd D:\ihsg-market-etl
```
*(Perintah ini memindahkan direktori kerja terminalmu ke root folder project agar semua path relatif dan import modul `src.*` berjalan dengan benar.)*

Cek versi Python yang terinstal (disarankan Python **3.10 ke atas**):
```powershell
python --version
```
*(Perintah ini memastikan Python sudah terdaftar di PATH Windows dan memenuhi syarat minimum sintaks modern yang kita pakai.)*

Lihat isi folder project untuk memastikan semua file sudah lengkap:
```powershell
Get-ChildItem
```
*(Perintah ini menampilkan struktur folder root sehingga kamu bisa mengenali pembagian `config`, `data`, `sql`, `src`, `dashboard`, dan `tests`.)*

---

### Langkah 2: Membuat & Mengaktifkan Virtual Environment (`venv`) serta Instalasi Dependensi

Buat virtual environment terisolasi di folder `.venv`:
```powershell
python -m venv .venv
```
*(Perintah ini membuat lingkungan Python terpisah khusus untuk project ini agar library yang kamu instal tidak bentrok dengan project Python lain di komputermu.)*

Aktifkan virtual environment di PowerShell:
```powershell
.\.venv\Scripts\Activate.ps1
```
*(Perintah ini mengarahkan perintah `python` dan `pip` ke `.venv`, yang ditandai munculnya prefix `(.venv)` di kiri prompt PowerShell.)*

> **Catatan Windows PowerShell**: Jika muncul error merah *"running scripts is disabled on this system"*, jalankan perintah ini satu kali lalu ulangi aktivasi di atas:
> ```powershell
> Set-ExecutionPolicy -ExecutionPolicy RemoteSigned -Scope CurrentUser
> ```
> *(Perintah ini mengizinkan PowerShell menjalankan skrip lokal seperti `Activate.ps1` hanya untuk akun user Windows kamu tanpa menurunkan keamanan sistem secara global.)*

Perbarui `pip` lalu instal seluruh library dari `requirements.txt`:
```powershell
python -m pip install --upgrade pip
```
*(Perintah ini memperbarui package manager `pip` agar instalasi wheel biner seperti `pandas` berjalan cepat dan lancar.)*

```powershell
pip install -r requirements.txt
```
*(Perintah ini menginstal `yfinance`, `pandas`, `PyYAML`, `tzdata`, `streamlit`, `plotly`, dan `pytest` ke dalam `.venv`.)*

Jalankan unit test offline terlebih dahulu untuk memastikan seluruh logika transformasi, DQ, idempotensi, dan matematika SQL bekerja sempurna di mesinmu:
```powershell
pytest -v
```
*(Perintah ini menjalankan 4 tes otomatis tanpa koneksi internet untuk memverifikasi kode validasi, upsert SQLite, dan perhitungan Z-score window function sebelum menyentuh data asli.)*

---

### Langkah 3: Cara Kustomisasi Watchlist `.JK` & Threshold Anomali

Buka file `config/settings.yaml` di editor teks/VS Code kamu. Di sana kamu bisa mengatur:
1. **Menambah / Mengubah Saham IDX** di bagian `watchlist:` — cukup tambahkan entri baru dengan akhiran `.JK`, misalnya:
   ```yaml
   - ticker: "ANTM.JK"
     company_name: "Aneka Tambang Tbk"
     sector: "Basic Materials"
   ```
2. **Mengatur Jendela Historis** di `extraction.backfill_days` (default `365` hari kalender $\approx 240$ hari bursa; bisa diubah ke `180` untuk 6 bulan).
3. **Mengatur Sensitivitas Anomali** di `anomaly_detection:`:
   - `volume_zscore_threshold` (default `2.0` — naikkan ke `2.5` atau `3.0` jika ingin sinyal lebih ketat/jarang).
   - `volume_ratio_threshold` (default `2.0` — minimal 2x rata-rata volume 20 hari).
   - `price_zscore_threshold` (default `2.5` — untuk mendeteksi lonjakan/kejatuhan harga ekstrem).
   - `breakout_return_pct` (default `2.0` — batas return harian % untuk membedakan breakout/selloff vs volume spike netral).

---

### Langkah 4: Menjalankan ETL Pipeline Pertama (Backfill) & Memeriksa Raw JSON + Log DQ

Jalankan ekstraksi historis awal (backfill 1 tahun untuk seluruh watchlist):
```powershell
python -m src.run_pipeline --mode backfill
```
*(Perintah ini mengambil data historis OHLCV dari Yahoo Finance, menyimpannya ke JSON mentah di `data/raw/`, menjalankan 6 cek Data Quality, memuat baris valid ke SQLite, dan mencetak ringkasan hasil + preview anomali terbaru di terminal.)*

Periksa file JSON mentah (Bronze Layer) yang baru saja terbentuk:
```powershell
Get-ChildItem -Path "data\raw" -Recurse
```
*(Perintah ini menampilkan partisi tanggal ingest beserta file `<TICKER>.json` hasil ekstraksi mentah.)*

Intip 40 baris pertama salah satu file JSON mentah (ganti `YYYY-MM-DD` sesuai tanggal hari ini yang tampil di perintah sebelumnya):
```powershell
Get-Content (Get-ChildItem -Path "data\raw" -Filter "BBCA.JK.json" -Recurse | Select-Object -First 1).FullName -TotalCount 40
```
*(Perintah ini memperlihatkan struktur envelope `metadata` + `records` pada file Bronze JSON agar kamu bisa melihat langsung data mentah sebelum diolah pandas.)*

---

### Langkah 5: Memeriksa Database SQLite & Menguji Query SQL Window Function Secara Mandiri

Windows secara bawaan tidak memiliki program `sqlite3.exe`, jadi kita sudah menyediakan CLI inspector bawaan berbasis Python (`src/db.py`) sekaligus cara mengecek tabel secara langsung lewat Python.

Lihat cakupan tanggal & harga terakhir setiap emiten menggunakan `sql/analytics/latest_market_summary.sql`:
```powershell
python -m src.db --summary
```
*(Perintah ini mengeksekusi query ringkasan SQL terhadap `ihsg_market.db` untuk memverifikasi tanggal awal, tanggal akhir, dan total hari bursa tiap saham.)*

Jalankan query analitik window function (`sql/analytics/volume_price_anomalies.sql`) dan tampilkan 20 anomali terbaru:
```powershell
python -m src.db --preview-anomalies --limit 20
```
*(Perintah ini mengeksekusi langsung file `volume_price_anomalies.sql` dengan fungsi `SQRT()` terdaftar dan menampilkan `volume_ratio`, `vol_zscore`, `return_zscore`, serta `anomaly_signal`.)*

Jalankan query SQL custom buatanmu sendiri dari PowerShell untuk melihat isi tabel `etl_runs` dan `data_quality_logs`:
```powershell
python -c "import sqlite3, pandas as pd; c = sqlite3.connect('data/processed/ihsg_market.db'); print(pd.read_sql_query('SELECT run_id, mode, status, rows_extracted, rows_valid, rows_quarantined, dq_warnings, dq_failures FROM etl_runs ORDER BY started_at DESC LIMIT 5', c).to_string(index=False)); print(); print(pd.read_sql_query('SELECT ticker, check_name, status, affected_rows, details FROM data_quality_logs ORDER BY log_id DESC LIMIT 15', c).to_string(index=False))"
```
*(Perintah ini membuka `ihsg_market.db` secara langsung dan menampilkan log audit run serta hasil pemeriksaan Data Quality yang tersimpan di tabel metadata.)*

> **Tips Visual (Opsional)**: Kamu juga bisa mengunduh aplikasi gratis **DB Browser for SQLite** (https://sqlitebrowser.org/), buka file `data/processed/ihsg_market.db`, lalu paste isi `sql/analytics/volume_price_anomalies.sql` ke tab **Execute SQL** untuk bereksperimen mengutak-atik CTE langkah demi langkah!

---

### Langkah 6: Menguji Idempotency (Bukti Nol Duplikat!)

Sekarang buktikan sendiri bahwa pipeline kita benar-benar **idempotent** dengan menjalankan mode `incremental` (yang sengaja menarik ulang overlap 5 hari terakhir) atau mode `replay` (yang memproses ulang seluruh file JSON mentah):

```powershell
python -m src.run_pipeline --mode replay
```
*(Perintah ini memproses ulang seluruh file JSON di `data/raw/` tanpa memanggil API Yahoo Finance; perhatikan pada ringkasan bahwa `Net New Inserted: 0` dan `Total in DB` tidak bertambah sama sekali!)*

Uji juga mode incremental harian:
```powershell
python -m src.run_pipeline --mode incremental
```
*(Perintah ini hanya menarik 5 hari terakhir tiap emiten dari Yahoo Finance dan melakukan `ON CONFLICT DO UPDATE` — jika belum ada hari bursa baru, `Net New Inserted` tetap `0`, membuktikan tidak ada duplikat.)*

Verifikasi secara matematis lewat SQL bahwa tidak ada pasangan `(ticker, trade_date)` yang ganda di database:
```powershell
python -c "import sqlite3; c = sqlite3.connect('data/processed/ihsg_market.db'); print('Duplicate keys:', c.execute('SELECT COUNT(*) FROM (SELECT ticker, trade_date FROM fact_daily_ohlcv GROUP BY ticker, trade_date HAVING COUNT(*) > 1)').fetchone()[0])"
```
*(Perintah ini melakukan `GROUP BY ticker, trade_date HAVING COUNT(*) > 1` dan harus mencetak `Duplicate keys: 0`.)*

---

### Langkah 7: Menjalankan & Menggunakan Streamlit Dashboard

Luncurkan dashboard interaktif Streamlit:
```powershell
streamlit run dashboard/app.py
```
*(Perintah ini menyalakan web server lokal Streamlit — biasanya di `http://localhost:8501` — dan membuka tampilan dashboard di browser kamu.)*

Hal yang bisa kamu eksplorasi di dashboard:
1. **Sidebar**: Geser slider `Volume Z-Score Threshold` (misalnya dari `2.0` ke `2.5` atau `1.5`) — setiap kali kamu geser, Streamlit mengirim parameter baru langsung ke query SQL `volume_price_anomalies.sql`!
2. **Tab 1 — Volume & Price Anomaly Screener**: Filter berdasarkan rentang tanggal, sektor, emiten `.JK`, dan jenis sinyal (`UNUSUAL_VOLUME_BREAKOUT`, `HIGH_VOLUME_SELLOFF`, dll.), lalu unduh hasil filter ke CSV.
3. **Tab 2 — Stock Detail & Charts**: Pilih emiten (misalnya `BBCA.JK` atau `GOTO.JK`), ganti antara grafik Line dan Candlestick, lalu arahkan kursor ke titik segitiga hijau/merah dan bandingkan batang volume hari itu terhadap garis putus-putus biru **20D Rolling Avg Vol**.
4. **Tab 3 — Pipeline Health & Data Quality**: Periksa tabel `etl_runs` dan filter `data_quality_logs` berdasarkan `run_id` dan status (`FAIL`, `WARNING`, `INFO`, `PASS`).

Tekan `Ctrl + C` di PowerShell jika ingin menghentikan server Streamlit.

---

### Langkah 8: Mengaktifkan Jadwal Otomatis & Menyiapkan Portfolio GitHub / CV

#### A. Otomatisasi di Windows Lokal (Task Scheduler)
Jika kamu ingin laptop Windows-mu menarik data incremental otomatis setiap Senin–Jumat pukul 17:30 WIB:
```powershell
.\scripts\register_windows_task.ps1
```
*(Perintah ini mendaftarkan tugas terjadwal `IHSG_Daily_Market_ETL` di Windows Task Scheduler yang memanggil `.venv\Scripts\python.exe -m src.run_pipeline --mode incremental` dan menyimpan log ke `logs\scheduled_etl.log`.)*

Untuk memeriksa atau menghapus tugas tersebut kapan saja:
```powershell
Get-ScheduledTask -TaskName "IHSG_Daily_Market_ETL"
```
*(Perintah ini menampilkan status jadwal tugas di Windows Task Scheduler.)*

#### B. Otomatisasi di GitHub Actions & Push ke GitHub Portfolio
Inisialisasi repositori Git dan siapkan commit pertama (file `.db`, `.venv`, dan JSON mentah sudah otomatis diabaikan oleh `.gitignore`):
```powershell
git init
```
*(Perintah ini menginisialisasi repositori Git lokal di folder project.)*

```powershell
git status
```
*(Perintah ini memastikan hanya kode sumber, SQL, config, dan dokumentasi yang masuk Git — tanpa file `.venv/` atau `.db` yang berat.)*

```powershell
git add .
git commit -m "feat: build automated IHSG market ETL and SQL volume anomaly screener"
```
*(Perintah ini menyimpan seluruh kode project sebagai commit awal yang rapi.)*

Setelah kamu membuat repositori baru di GitHub dan melakukan `git push`, buka tab **Actions** di GitHub: workflow `.github/workflows/daily_etl.yml` akan otomatis aktif setiap Senin–Jumat pukul 17:30 WIB (`10:30 UTC`), dan kamu juga bisa menekan tombol **Run workflow** kapan saja!

#### C. Contoh Poin CV yang Kuat untuk Project Ini
Kamu bisa mengadaptasi bullet point bergaya *impact & architecture* seperti ini di CV-mu:
- **Automated IHSG Market Data ETL & Volume Anomaly Screener** *(Python, pandas, SQLite/PostgreSQL, SQL Window Functions, Streamlit, GitHub Actions)*
  - Engineered an end-to-end Bronze-to-Silver ETL pipeline ingesting daily Indonesian Stock Exchange (IDX `.JK`) OHLCV data into partitioned raw JSON files and a normalized relational time-series schema with idempotent `ON CONFLICT` upserts and audit logging (`etl_runs`, `data_quality_logs`).
  - Built an automated IDX-aware Data Quality framework detecting duplicates, OHLC violations, zero-volume suspensions, peer-calendar missing trading days (isolating Indonesian public holidays), and extreme price moves with quarantine-vs-warning routing.
  - Authored modular analytical SQL queries using `LAG()` and non-contaminated 20-day rolling window frames (`20 PRECEDING AND 1 PRECEDING`) to compute volume ratios, Bessel-corrected rolling Z-scores, and breakout/selloff signals visualized in a Streamlit + Plotly screener.

---

### Langkah 9: 4 Tantangan "Next Level" untuk Latihan Mandiri Selanjutnya

Setelah project ini berjalan lancar dan kamu sudah memahaminya luar-dalam, coba tingkatkan skill Data Engineering-mu dengan memilih salah satu tantangan ini:

1. **Migrasi ke Cloud PostgreSQL (Neon / Supabase) + `SQLAlchemy`/`psycopg`**:
   Jalankan `sql/schema_postgres.sql` di database PostgreSQL gratis (Neon/Supabase), ubah koneksi di `src/db.py` agar membaca `DATABASE_URL` dari `.env` / GitHub Secrets, dan nikmati database persisten di cloud agar GitHub Actions bisa menjalankan `--mode incremental` tiap sore secara *stateless*!
2. **Tambahkan Notifikasi Harian ke Telegram / Discord Webhook**:
   Buat modul `src/notify.py` yang dipanggil di akhir `src/run_pipeline.py` untuk mengirim pesan ringkas ke Telegram/Discord setiap kali ada saham `.JK` yang memicu `UNUSUAL_VOLUME_BREAKOUT` atau `HIGH_VOLUME_SELLOFF` pada hari bursa terbaru.
3. **Perkaya Fitur Analitik SQL (Benchmark vs IHSG `^JKSE` & Relative Strength)**:
   Tambahkan indeks `^JKSE` (IHSG komposit) ke watchlist, lalu tulis query SQL baru yang menghitung **Alpha / Excess Return** harian setiap saham terhadap IHSG (`stock_return - ihsg_return`) serta **20-day rolling volatility (annualized)**!
4. **Upgrade ke dbt (Data Build Tool) atau DuckDB + Parquet**:
   Ganti penyimpanan raw JSON lokal menjadi format kolumnar **Parquet** menggunakan `DuckDB`, atau migrasikan file di `sql/analytics/` menjadi model **dbt Core** lengkap dengan `dbt test` (not_null, unique, accepted_values) untuk memperkaya kata kunci modern Data Stack di CV-mu!
