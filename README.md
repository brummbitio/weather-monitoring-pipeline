# Weather Monitoring Pipeline (Open-Meteo API)

End-to-end Data Engineering Pipeline untuk pemantauan cuaca 5 wilayah Jawa Timur (`MLG`, `BTU`, `SBY`, `KDR`, `JBR`) menggunakan Open-Meteo API, Apache Kafka (KRaft), Apache Spark, MinIO, PostgreSQL, Apache Airflow, Prometheus, cAdvisor, dan Grafana.

## Arsitektur dan Penyimpanan

Data mengalir lewat dua jalur (streaming dan batch) dengan pembagian penyimpanan berikut, tanpa duplikasi antar zona:

| Penyimpanan | Isi | Fungsi |
|---|---|---|
| MinIO `raw/` | Data mentah dari Open-Meteo (`raw/current/`, `raw/forecast/`, `raw/archive/`) | Replay dan audit |
| MinIO `quarantine/` | JSON record yang ditolak aturan DQ, dipartisi per `source` dan `rule_id` | Isolasi dan investigasi data buruk |
| PostgreSQL (skema `weather`) | Data bersih hasil validasi, deduplikasi, dan agregasi (fakta, agregasi, dimensi, view penyajian) | Satu-satunya penyimpanan data terproses (*serving*), dibaca Grafana |
| PostgreSQL (skema `ops`) | Log eksekusi, hasil DQ, record ditolak, log permintaan API | Observabilitas pipeline |

MinIO tidak menyimpan zona `processed/`. Setelah lolos validasi DQ, data langsung dimuat ke PostgreSQL lewat tabel staging dan upsert.

## Struktur Direktori

```
weather-monitoring-pipeline/
├── airflow/
│   ├── Dockerfile
│   └── dags/
│       ├── common_utils.py
│       ├── weather_batch_daily.py
│       ├── weather_batch_backfill.py
│       └── weather_stream_watchdog.py
├── config/
│   └── locations.json
├── infra/
│   ├── grafana/
│   │   ├── dashboards/
│   │   └── provisioning/
│   ├── kafka/init_kafka.sh
│   ├── minio/init_minio.sh
│   └── prometheus/prometheus.yml
├── producer/
│   ├── Dockerfile
│   ├── producer.py
│   └── requirements.txt
├── spark/
│   ├── Dockerfile
│   ├── common/dq_rules.py
│   └── jobs/
│       ├── stream_current.py
│       └── batch_hourly.py
├── sql/
│   ├── 01_roles_and_schemas.sql
│   ├── 02_tables.sql
│   ├── 03_seed_dimensions.sql
│   ├── 04_views_and_grants.sql
│   └── init_db.sh
├── .env.example
├── .gitignore
└── docker-compose.yml
```

## Cara Menjalankan

1. Salin templat konfigurasi dan isi kata sandi/kunci rahasia:
   ```bash
   cp .env.example .env
   ```
   *(Opsional: isi `TELEGRAM_BOT_TOKEN` dan `TELEGRAM_CHAT_ID` untuk notifikasi Telegram.)*

2. Bangun dan jalankan seluruh layanan:
   ```bash
   docker compose up -d --build
   ```

3. Cek status kontainer:
   ```bash
   docker compose ps
   ```

4. Akses antarmuka layanan:
   - **Grafana:** http://localhost:3000 (dashboard *Weather Monitoring - Jawa Timur* & *Pipeline Health*)
   - **Apache Airflow:** http://localhost:8080 (picu `weather_batch_daily` atau `weather_batch_backfill`)
   - **Konsol MinIO:** http://localhost:9001 (bucket `weather-lake`)

## Atribusi Data

Data cuaca bersumber dari [Open-Meteo.com](https://open-meteo.com/) (Zippenfenig, 2023) di bawah lisensi **CC BY 4.0**.
