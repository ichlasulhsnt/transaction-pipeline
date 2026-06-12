# ETL Pipeline - Data Pelanggan Transjakarta

Pipeline ETL otomatis menggunakan Apache Airflow untuk memproses data transaksi harian Transjakarta. Pipeline berjalan setiap hari pukul **07:00 WIB** dengan flow: **Extract → Transform → Load**.

---

## Dependency

| Teknologi |
|-----------|
| Docker Desktop |
| Docker Compose |
| Python |
| Airflow |
| PostgreSQL |

Library Python:
- `pandas`: Untuk manipulasi data
- `pendulum`: Untuk timezone-aware datetime
- `psycopg2-binary`: Untuk berbicara ke database postgres
- `airflow.decorators`:
- `apache-airflow-providers-postgres`: Untuk menghubungkan DAG dengan postgres

---

## Struktur Folder

```
airflow-pipeline/
├── dags/
│   └── dag_datapelangan.py   # DAG utama (Extract → Transform → Load)
├── data/ # CSV sumber data (5 file)               
│   └── postgres/             # 2 File transaksi yang akan dimasukkan ke postgres
├── output/                   # Hasil agregasi CSV (auto-created)
├── logs/
├── plugins/
├── config/
│   └── airflow.cfg
├── .env                      # Environment airflow
└── docker-compose.yaml
```

---

## Cara Menjalankan Pipeline

### 1. Jalankan Docker Compose

```bash
docker compose up -d
```

### 2. Buka Airflow UI

Buka browser: [http://localhost:8080](http://localhost:8080)
- **Username:** `airflow`
- **Password:** `airflow`

### 3. Trigger DAG

1. Cari DAG bernama `dag_datapelangan`
2. Toggle **ON** untuk mengaktifkan DAG
3. Klik tombol **Trigger DAG** untuk menjalankan secara manual

### 4. Cek Output

Setelah DAG berhasil, hasil agregasi tersedia di:
- **CSV** → folder `output/`
- **PostgreSQL** → tabel `agg_tipe_kartu`, `agg_route`, `agg_fare`

Cek tabel di PostgreSQL:
```bash
docker compose exec postgres psql -U airflow -d airflow -c "\dt"
```

### 5. Stop

```bash
docker compose down
```
