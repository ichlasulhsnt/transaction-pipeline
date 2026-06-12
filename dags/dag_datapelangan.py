import os
import re
import pendulum
import pandas as pd
from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

POSTGRES_CONN_ID = "postgres_default"
DATA_DIR = "./data"
OUTPUT_DIR = "./output"

# Buat fungsi standarisasi untuk no_body_var
def standarisasi(val):
    if pd.isna(val):
        return val
    val = str(val).strip()
    
    match = re.match(r"([A-Za-z]+)[\s_\-]?(\d+)", val) # Match: prefix huruf, filter separator, sufix angka

    if match:
        letters = match.group(1).upper()[:3] # menyimpan maksimal 3 huruf pertama dengan uppercase
        digits = match.group(2)
        number = digits.zfill(3)[:3] # menambah padding 0 jika angka dibawah 3 digit
        return f"{letters}-{number}"
    return val

# Inisialisasi DAG
@dag(
    dag_id="dag_datapelangan",
    schedule="0 7 * * *", # Cronjob setiap pukul 7 pagi
    start_date=pendulum.datetime(2024, 6, 1, tz="Asia/Jakarta"),
    catchup=False,
    tags=["transjakarta", "etl"],
)
def dag_datapelangan():

    # Task 1: Extract
    @task()
    def extract():
        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        engine = hook.get_sqlalchemy_engine()

        # Convert table dummy_transaksi_bus dan dummy_transaksi_halte ke format PostgreSQL
        for table_name in ["dummy_transaksi_bus", "dummy_transaksi_halte"]:
            df = pd.read_csv(f"{DATA_DIR}/postgres/{table_name}.csv")
            df.to_sql(table_name, engine, if_exists="replace", index=False)

        # Ekstrak table yang lain langsung dari CSV
        for name in ["dummy_routes", "dummy_shelter_corridor", "dummy_realisasi_bus"]:
            df = pd.read_csv(f"{DATA_DIR}/{name}.csv")

    # Task 2: Transform
    @task()
    def transform():
        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        engine = hook.get_sqlalchemy_engine()

        # Ekstrak tabel transaksi dari PostgreSQL
        transaksi_bus_df = pd.read_sql("SELECT * FROM dummy_transaksi_bus", engine)
        transaksi_halte_df = pd.read_sql("SELECT * FROM dummy_transaksi_halte", engine)

        # Beri tag sebelum digabungkan dan distandarisasi agar dapat di-split lagi kemudian untuk agregasi tabel rute
        transaksi_bus_df["source"] = "bus"
        transaksi_halte_df["source"] = "halte"

        # Gabung data transaksi bus dan halte, akan ada data NaN pada kolom yang tidak ada di salah satu tabel (no_body_var dan shelter_name_var)
        transaksi_df = pd.concat([transaksi_bus_df, transaksi_halte_df], ignore_index=True)

        # Cek duplikasi pada 'uuid'
        before = len(transaksi_df)
        transaksi_df = transaksi_df.drop_duplicates(subset=["uuid"])
        removed = before - len(transaksi_df)
        print(f"Jumlah data yang terhapus setelah remove duplicate: {removed}")

        # Parse waktu_transaksi ekstrak hasil parsing ke kolom "tanggal"
        transaksi_df["waktu_transaksi"] = pd.to_datetime(transaksi_df["waktu_transaksi"])
        transaksi_df["tanggal"] = transaksi_df["waktu_transaksi"].dt.date.astype(str)  # "YYYY-MM-DD"

        # SStandarisasi kolom "no_body_var"
        transaksi_df["no_body_var"] = transaksi_df["no_body_var"].apply(standarisasi)

        # Filter pelanggan berdasarkan status_var = 'S'
        before = len(transaksi_df)
        transaksi_df = transaksi_df[transaksi_df["status_var"] == "S"].copy()
        filtered = before - len(transaksi_df)
        print(f"Jumlah data yang terhapus setelah filter pelanggan: {filtered}")

        # Enrich data transaksi dengan tabel rute melalui:
        # - join dengan realisasi bus untuk transaksi bus
        # - join dengan shelter_corridor untuk transaksi halte
        routes_df = pd.read_csv(f"{DATA_DIR}/dummy_routes.csv", dtype={"route_code": str})
        corridor_df = pd.read_csv(f"{DATA_DIR}/dummy_shelter_corridor.csv", dtype={"corridor_code": str})
        realisasi_df = pd.read_csv(f"{DATA_DIR}/dummy_realisasi_bus.csv")

        # Standardize bus_body_no in realisasi to match the standardized no_body_var
        realisasi_df["bus_body_no"] = realisasi_df["bus_body_no"].apply(standarisasi)
        # Parse tanggal_realisasi (format: M/D/YYYY) → "YYYY-MM-DD" string
        realisasi_df["tanggal_realisasi"] = (
            pd.to_datetime(realisasi_df["tanggal_realisasi"]).dt.date.astype(str)
        )

        # Split data bus dan halte agar dapat diagregasi menggunakan alur diatas
        transaksi_bus_rows = transaksi_df[transaksi_df["source"] == "bus"].copy()
        transaksi_halte_rows = transaksi_df[transaksi_df["source"] == "halte"].copy()

        # Bus: 
        # 1. `transaksi_df[no_body_var, tanggal]` <- `realisasi_df[bus_body_no, tanggal]`
        # 2. `transaksi_df[rute_realisasi]` <- `routes_df[route_code]`
        transaksi_bus_rows = (
            transaksi_bus_rows
            .merge(
                realisasi_df[["bus_body_no", "tanggal_realisasi", "rute_realisasi"]],
                left_on=["no_body_var", "tanggal"],
                right_on=["bus_body_no", "tanggal_realisasi"],
                how="left",
            ) # Merge dengan realisasi untuk mendapatkan rute_realisasi berdasarkan no_body_var dan tanggal
            .merge(
                routes_df,
                left_on="rute_realisasi",
                right_on="route_code",
                how="left",
            ) # Merge dengan routes untuk mendapatkan route_name berdasarkan rute_realisasi
        )

        # Halte:
        # 1. `transaksi_df[shelter_name_var]` <- `shelter_corridor_df[shelter_name_var]`
        # 2. `transaksi_df[corridor_code]` <- `routes_df[route_code]`
        transaksi_halte_rows = (
            transaksi_halte_rows
            .merge(
                corridor_df[["shelter_name_var", "corridor_code", "corridor_name"]],
                on="shelter_name_var",
                how="left",
            ) # Merge dengan shelter_corridor untuk mendapatkan corridor_code berdasarkan shelter_name_var
            .merge(
                routes_df,
                left_on="corridor_code",
                right_on="route_code",
                how="left",
            ) # Merge dengan routes untuk mendapatkan route_name berdasarkan corridor_code
        )

        # Gabung kembali transaksi bus dan halte yang sudah di-enrich dengan tabel rute.
        transaksi_df = pd.concat([transaksi_bus_rows, transaksi_halte_rows], ignore_index=True)

        # Pastikan kolom route_code dan route_name ada di transaksi_df (tidak NaN)
        for col in ["route_code", "route_name"]:
            if col not in transaksi_df.columns:
                transaksi_df[col] = None

        # Simpan hasil transformasi ke PostgreSQL
        transaksi_df.to_sql("transaksi_merged", engine, if_exists="replace", index=False)

    # Task 3: Load
    @task()
    def load():
        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
        engine = hook.get_sqlalchemy_engine()

        df = pd.read_sql("SELECT * FROM transaksi_merged", engine)

        # Pastikan direktori output ada
        os.makedirs(OUTPUT_DIR, exist_ok=True)

        # Load data sesuai dengan soal no 2 ke dalam csv dan postgreSQL
        def save_aggregation(group_cols, output_name):
            # Tambah dua atribut untuk menghitung jumlah transaksi pelanggan dan jumlah fare yang terdeduct
            agg = (df.groupby(group_cols, dropna=False).agg(jumlah_pelanggan=("uuid", "count"), total_amount=("fare_int", "sum")).reset_index())

            # Save to CSV
            csv_path = f"{OUTPUT_DIR}/{output_name}.csv"
            agg.to_csv(csv_path, index=False)

            # Save to PostgreSQL
            agg.to_sql(output_name, engine, if_exists="replace", index=False)

        # a. Agregasi untuk card type
        save_aggregation(["tanggal", "card_type_var", "gate_in_boo"], "agg_tipe_kartu")

        # b. Agregasi untuk route
        save_aggregation(["tanggal", "route_code", "route_name", "gate_in_boo"],"agg_route")

        # c. Agregasi untuk tarif (fare amount)
        save_aggregation(["tanggal", "fare_int", "gate_in_boo"],"agg_fare")

    # Buat wireframe tugas ETL
    extract() >> transform() >> load()

dag_datapelangan()
