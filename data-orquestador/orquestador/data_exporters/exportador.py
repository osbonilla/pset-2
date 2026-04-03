if 'data_exporter' not in globals():
    from mage_ai.data_preparation.decorators import data_exporter

from mage_ai.settings.repo import get_repo_path
from mage_ai.io.config import ConfigFileLoader
from mage_ai.io.postgres import Postgres
from os import path
import pandas as pd
import pyarrow.parquet as pq
import glob
import re

SCHEMA = 'raw'
TABLA  = 'ny_taxi_trips'
CHUNK_INSERT = 50_000

RENAME = {
    'vendorid':    'vendor_id',
    'ratecodeid':  'rate_code_id',
    'pulocationid':'pu_location_id',
    'dolocationid':'do_location_id',
}

def limpiar_df(df: pd.DataFrame) -> pd.DataFrame:
    df.columns = [c.lower() for c in df.columns]
    df.rename(columns=RENAME, inplace=True)

    col_pickup = 'tpep_pickup_datetime' if 'tpep_pickup_datetime' in df.columns else df.columns[1]
    df[col_pickup] = pd.to_datetime(df[col_pickup], errors='coerce')
    df['year']  = df[col_pickup].dt.year
    df['month'] = df[col_pickup].dt.month

    for col in df.columns:
        if pd.api.types.is_numeric_dtype(df[col]):
            df[col] = df[col].astype('float64')

    return df

@data_exporter
def export_data(data, *args, **kwargs):
    DATA_DIR = '/home/src/orquestador/data_raw'
    rutas = sorted(glob.glob(path.join(DATA_DIR, 'yellow_*.parquet')))

    if not rutas:
        raise ValueError(f"No se encontraron archivos en {DATA_DIR}")

    print(f"{len(rutas)} archivos encontrados en disco.")

    config_path    = path.join(get_repo_path(), 'io_config.yaml')
    config_profile = 'default'
    total_filas = 0

    with Postgres.with_config(ConfigFileLoader(config_path, config_profile)) as loader:
        loader.execute(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA};")
        
        # Comprobamos existencia con .load()
        check_table_query = f"""
            SELECT EXISTS (
                SELECT FROM information_schema.tables 
                WHERE table_schema = '{SCHEMA}' AND table_name = '{TABLA}'
            );
        """
        df_existe = loader.load(check_table_query)
        tabla_existe = df_existe.iloc[0, 0]

        for i, ruta in enumerate(rutas):
            nombre = path.basename(ruta)
            print(f"\n[{i+1}/{len(rutas)}] {nombre}")

            match = re.search(r'yellow_(\d{4})_(\d{2})\.parquet', nombre)
            if match and tabla_existe:
                file_year = int(match.group(1))
                file_month = int(match.group(2))
                
                # Ajustamos la consulta para que coincida con la base de datos
                delete_query = f"""
                    DELETE FROM {SCHEMA}.{TABLA} 
                    WHERE "_year" = {file_year} AND "_month" = {file_month};
                """

                loader.execute(delete_query)
                print(f"Limpieza: Registros de {file_year}-{file_month:02d} eliminados.")

            archivo = pq.ParquetFile(ruta)

            for batch in archivo.iter_batches(batch_size=CHUNK_INSERT):
                df_chunk = batch.to_pandas()
                df_chunk = limpiar_df(df_chunk)

                if not tabla_existe:
                    print("Creando estructura de la tabla...")
                    loader.export(
                        df_chunk.head(0),
                        SCHEMA, TABLA,
                        index=False,
                        if_exists='replace'
                    )
                    tabla_existe = True

                loader.export(
                    df_chunk,
                    SCHEMA, TABLA,
                    index=False,
                    if_exists='append'
                )

                total_filas += len(df_chunk)
                del df_chunk

            print(f"{nombre} insertado | Total acumulado: {total_filas:,}")

    print(f"\n Datos cargados en Postgresql")
    print(f"Archivos: {len(rutas)}")
    print(f"Total: {total_filas:,} filas en {SCHEMA}.{TABLA}")