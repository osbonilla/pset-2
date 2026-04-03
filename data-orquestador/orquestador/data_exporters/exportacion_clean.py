if 'data_exporter' not in globals():
    from mage_ai.data_preparation.decorators import data_exporter

from mage_ai.settings.repo import get_repo_path
from mage_ai.io.config import ConfigFileLoader
from mage_ai.io.postgres import Postgres
from os import path
import pandas as pd
from tqdm.auto import tqdm
import math

@data_exporter
def export_and_chunk_facts(data_dict: dict, *args, **kwargs):
    schema_name = 'clean'
    config_path = path.join(get_repo_path(), 'io_config.yaml')
    config_profile = 'default'
    
    total_rows = data_dict['total_rows']
    chunk_size = 50_000

    with Postgres.with_config(ConfigFileLoader(config_path, config_profile)) as loader:
        loader.execute(f"CREATE SCHEMA IF NOT EXISTS {schema_name};")

        # Exportacion de dimensiones
        print("Exportando Dimensiones...")
        for dim_name in ['dim_vendor', 'dim_payment_type', 'dim_pickup_location', 'dim_dropoff_location']:
            loader.execute(f"DROP TABLE IF EXISTS {schema_name}.{dim_name} CASCADE;")
            loader.export(data_dict[dim_name], schema_name, dim_name, index=False, if_exists='replace')

        # EL CICLO DE CHUNKING PARA LA TABLA DE HECHOS
        print(f"\nIniciando procesamiento iterativo de Hechos ({total_rows:,} filas totales)")
        fact_table = 'fact_trips'
        loader.execute(f"DROP TABLE IF EXISTS {schema_name}.{fact_table} CASCADE;")
        
        num_chunks = math.ceil(total_rows / chunk_size)
        
        # Este es el ciclo que pediste: lee 50k -> limpia 50k -> exporta 50k
        for i in tqdm(range(num_chunks), desc="Procesando Chunks", unit="chunk"):
            offset = i * chunk_size
            
            # PASO A: EXTRAER 50K
            query_chunk = f"""
                SELECT vendor_id, rate_code_id, pu_location_id, do_location_id, payment_type, 
                       tpep_pickup_datetime, tpep_dropoff_datetime, passenger_count, 
                       trip_distance, fare_amount, tip_amount, tolls_amount, total_amount
                FROM raw.ny_taxi_trips 
                LIMIT {chunk_size} OFFSET {offset};
            """
            df_chunk = loader.load(query_chunk)
            
            if df_chunk.empty:
                continue
                
            # PASO B: TRANSFORMAR 50K (Lógica de negocio y limpieza)
            df_chunk.columns = [col.lower().strip() for col in df_chunk.columns]
            df_chunk.rename(columns={'payment_type': 'payment_type_id'}, inplace=True)
            
            time_cols = ['tpep_pickup_datetime', 'tpep_dropoff_datetime']
            for c in time_cols:
                df_chunk[c] = pd.to_datetime(df_chunk[c], errors='coerce')
                
            # Validaciones analíticas
            df_chunk = df_chunk.dropna(subset=time_cols)
            df_chunk = df_chunk[df_chunk['tpep_dropoff_datetime'] > df_chunk['tpep_pickup_datetime']]
            df_chunk = df_chunk[(df_chunk['passenger_count'] > 0) & (df_chunk['trip_distance'] > 0)]
            
            # Blindaje para evitar errores de escritura en PostgreSQL
            for col in df_chunk.columns:
                if pd.api.types.is_numeric_dtype(df_chunk[col]):
                    df_chunk[col] = df_chunk[col].astype('float64')
                    df_chunk[col] = df_chunk[col].where(pd.notnull(df_chunk[col]), None)

            # PASO C: EXPORTAR 50K
            if not df_chunk.empty:
                action = 'replace' if i == 0 else 'append'
                loader.export(df_chunk, schema_name, fact_table, index=False, if_exists=action)

    print(f"\nPIPELINE FINALIZADO CON ÉXITO. Modelo dimensional completamente cargado.")