if 'transformer' not in globals():
    from mage_ai.data_preparation.decorators import transformer

import pandas as pd
import pyarrow.parquet as pq
import pyarrow as pa
import os
import glob

RENAME = {
    'vendorid':    'vendor_id',
    'ratecodeid':  'rate_code_id',
    'pulocationid':'pu_location_id',
    'dolocationid':'do_location_id',
}

def limpiar_df(df: pd.DataFrame) -> pd.DataFrame:
    # 1. Pasamos todo a minúsculas primero
    df.columns = [c.lower() for c in df.columns]
    
    # 2. Renombramos con el diccionario corregido
    df.rename(columns=RENAME, inplace=True)

    # 3. Fechas y extracción
    col_pickup = 'tpep_pickup_datetime' if 'tpep_pickup_datetime' in df.columns else df.columns[1]
    df[col_pickup] = pd.to_datetime(df[col_pickup], errors='coerce')
    df['year']  = df[col_pickup].dt.year
    df['month'] = df[col_pickup].dt.month

    # Nota: Si el PSet pide respetar "raw" al máximo, yo quitaría este casteo a float64
    for col in df.columns:
        if pd.api.types.is_numeric_dtype(df[col]):
            df[col] = df[col].astype('float64')

    return df

@transformer
def transform(data, *args, **kwargs):
    # Ignoramos la variable 'data' que manda el loader y buscamos en el disco
    DATA_DIR = '/home/src/orquestador/data_raw'
    rutas = sorted(glob.glob(os.path.join(DATA_DIR, 'yellow_*.parquet')))
    
    if not rutas:
         raise ValueError(f"No hay archivos parquet en {DATA_DIR}")

    TRANSFORMED_DIR = '/home/src/orquestador/data_transformed'
    os.makedirs(TRANSFORMED_DIR, exist_ok=True)
    
    CHUNK_SIZE = 50_000
    archivos_transformados = 0

    print(f"Iniciando transformación de {len(rutas)} archivos...")

    for ruta in rutas:
        nombre = os.path.basename(ruta)
        destino = os.path.join(TRANSFORMED_DIR, nombre)
        
        if os.path.exists(destino):
            print(f"Caché transformado: {destino}")
            archivos_transformados += 1
            continue

        print(f"Transformando: {nombre}")
        archivo = pq.ParquetFile(ruta)
        writer = None

        for batch in archivo.iter_batches(batch_size=CHUNK_SIZE):
            df_chunk = batch.to_pandas()
            df_chunk = limpiar_df(df_chunk)
            
            table = pa.Table.from_pandas(df_chunk)

            if writer is None:
                writer = pq.ParquetWriter(destino, table.schema)
            
            writer.write_table(table)

        if writer:
            writer.close()

        archivos_transformados += 1

    print(f"\nTransformación completa. {archivos_transformados} archivos listos.")
    
    # Retornamos un string simple para el exporter
    return [f"Transformación exitosa en data_transformed"]