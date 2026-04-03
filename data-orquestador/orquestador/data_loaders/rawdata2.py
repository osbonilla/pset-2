if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test

import dask.dataframe as dd
import pandas as pd
import requests

@data_loader
def load_data(*args, **kwargs):

    BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{year}-{month:02d}.parquet"
    
    ANOS = [2015,
            2016,
            2017,
            2018,
            2019,
            ]
    MESES = range(1, 2)  # ✏️ Solo 2 meses: enero y febrero

    dask_frames = []
    archivos_ok = []
    archivos_fail = []

    for year in ANOS:
        for month in MESES:
            url = BASE_URL.format(year=year, month=month)
            try:
                # --- Peso real del archivo en S3 ---
                response = requests.head(url, allow_redirects=True)
                size_bytes = int(response.headers.get('Content-Length', 0))
                size_mb = size_bytes / 1024**2
                print(f'📥 Descargando: {year}-{month:02d} | Peso real: {size_mb:.2f} MB')

                # --- Leer con Dask optimizado ---
                df_dask = dd.read_parquet(
                    url,
                    engine='pyarrow',
                    columns=[                      # 👈 Solo columnas necesarias
                        'tpep_pickup_datetime',
                        'tpep_dropoff_datetime',
                        'passenger_count',
                        'trip_distance',
                        'fare_amount',
                        'tip_amount',
                        'total_amount',
                        'PULocationID',
                        'DOLocationID',
                    ]
                )

                # Columnas de referencia
                df_dask['year'] = year
                df_dask['month'] = month

                dask_frames.append(df_dask)
                archivos_ok.append(f'{year}-{month:02d} ({size_mb:.1f} MB)')
                print(f'   ✅ OK | particiones: {df_dask.npartitions} | columnas seleccionadas: {len(df_dask.columns)}')

            except Exception as e:
                archivos_fail.append(f'{year}-{month:02d}')
                print(f'   ⚠️  No disponible {year}-{month:02d}: {e}')

    if not dask_frames:
        raise ValueError('❌ No se pudo cargar ningún archivo.')

    print(f'\n🔗 Concatenando {len(dask_frames)} archivos...')
    datos_dask = dd.concat(dask_frames, interleave_partitions=True)

    print(f'⚙️  Total particiones: {datos_dask.npartitions}')
    print(f'📋 Columnas finales: {list(datos_dask.columns)}')

    print('\n🚀 Ejecutando .compute()...')
    datos_crudos = datos_dask.compute()

    # Optimizar tipos de datos en memoria
    print('\n🔧 Optimizando tipos de datos en memoria...')
    for col in ['passenger_count', 'PULocationID', 'DOLocationID']:
        if col in datos_crudos.columns:
            datos_crudos[col] = datos_crudos[col].astype('Int8' if col == 'passenger_count' else 'Int16')

    for col in ['fare_amount', 'tip_amount', 'total_amount', 'trip_distance']:
        if col in datos_crudos.columns:
            datos_crudos[col] = datos_crudos[col].astype('float32')

    memoria_mb = datos_crudos.memory_usage(deep=True).sum() / 1024**2

    print(f'\n{"="*55}')
    print(f'📊 RESUMEN FINAL')
    print(f'{"="*55}')
    print(f'✅ Archivos cargados : {len(archivos_ok)}')
    for a in archivos_ok:
        print(f'   → {a}')
    print(f'⚠️  Archivos fallidos : {len(archivos_fail)} → {archivos_fail}')
    print(f'📐 Shape             : {datos_crudos.shape}')
    print(f'💾 RAM tras optimize : {memoria_mb:.2f} MB')
    print(f'{"="*55}')

    return datos_crudos


@test
def test_output(output, *args) -> None:
    assert output is not None, 'El output es None'
    assert len(output) > 0, 'El DataFrame está vacío'
    assert isinstance(output, pd.DataFrame), 'El output debe ser un DataFrame de Pandas'
    assert 'year' in output.columns, 'Falta la columna year'
    assert 'month' in output.columns, 'Falta la columna month'
    print(f'✅ Test passed: {len(output):,} filas | años: {sorted(output["year"].unique())}')