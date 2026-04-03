if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader

import urllib.request
import ssl
import os

@data_loader
def load_data(*args, **kwargs):
    BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{year}-{month:02d}.parquet"
    
    # Parámetros para adquirir datos de 2015 por limitaciones en local
    ANOS  = [2015] 
    MESES = range(1, 13)
    
    
    DATA_DIR = '/home/src/orquestador/data_raw'
    os.makedirs(DATA_DIR, exist_ok=True)
    
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    
    archivos_locales = 0
    
    print(f"Landing Zone: {DATA_DIR}")
    
    for year in ANOS:
        for month in MESES:
            url = BASE_URL.format(year=year, month=month)
            destino = os.path.join(DATA_DIR, f"yellow_{year}_{month:02d}.parquet")
            
            if os.path.exists(destino):
                print(f"Caché: {destino}")
                archivos_locales += 1
                continue
            
            print(f"Descargando {year}-{month:02d}")
            try:
                req = urllib.request.Request(url, headers={'User-Agent': 'Mozilla/5.0'})
                with urllib.request.urlopen(req, context=ctx, timeout=60) as resp:
                    with open(destino, 'wb') as f:
                        CHUNK = 1024 * 1024 * 5
                        while True:
                            bloque = resp.read(CHUNK)
                            if not bloque:
                                break
                            f.write(bloque)
                print(f"Guardado: {destino}")
                archivos_locales += 1
            except Exception as e:
                print(f"Error {year}-{month:02d}: {e}")
    
    if archivos_locales == 0:
        raise ValueError("No se descargó ningún archivo.")
    
    # Retornamos un string simple para que Mage no intente leer los parquets
    return [f"Descarga exitosa: {archivos_locales} archivos en data_raw"]