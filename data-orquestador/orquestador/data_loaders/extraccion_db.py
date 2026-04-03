if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader

from mage_ai.settings.repo import get_repo_path
from mage_ai.io.config import ConfigFileLoader
from mage_ai.io.postgres import Postgres
from os import path
import pandas as pd

@data_loader
def load_metadata_and_dims(*args, **kwargs):
    config_path = path.join(get_repo_path(), 'io_config.yaml')
    config_profile = 'default'

    with Postgres.with_config(ConfigFileLoader(config_path, config_profile)) as loader:
        print("Conectando a PostgreSQL")
        
        # Obtenemos cuántos datos hay en total para calcular los chunks luego
        query_count = "SELECT COUNT(*) FROM raw.ny_taxi_trips;"
        total_rows = int(loader.load(query_count).iloc[0, 0])
        print(f"Total de registros en raw: {total_rows:,}")

        # Extraemos solo valores únicos para construir las dimensiones en memoria
        query_dims = """
            SELECT DISTINCT vendor_id, payment_type as payment_type_id, 
                            pu_location_id, do_location_id 
            FROM raw.ny_taxi_trips;
        """
        df_dims = loader.load(query_dims)

    # Pasamos este diccionario ligero al Transformer
    return {
        'total_rows': total_rows,
        'df_dims': df_dims
    }