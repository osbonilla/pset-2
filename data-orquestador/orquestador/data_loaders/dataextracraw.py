import dask.dataframe as dd

if 'data_loader' not in globals():
    from mage_ai.data_preparation.decorators import data_loader
    
if 'test' not in globals():
    from mage_ai.data_preparation.decorators import test

@data_loader
def load_data(*args, **kwargs):
    URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2025-01.parquet"
    print(f'Iniciando la lectura perezosa desde: {URL}')

    # Dask
    ddf = dd.read_parquet(URL, engine='pyarrow')
    
    print(f'Grafo Dask creado. Número de chunks automáticos: {ddf.npartitions}')
    return ddf

@test
def test_output(output, *args) -> None:
    """
    Template code for testing the output of the block.
    """
    assert output is not None, 'The output is undefined'