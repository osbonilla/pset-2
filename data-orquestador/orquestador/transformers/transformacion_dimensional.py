if 'transformer' not in globals():
    from mage_ai.data_preparation.decorators import transformer

import pandas as pd

@transformer
def transform_dimensions(data_dict: dict, *args, **kwargs):
    df_dims = data_dict['df_dims']
    total_rows = data_dict['total_rows']
    
    # Estandarizamos columnas
    df_dims.columns = [col.lower().strip() for col in df_dims.columns]
    
    print("Construyendo tablas de dimensiones")

    # Dimensión Vendor 
    dim_vendor = df_dims[['vendor_id']].drop_duplicates().dropna().reset_index(drop=True)
    dim_vendor['vendor_id'] = dim_vendor['vendor_id'].astype(int)
    dim_vendor['vendor_name'] = dim_vendor['vendor_id'].map({1: 'Creative Mobile', 2: 'VeriFone'}).fillna('Unknown')

    # Dimensión Payment Type 
    dim_payment_type = df_dims[['payment_type_id']].drop_duplicates().dropna().reset_index(drop=True)
    dim_payment_type['payment_type_id'] = pd.to_numeric(dim_payment_type['payment_type_id'], errors='coerce').fillna(99).astype(int)
    payment_map = {1: 'Credit card', 2: 'Cash', 3: 'No charge', 4: 'Dispute', 5: 'Unknown', 6: 'Voided trip'}
    dim_payment_type['payment_name'] = dim_payment_type['payment_type_id'].map(payment_map).fillna('Other')

    # Dimensión Ubicaciones
    dim_pickup_location = df_dims[['pu_location_id']].drop_duplicates().dropna().reset_index(drop=True)
    dim_dropoff_location = df_dims[['do_location_id']].drop_duplicates().dropna().reset_index(drop=True)

    # Retornamos las dimensiones listas y el total_rows intacto para el Exporter
    return {
        'total_rows': total_rows,
        'dim_vendor': dim_vendor,
        'dim_payment_type': dim_payment_type,
        'dim_pickup_location': dim_pickup_location,
        'dim_dropoff_location': dim_dropoff_location
    }