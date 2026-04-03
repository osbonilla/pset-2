# Configuración para el Trigger
if 'custom' not in globals():
    from mage_ai.data_preparation.decorators import custom
from mage_ai.orchestration.triggers.api import trigger_pipeline

@custom
def trigger_clean_pipeline(*args, **kwargs):
    print("Ingesta Raw completada con éxito.")
    print("Ejecución del clean_transformation_pipeline...")
    
    PIPELINE_CLEAN_ID = 'clean_transformation_pipeline'

    TRIGGER_NAME = 'trigger_api_clean'
    
    try:
        trigger_pipeline(
            PIPELINE_CLEAN_ID,
            variables={},           
            check_status=True,      
            error_on_failure=True,  
            schedule_name=TRIGGER_NAME
        )
        print("Pipeline clean ejecutado y finalizado correctamente.")
    except Exception as e:
        raise ValueError(f"Falló la ejecución del pipeline clean: {e}")
        
    return "Orquestación encadenada finalizada."