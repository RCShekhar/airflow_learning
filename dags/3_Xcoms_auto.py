from airflow.sdk import dag, task

@dag(dag_id="xcoms_dag_auto", tags=["etl","V1.0"])
def xcoms_dag_auto():

    @task.python
    def extract_task():
        extracted_data = {'data': [1, 2, 3, 4, 5]}
        print("Data extracted:", extracted_data)
        return extracted_data

    @task.python
    def transform_task(extracted_data):
        transformed_data = [x * 2 for x in extracted_data['data']]
        print("Data transformed:", transformed_data)
        return transformed_data

    @task.python
    def load_task(transformed_data):
        print("Data loaded:", transformed_data)

    extracted_data = extract_task()
    transformed_data = transform_task(extracted_data)
    load_task(transformed_data)

    # No need to define dependencies explicitly as they are inferred from the function calls

xcoms_dag_auto()
