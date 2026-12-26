from airflow.sdk import dag, task

@dag(dag_id="xcoms_dag_manual", tags=["etl","V1.0"])
def xcoms_dag_manual():

    @task.python
    def extract_task(**xcom_args):
        ti = xcom_args['ti']
        extracted_data = {'data': [1, 2, 3, 4, 5]}
        print("Data extracted:", extracted_data)
        ti.xcom_push( key='extracted_data', value=extracted_data)

    @task.python
    def transform_task(**xcom_args):
        ti = xcom_args['ti']
        extracted_data = ti.xcom_pull(task_ids="extract_task", key='extracted_data')
        transformed_data = [x * 2 for x in extracted_data['data']]
        print("Data transformed:", transformed_data)
        ti.xcom_push(key='transformed_data', value=transformed_data)

    @task.python
    def load_task(**xcom_args):
        ti = xcom_args['ti']
        transformed_data = ti.xcom_pull(task_ids="transform_task", key='transformed_data')
        original_data = ti.xcom_pull(task_ids="extract_task", key='extracted_data')
        print("Data loaded:", transformed_data)
        print("Original Data:", original_data)

    extracted_data = extract_task()
    transformed_data = transform_task()
    load=load_task()

    extracted_data >> transformed_data >> load

    # No need to define dependencies explicitly as they are inferred from the function calls

xcoms_dag_manual()
