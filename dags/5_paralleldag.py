from airflow.sdk import dag, task

@dag(dag_id="parallel_dag", tags=["V1.0"])
def parallel_dag():

    @task.python(task_id="extract_task")
    def extract_task(**context):
        extracted_data = {
            "api_data": [1,2,3],
            "db_data": [4,5,6],
            "file_data": [7,8,9]
        }
        print("Data extracted:", extracted_data)
        ti = context['ti']
        ti.xcom_push(key='extracted_data', value=extracted_data)

    @task.python(task_id="api_transform_task")
    def api_transform_task(**context):
        ti = context['ti']
        extracted_data = ti.xcom_pull(task_ids="extract_task", key='extracted_data')
        api_transformed_data = [x * 10 for x in extracted_data['api_data']]
        print("API Data transformed:", api_transformed_data)
        ti.xcom_push(key='api_transformed_data', value=api_transformed_data)

    @task.python(task_id="db_transform_task")
    def db_transform_task(**context):
        ti = context['ti']
        extracted_data = ti.xcom_pull(task_ids="extract_task", key='extracted_data')
        db_transformed_data = [x * 20 for x in extracted_data['db_data']]
        print("DB Data transformed:", db_transformed_data)
        ti.xcom_push(key='db_transformed_data', value=db_transformed_data)

    @task.python(task_id="file_transform_task")
    def file_transform_task(**context):
        ti = context['ti']
        extracted_data = ti.xcom_pull(task_ids="extract_task", key='extracted_data')
        file_transformed_data = [x * 30 for x in extracted_data['file_data']]
        print("File Data transformed:", file_transformed_data)
        ti.xcom_push(key='file_transformed_data', value=file_transformed_data)

    @task.python(task_id="load_task")
    def load_task(**context):
        ti = context['ti']
        api_transformed_data = ti.xcom_pull(task_ids="api_transform_task", key='api_transformed_data')
        db_transformed_data = ti.xcom_pull(task_ids="db_transform_task", key='db_transformed_data')
        file_transformed_data = ti.xcom_pull(task_ids="file_transform_task", key='file_transformed_data')

        print("Loading API Data:", api_transformed_data)
        print("Loading DB Data:", db_transformed_data)
        print("Loading File Data:", file_transformed_data)

    extracted_data = extract_task()
    api_transformed_data = api_transform_task()
    db_transformed_data = db_transform_task()
    file_transformed_data = file_transform_task()
    load_data = load_task()

    extracted_data >> [api_transformed_data, db_transformed_data, file_transformed_data] >> load_data

parallel_dag()
