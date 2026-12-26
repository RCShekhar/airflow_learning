from airflow.sdk import dag, task
from airflow.operators.bash import BashOperator

@dag(dag_id="operator_dag", tags=["etl","V1.2"])
def operator_dag():
    @task.python
    def first_task():
        print("This is First task")

    @task.bash
    def bash_task_modern():
        return 'echo $(ls -l)'

    bash_old = BashOperator(
        task_id='bash_task_old',
        bash_command='echo $(ls -l)',
    )

    # Define task dependencies
    first = first_task()
    bash = bash_task_modern()

    first >> bash >> bash_old

operator_dag()