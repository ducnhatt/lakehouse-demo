from airflow.sdk import dag, task


@dag(schedule=None, catchup=False, max_active_runs=1)
def airflow_smoke_test():
    @task
    def check_scheduler():
        print("Airflow scheduler executed the test task successfully.")

    check_scheduler()


airflow_smoke_test()
