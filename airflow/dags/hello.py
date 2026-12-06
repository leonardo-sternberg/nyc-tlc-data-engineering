"""First DAG: two tiny tasks to learn the Airflow UI (runs, task states, logs, dependencies).

No schedule: it only runs when triggered by hand in the UI. Safe to delete later.
"""

from airflow.sdk import dag, task
import pendulum


@dag(
    schedule=None,                                        # no automatic runs, trigger by hand
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),   # required, irrelevant without a schedule
    catchup=False,
    tags=["learning"],
)
def hello():

    @task
    def say_hello() -> str:
        """A Python task: runs inside Airflow's own Python. Its return value goes to the next task."""
        message = "Hello from Airflow"
        print(message)                                    # print() ends up in the task log
        return message

    @task.bash
    def show_tools(message: str) -> str:
        """A Bash task: returns the command to run. Checks the project folder and the dbt venv."""
        return (
            f'echo "Previous task said: {message}" && '
            'echo "Project folder: $TLC_PROJECT_DIR" && ls "$TLC_PROJECT_DIR" && '
            '"$TLC_DBT" --version'
        )

    show_tools(say_hello())                               # say_hello runs first, then show_tools


hello()
