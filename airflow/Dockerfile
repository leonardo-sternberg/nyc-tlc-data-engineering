# Airflow image for this project: the official Airflow 3.3.2 image (Python 3.12) plus a separate virtual
# environment with dbt and the Google Cloud libraries used by the pipeline/ modules.
#
# Why a separate environment: Airflow pins hundreds of packages (its "constraints"). Installing dbt into
# Airflow's own Python could upgrade or downgrade one of them and break Airflow. In its own venv, dbt and
# the pipeline code get exactly the versions in ../requirements.txt, and Airflow stays untouched.
# Tasks call that environment explicitly: $TLC_PYTHON -m pipeline.upload_to_gcs ..., $TLC_DBT build ...

FROM apache/airflow:3.3.2-python3.12

# The official image runs as the `airflow` user (uid 50000); the venv is created in its home folder.
ENV TLC_VENV=/home/airflow/tlc-venv
ENV TLC_PYTHON=${TLC_VENV}/bin/python \
    TLC_DBT=${TLC_VENV}/bin/dbt

# Same pins as ../requirements.txt (keep them in sync).
RUN python -m venv ${TLC_VENV} \
 && ${TLC_PYTHON} -m pip install --no-cache-dir \
        dbt-core==1.12.7 \
        dbt-bigquery==1.12.4 \
        google-cloud-storage==3.17.1 \
        google-cloud-bigquery==3.47.0 \
 && ${TLC_DBT} --version
