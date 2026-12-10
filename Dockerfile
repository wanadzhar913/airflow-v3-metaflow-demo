FROM astrocrpublic.azurecr.io/runtime:3.3-12

# Metaflow's `airflow create` still writes Airflow 2 DAGs; patch it for Airflow 3.
USER root
RUN python include/patch_metaflow_airflow3.py
USER astro
