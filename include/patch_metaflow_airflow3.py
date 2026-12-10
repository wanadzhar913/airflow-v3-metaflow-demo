"""Make Metaflow's `airflow create` output DAGs that load on Airflow 3.

Metaflow copies metaflow/plugins/airflow/airflow_utils.py into every DAG file
it generates, and that module still targets Airflow 2. This script rewrites
the Airflow 2-only parts of the installed copy. The Dockerfile runs it at
build time, so DAGs generated inside the containers work on Airflow 3.

Each replacement must match exactly once: if a Metaflow upgrade changes the
file, the image build fails here instead of producing DAGs that fail later.
"""

import importlib.util
import sys

MARKER = "# Patched for Airflow 3 by include/patch_metaflow_airflow3.py\n"

PATCHES = [
    # Airflow 3 removed DAG(schedule_interval=...); the argument is now `schedule`.
    (
        "        return dict(**self._args, user_defined_filters=self.filters)",
        "        args = dict(self._args)\n"
        '        if "schedule_interval" in args:\n'
        '            args["schedule"] = args.pop("schedule_interval")\n'
        "        return dict(**args, user_defined_filters=self.filters)",
    ),
    # Newer providers no longer list their versions in get_provider_info().
    (
        '    return get_provider_info()["versions"][0]',
        "    from importlib.metadata import version\n\n"
        '    return version("apache-airflow-providers-cncf-kubernetes")',
    ),
    # Modules removed in Airflow 3 / cncf-kubernetes provider 10.
    (
        "    from airflow.kubernetes.secret import Secret",
        "    from airflow.providers.cncf.kubernetes.secret import Secret",
    ),
    (
        "from airflow.providers.cncf.kubernetes.operators.kubernetes_pod import (",
        "from airflow.providers.cncf.kubernetes.operators.pod import (",
    ),
    (
        "from airflow.sensors.external_task_sensor import ExternalTaskSensor",
        "from airflow.providers.standard.sensors.external_task import ExternalTaskSensor",
    ),
    # Airflow 3 task instances have no job_id; ti.id is the task instance's UUID.
    (
        '    AIRFLOW_JOB_ID = "{{ ti.job_id }}"',
        '    AIRFLOW_JOB_ID = "{{ ti.id }}"',
    ),
]


def main():
    path = importlib.util.find_spec("metaflow.plugins.airflow.airflow_utils").origin
    with open(path) as f:
        src = f.read()
    if src.startswith(MARKER):
        print(f"{path} is already patched")
        return
    for old, new in PATCHES:
        count = src.count(old)
        if count != 1:
            sys.exit(f"Expected 1 match in {path}, found {count}: {old!r}")
        src = src.replace(old, new)
    with open(path, "w") as f:
        f.write(MARKER + src)
    print(f"Patched {path} for Airflow 3")


if __name__ == "__main__":
    main()
