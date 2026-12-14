<table>
    <tr><img style="display: block; float: center; max-width: 80%; height: auto; margin: auto; float: none!important;" src="include/images/airflow.png"/></tr> 
    <tr>
        <td style="padding-top: 100px"> <img src="include/images/metaflow1.png"/>
        <td style="padding-top: 100px"> <img src="include/images/metaflow2.png"/> 
    </tr>
</table>


Overview
========
This demo provides an example of using [Metaflow](https://metaflow.org/) with Apache Airflow.  
  
When it comes to enterprise workflow orchestration, different teams have different needs fulfilled by different tools.  In this demo, consider a Data Engineering team with pre-existing, managed infrastructure for Apache Airflow workflows.  Of their many workflows some create datasets to be used by a Machine Learning team.  The ML team uses Metaflow to package and run model training, prediction and evaluation. The ML team can build their workflows in Python as they like and [export the flows as an Airflow DAG](https://docs.metaflow.org/production/scheduling-metaflow-flows/scheduling-with-airflow) for production orchestration running on Airflow.  
  
In an Enterprise environment Airflow and Metaflow would likely be provided by centralized infrastructure teams or mangaged/hosted services.  In order to demonstrate the Airflow/Metaflow integrations this demo builds with locally running services.

Project services
================

This demo includes the following services running in local Docker containers.

- [**Airflow**](https://airflow.apache.org/):  This includes containers for the API server, scheduler, DAG processor and triggerer.
- [**Metaflow**](https://metaflow.org/): This includes containers for the metadata service, UI and UI backend.
- [**Minio**](https://min.io/): A local object storage to provide object versioning for Metaflow.  
- [**Postgres**](https://www.postgresql.org/): A database to hold state for Airflow and Metaflow.
  
Project directory contents
================

Your Astro project contains the following files and folders:

- **dags**: This folder contains the Python files for your Airflow DAGs. 
- **Dockerfile**: This file contains a versioned Astro Runtime Docker image that provides a differentiated Airflow experience. If you want to execute other commands or overrides at runtime, specify them here. It also patches Metaflow's Airflow DAG generator for Airflow 3 (see `include/patch_metaflow_airflow3.py`).
- **include**: This folder contains a sample Metaflow and the Minio data repository.
- **requirements.txt**: Contains Python packages to be installed in Airflow at startup.
- **.env**: This environment file provides variables for the Airflow, Metaflow and Minio services listed above.

Deploy your project locally
===========================

### Install dependencies
You need Docker and Kubernetes services enabled.

The Metaflow steps run as [KubernetesPodOperator](https://airflow.apache.org/docs/apache-airflow-providers-cncf-kubernetes/stable/operators.html) tasks in Airflow.  Therefore a Kubernetes service is needed.  This demo was built using [Docker Desktop](https://www.docker.com/products/docker-desktop/) which optionally includes Kubernetes services.  To enable Kubernetes:
- Open the Docker Desktop Dashboard
- Click on the Settings (wheel) in the top right
- Select Kubernetes
- Select __Enable Kubernetes__
- Click on __Apply & Restart__ 

### 1. Install Astronomer's [Astro CLI](https://github.com/astronomer/astro-cli)
The Astro CLI is an Apache 2.0 licensed, open-source tool for building Airflow instances and is the fastest and easiest way to be up and running with Airflow in minutes. 
  
For MacOS  
```bash
brew install astro
```
  
For Linux
```bash
curl -sSL install.astronomer.io | sudo bash -s
```
  
### 2. Setup the project directory
```sh
git clone https://github.com/astronomer/airflow-metaflow-demo
cd airflow-metaflow-demo
cp -R ~/.kube/config include/.kube/
```

> This demo uses containers from [Outerbounds](https://outerbounds.com/) for the Metaflow service and UI backend.  The [Metaflow UI](https://gallery.ecr.aws/outerbounds/metaflow_ui) container is based on the nginx image which has platform dependencies. This demo builds its own `metaflow-ui:local` image from https://github.com/Netflix/metaflow-ui, plus `pod_image:local` for the Kubernetes pods that run Metaflow steps. The Astro CLI does not build these images, so build them before starting the project.
  
```bash
git clone https://github.com/Netflix/metaflow-ui include/metaflow-ui
docker build -t metaflow-ui:local include/metaflow-ui
docker build -t pod_image:local include/pod_image
```
  
### 3. Start Airflow, Metaflow and Minio on your local machine

> Before running this command, make sure the following ports on your local machine are available: 3000, 5432, 8080, 8081, 8082, 8083, 9000, 9001. For example, you can use this command on Linux or MacOS to check port 3000 `sudo lsof -i:3000`.

```sh
astro dev start
```
  
This command will spin up 9 Docker containers on your machine including:

- **Postgres**: Airflow's Metadata Database
- **API Server**: The Airflow component that serves the Airflow UI and REST API
- **Scheduler**: The Airflow component responsible for monitoring and triggering tasks
- **DAG Processor**: The Airflow component that parses the files in the `dags` directory
- **Triggerer**: The Airflow component responsible for triggering deferred tasks
- **Metaflow-ui**: The Metaflow frontend UI
- **Metaflow-ui-backend**: The Metaflow UI backend service
- **Metaflow-metadata-service**: The metadata service for Metaflow
- **Minio**: An S3 compatible object storage service
  
Access the UIs for your local project. 
- **Airflow UI**: http://localhost:8080/ (no login needed locally)
- **Metaflow UI**: http://localhost:3000/
- **Minio**: http://localhost:9001/ login is `minioadmin` password is `minioadmin`
  
### 4. Verify all 9 Docker containers were created 
```sh
docker ps | grep -c Up
```
  
### 5. Setup Airflow DAGs
  
This demo environment has already been [configured](https://outerbounds.com/engineering/operations/airflow/#configuring-metaflow-for-airflow) to export Metaflow Flows to Airflow DAGs.

Since metaflow is already installed in the Airflow scheduler we will run the remaining commands from the Airflow Scheduler container.  Connect to the Airflow scheduler container with the Astro CLI.

```sh
astro dev bash -s
```

Trigger the Data Engineering and Feature Engineering DAG
```bash
airflow dags unpause data_engineering_dag
airflow dags trigger data_engineering_dag
```
  
Connect to the Airflow UI to track the status of the [Data Engineering DAG](http://localhost:8080/dags/data_engineering_dag)

### 6. Run the Metaflow workflows `TrainTripDurationFlow` and `PredictTripDurationFlow`
This might be the case where ML teams are using the familiar interface of Metaflow for development before pushing to production.
```bash
cd /usr/local/airflow/include/
python train_taxi_flow.py run
python predict_taxi_flow.py run
```

Connect to the Metaflow UI to track the status of the [Train](http://localhost:3000/TrainTripDurationFlow/1) and [Predict](http://localhost:3000/PredictTripDurationFlow/2) Flows.

#### Optional: run the flows from your own machine (outside Docker and Kubernetes)

ML engineers can also run the same flows from their own machine instead of the scheduler container. Each step then runs as a normal process on your machine. Run details still go to the Metaflow metadata service and data still goes to MinIO, so these runs show up in the Metaflow UI like any other. You need the containers from step 3 running and the features file from step 5.

1. Create a virtual environment with Python 3.14, the version the containers use, and install the same library versions as the containers. Metaflow saves the trained model with pickle, so the versions must match wherever the model is loaded. Create the environment outside the project folder, because the Astro CLI copies the project folder into the Airflow image.

   ```sh
   python3 -m venv ~/.venvs/airflow-metaflow-demo
   source ~/.venvs/airflow-metaflow-demo/bin/activate
   # Installs the metaflow, pandas, pyarrow and scikit-learn versions pinned in requirements.txt
   pip install boto3 $(grep -E '^(metaflow|pandas|pyarrow|scikit-learn)==' requirements.txt)
   ```

2. Point Metaflow at the metadata service and MinIO, which both publish their ports on `localhost`. Inside the containers the same settings are already set in `docker-compose.override.yml`, using `host.docker.internal` instead of `localhost`.

   ```sh
   export METAFLOW_DEFAULT_METADATA=service \
          METAFLOW_SERVICE_URL=http://localhost:8081 \
          METAFLOW_DEFAULT_DATASTORE=s3 \
          METAFLOW_DATASTORE_SYSROOT_S3=s3://metaflow-data/metaflow \
          METAFLOW_DATATOOLS_S3ROOT=s3://metaflow-data/data \
          METAFLOW_S3_ENDPOINT_URL=http://localhost:9000 \
          AWS_ACCESS_KEY_ID=minioadmin AWS_SECRET_ACCESS_KEY=minioadmin
   ```

3. From the project folder, run the flows:

   ```sh
   python include/train_taxi_flow.py run
   python include/predict_taxi_flow.py run
   ```

These runs are recorded under your own user name instead of `astro`. `PredictTripDurationFlow` uses the latest successful training run, whoever started it. Metaflow also creates a `.metaflow/` folder in the folder you run from, which only records the ID of each flow's latest run.

### 7. Export the training and predict Flows as Airflow DAGs for production
```bash
cd /usr/local/airflow/dags
python ../include/train_taxi_flow.py --with kubernetes:image='pod_image:local' --with environment:vars='{"AWS_ACCESS_KEY_ID": "minioadmin", "AWS_SECRET_ACCESS_KEY": "minioadmin"}' airflow create train_taxi_dag.py
python ../include/predict_taxi_flow.py --with kubernetes:image='pod_image:local' --with environment:vars='{"AWS_ACCESS_KEY_ID": "minioadmin", "AWS_SECRET_ACCESS_KEY": "minioadmin"}' airflow create predict_taxi_dag.py
```

Note: By default the `dags` directory is only scanned for new files every 5 minutes.  For this demo the interval was set to 10 seconds via `AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL` on the `dag-processor` service in `docker-compose.override.yml`.  This is not advised in production.
    
### 8. Setup triggering for the `TrainTripDurationFlow` and `PredictTripDurationFlow` DAGs.  
  
The data engineering DAG can be configured to trigger the downstream train and predict DAGs with the TriggerDagRunOperator.  Now that the TrainTripDurationFlow and  PredictTripDurationFlow DAGs are in place edit the `dags/data_engineering_dag.py` file and remove the comments for the lines at the bottom.

```python
    _trigger_train = TriggerDagRunOperator(task_id='trigger_metaflow_train', 
                                           trigger_dag_id='TrainTripDurationFlow',
                                           reset_dag_run=True,
                                           wait_for_completion=True,
                                           deferrable=True)
    
    _trigger_pred = TriggerDagRunOperator(task_id='trigger_metaflow_predict', 
                                          trigger_dag_id='PredictTripDurationFlow',
                                          reset_dag_run=True,
                                          wait_for_completion=True,
                                          deferrable=True)
    _feature_file \
        >> _trigger_train \
            >> _trigger_pred
```  

### 9. Trigger the DAG run again with data engineering, feature engineering, model training and prediction.
```sh
astro dev bash -s
```

Trigger the Data Engineering and Feature Engineering DAG
```bash
airflow dags trigger data_engineering_dag
```
Connect to the [Airflow UI](http://localhost:8080/) to track status of the DAG runs.  After the [Data Engineering DAG](http://localhost:8080/dags/data_engineering_dag) completes it will trigger the [TrainTripDurationFlow](http://localhost:8080/dags/TrainTripDurationFlow) DAG and then the [PredictTripDurationFlow](http://localhost:8080/dags/PredictTripDurationFlow) DAG.

### 10. Add more Metaflow features
You can use many of the typical Metaflow features with this Airflow integration, including: 
- [remote tasks](https://docs.metaflow.org/scaling/remote-tasks/introduction)
- [cloud object storage handlers](https://docs.metaflow.org/scaling/data)
- [secrets](https://docs.metaflow.org/scaling/secrets)
- [dependency management](https://docs.metaflow.org/scaling/dependencies)
- [cards](https://docs.metaflow.org/api/cards)

The open-source Metaflow features that **are not** currently supported for this integration include:
- [event-triggering](https://docs.metaflow.org/api/argoevent)

The Airflow features that **are not** currently supported with this integration include:
- [Airflow Data Aware Scheduling](https://docs.astronomer.io/learn/airflow-datasets) 