from metaflow import FlowSpec, step, namespace

# Inside the Airflow scheduler container these env vars are already set.
# To run outside the container (services up via `astro dev start`, in a venv
# with the Metaflow/pandas/pyarrow/scikit-learn versions from requirements.txt):
#
#   export METAFLOW_DEFAULT_METADATA=service \
#          METAFLOW_SERVICE_URL=http://localhost:8081 \
#          METAFLOW_DEFAULT_DATASTORE=s3 \
#          METAFLOW_DATASTORE_SYSROOT_S3=s3://metaflow-data/metaflow \
#          METAFLOW_DATATOOLS_S3ROOT=s3://metaflow-data/data \
#          METAFLOW_S3_ENDPOINT_URL=http://localhost:9000 \
#          AWS_ACCESS_KEY_ID=minioadmin AWS_SECRET_ACCESS_KEY=minioadmin
#   python include/train_taxi_flow.py run

namespace('user:astro')
class TrainTripDurationFlow(FlowSpec):

	@step
	def start(self):
		from metaflow import S3
		import pandas as pd

		with S3() as s3:
			data=s3.get('s3://taxi-data/taxi_features.parquet')
			self.taxi_data = pd.read_parquet(data.path)

		self.X = self.taxi_data.drop(self.taxi_data[['pickup_location_id', 'dropoff_location_id', 'hour_of_day', 'trip_duration_seconds', 'trip_distance']], axis=1)
		self.y = self.taxi_data[['trip_duration_seconds']]
		self.next(self.train_model)

	@step
	def train_model(self):
		from sklearn.model_selection import train_test_split
		from sklearn.linear_model import LinearRegression
		from sklearn.metrics import mean_squared_error

		X_train, X_test, y_train, y_test = train_test_split(self.X, self.y, test_size=0.33, random_state=42)
		
		self.lr = LinearRegression().fit(X_train, y_train)

		self.y_pred = self.lr.predict(self.X).reshape(-1)

		self.mse = mean_squared_error(y_true = y_test, y_pred=self.lr.predict(X_test).reshape(-1))
		self.next(self.end)

	@step
	def end(self):

		self.pred_distribution = {
			'pred_std': self.y_pred.std(),
			'pred_mean': self.y_pred.mean()
		}
		
		self.feature_distributions = {}
		for feature in ['hour_of_day', 'trip_distance']:
			self.feature_distributions.update({
				feature+'_std': self.taxi_data[feature].astype('float').std(),
				feature+'_mean': self.taxi_data[feature].astype('float').mean()
				      })

if __name__ == '__main__':
    TrainTripDurationFlow()