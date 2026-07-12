# Spark-Jupyter-MinIO on Kubernetes

This project creates a Docker image with Apache Spark, Jupyter Notebook, and MinIO client for S3A file read/write operations, deployed on a Kubernetes kind cluster.

## Prerequisites

- Docker Desktop with Kubernetes enabled
- kind cluster running
- kubectl configured to use kind cluster

## Build Docker Image

Navigate to the project directory and build the Docker image:

```bash
cd spark-jupyter-minio
docker build -t spark-jupyter-minio:v1 .
```

## Load Image to kind Cluster

Load the Docker image to your kind cluster:

```bash
kind load docker-image spark-jupyter-minio:v1 --name <cluster-name>
```

To get your cluster name:
```bash
kubectl config current-context
```

## Deploy to Kubernetes

Deploy MinIO first (required for S3A operations):

```bash
kubectl apply -f minio-deployment.yaml
kubectl apply -f minio-service.yaml
```

Deploy Spark-Jupyter:

```bash
kubectl apply -f jupyter-deployment.yaml
kubectl apply -f jupyter-service.yaml
```

## Verify Deployment

Check pod status:
```bash
kubectl get pods
```

Check services:
```bash
kubectl get services
```

## Access Jupyter Notebook

The Jupyter Notebook is exposed via NodePort on port 30088.

Access it at: `http://localhost:30088`

## Access MinIO Console

MinIO console is available within the cluster at `http://minio:9001`

To access MinIO console from your local machine, you can port-forward:

```bash
kubectl port-forward service/minio 9001:9001
```

Then access at: `http://localhost:9001`

**Default credentials:**
- Username: `minioadmin`
- Password: `minioadmin`

## Using Spark with S3A

The Spark configuration is pre-configured to work with MinIO S3A:

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("S3A Example") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
    .getOrCreate()

# Write to S3A
df = spark.createDataFrame([(1, "hello"), (2, "world")], ["id", "value"])
df.write.mode("overwrite").csv("s3a://test-bucket/data")

# Read from S3A
df_read = spark.read.csv("s3a://test-bucket/data")
df_read.show()
```

## Create MinIO Bucket

Using MinIO client (mc) from within the Jupyter container:

```python
import subprocess
subprocess.run(["mc", "alias", "set", "local", "http://minio:9000", "minioadmin", "minioadmin"])
subprocess.run(["mc", "mb", "local/test-bucket"])
```

Or use the MinIO Python client:

```python
from minio import Minio
from minio.error import S3Error

client = Minio(
    "minio:9000",
    access_key="minioadmin",
    secret_key="minioadmin",
    secure=False
)

client.make_bucket("test-bucket")
```

## View Logs

View Jupyter logs:
```bash
kubectl logs -l app=spark-jupyter -f
```

View MinIO logs:
```bash
kubectl logs -l app=minio -f
```

## Clean Up

Delete all resources:

```bash
kubectl delete -f jupyter-service.yaml
kubectl delete -f jupyter-deployment.yaml
kubectl delete -f minio-service.yaml
kubectl delete -f minio-deployment.yaml
```

## Troubleshooting

If pods are not starting:
```bash
kubectl describe pod <pod-name>
kubectl logs <pod-name>
```

If image pull errors occur, ensure the image is loaded to kind:
```bash
kind load docker-image spark-jupyter-minio:v1 --name <cluster-name>
```
