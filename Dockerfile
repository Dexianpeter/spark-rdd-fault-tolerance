FROM spark:3.5.9-scala2.12-java17-python3-ubuntu

WORKDIR /opt/spark

ENV PYSPARK_PYTHON=python3
ENV PYTHONUNBUFFERED=1
