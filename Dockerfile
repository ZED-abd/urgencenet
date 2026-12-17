FROM spark:3.5.6-scala2.12-java17-python3-ubuntu
USER root
RUN python3 -m pip install --no-cache-dir --retries 8 --timeout 60 \
    jupyterlab==4.2.5 nbconvert==7.16.6 kafka-python==2.2.21 graphframes-py==0.12.3 matplotlib==3.10.1
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
ENV PYSPARK_PYTHON=/usr/bin/python3
WORKDIR /projet

