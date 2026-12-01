# Image unique utilisée par spark-master, spark-worker et jupyter :
# même version de Spark ET même Python partout (sinon erreur de version driver/executor).
FROM apache/spark:4.0.4-python3

USER root
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
# Alias « python » pour utiliser les mêmes commandes qu'en local
RUN ln -sf /usr/bin/python3 /usr/bin/python

# Répertoire de travail = projet monté en volume
WORKDIR /home/projet
USER spark
