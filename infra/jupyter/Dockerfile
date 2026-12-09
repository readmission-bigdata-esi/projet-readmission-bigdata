# Image Jupyter du projet : même image que le cluster Spark (même Spark, même Python)
# + JupyterLab et matplotlib pour les notebooks d'analyse.
ARG BASE_IMAGE=readmission/spark:4.1.3
FROM ${BASE_IMAGE}

USER root
# Délai et nouvelles tentatives élevés : le téléchargement depuis PyPI peut être lent.
RUN (pip3 install --no-cache-dir --default-timeout=300 --retries 10 jupyterlab==4.2.5 matplotlib==3.9.2 \
     || pip3 install --no-cache-dir --default-timeout=300 --retries 10 --break-system-packages jupyterlab==4.2.5 matplotlib==3.9.2) \
 && mkdir -p /opt/app/notebooks /tmp/jupyter-home \
 && chown -R spark:spark /opt/app/notebooks /tmp/jupyter-home

# PySpark n'est pas installé avec pip dans l'image Spark : spark-submit l'ajoute au chemin.
# Le noyau Jupyter n'utilise pas spark-submit, on lui indique donc où trouver pyspark et py4j.
RUN ln -sf "$(ls /opt/spark/python/lib/py4j-*-src.zip | head -n 1)" /opt/spark/python/lib/py4j-src.zip
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-src.zip

# Dossier personnel inscriptible pour Jupyter et matplotlib (l'utilisateur spark n'en a pas)
ENV HOME=/tmp/jupyter-home \
    MPLCONFIGDIR=/tmp/jupyter-home/.matplotlib
USER spark
WORKDIR /opt/app/notebooks
EXPOSE 8888
CMD ["jupyter", "lab", "--ip=0.0.0.0", "--port=8888", "--no-browser", \
     "--ServerApp.token=", "--ServerApp.password=", "--ServerApp.root_dir=/opt/app/notebooks"]
