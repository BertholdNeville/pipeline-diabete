#!/bin/bash
# Démarrage d'un nœud selon son rôle : master, worker ou jupyter
set -e

# Arrêt propre, déclenché par « docker stop » (signal SIGTERM)
arreter() {
  echo ">>> Arrêt propre du nœud $(hostname)"
  case "$ROLE" in
    master)
      mapred --daemon stop historyserver || true
      yarn   --daemon stop resourcemanager || true
      hdfs   --daemon stop namenode || true
      ;;
    worker)
      yarn --daemon stop nodemanager || true
      hdfs --daemon stop datanode || true
      ;;
  esac
  exit 0
}
trap arreter SIGTERM SIGINT

case "$ROLE" in

  master)
    if [ ! -d /hadoop/dfs/name/current ]; then
      echo ">>> Premier démarrage : formatage du NameNode"
      hdfs namenode -format -force -nonInteractive
    fi
    hdfs   --daemon start namenode
    yarn   --daemon start resourcemanager
    mapred --daemon start historyserver
    ;;

  worker)
    hdfs --daemon start datanode
    yarn --daemon start nodemanager
    ;;

  jupyter)
    echo ">>> Démarrage de JupyterLab"
    exec jupyter lab --ip=0.0.0.0 --port=8888 --no-browser --allow-root \
         --ServerApp.token='' --ServerApp.password='' \
         --notebook-dir=/root/notebooks
    ;;

  *)
    echo "ROLE inconnu : '$ROLE' (attendu : master, worker ou jupyter)" >&2
    exit 1
    ;;
esac

echo ">>> Nœud $(hostname) démarré avec le rôle : $ROLE"

# Garder le conteneur en vie en affichant les journaux
sleep 5
tail -F $HADOOP_HOME/logs/*.log &
wait $!