#!/usr/bin/env bash
# Entrypoint of the shared Spark image.
#
# Spark on Kubernetes starts executor pods from this image with the argument
# "executor" (and, in cluster mode, the driver pod with "driver"); the
# variables used below are set by Spark's Kubernetes scheduler backend. The
# logic follows resource-managers/kubernetes/docker/src/main/dockerfiles/spark/
# entrypoint.sh of Apache Spark 4.0. Any other command is executed as is, so
# `python -m spark.jobs.streaming.speed_layer` keeps working.
set -euo pipefail

case "${1:-}" in
  executor)
    shift
    # spark.executor.extraJavaOptions arrive as SPARK_JAVA_OPT_0, _1, ...
    mapfile -t java_opts < <(env | grep '^SPARK_JAVA_OPT_' | sort -t_ -k4 -n | sed 's/[^=]*=\(.*\)/\1/')
    exec "${JAVA_HOME}/bin/java" "${java_opts[@]}" \
      -Xms"${SPARK_EXECUTOR_MEMORY}" -Xmx"${SPARK_EXECUTOR_MEMORY}" \
      -cp "${SPARK_HOME}/conf:${SPARK_HOME}/jars/*${SPARK_CLASSPATH:+:${SPARK_CLASSPATH}}" \
      org.apache.spark.scheduler.cluster.k8s.KubernetesExecutorBackend \
      --driver-url "${SPARK_DRIVER_URL}" \
      --executor-id "${SPARK_EXECUTOR_ID}" \
      --cores "${SPARK_EXECUTOR_CORES}" \
      --app-id "${SPARK_APPLICATION_ID}" \
      --hostname "${SPARK_EXECUTOR_POD_IP}" \
      --resourceProfileId "${SPARK_RESOURCE_PROFILE_ID}" \
      --podName "${SPARK_EXECUTOR_POD_NAME}"
    ;;
  driver)
    shift
    exec "${SPARK_HOME}/bin/spark-submit" \
      --conf "spark.driver.bindAddress=${SPARK_DRIVER_BIND_ADDRESS}" \
      --deploy-mode client "$@"
    ;;
  *)
    exec "$@"
    ;;
esac
