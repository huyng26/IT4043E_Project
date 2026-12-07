#!/usr/bin/env bash
# Three uses of one image:
#   executor              started by the Spark driver through the Kubernetes API
#   driver MODULE ARGS    client-mode driver: `python -m MODULE ARGS` on this cluster
#   anything else         run as given (verify/cutoff commands, local-mode jobs)
set -euo pipefail

case "${1:-}" in
executor)
  # Spark passes JVM options as SPARK_JAVA_OPT_0, SPARK_JAVA_OPT_1, ...
  java_options=()
  index=0
  while name="SPARK_JAVA_OPT_${index}"; [[ -n "${!name+set}" ]]; do
    java_options+=("${!name}")
    index=$((index + 1))
  done
  exec tini -s -- java "${java_options[@]}" \
    "-Xms${SPARK_EXECUTOR_MEMORY}" "-Xmx${SPARK_EXECUTOR_MEMORY}" \
    -cp "${SPARK_HOME}/jars/*" \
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
  export SPARK_CONF_DIR=/tmp/spark-conf
  mkdir -p "${SPARK_CONF_DIR}"
  {
    cat "${SPARK_DEFAULTS_FILE}"
    echo
    # Executors call back to this pod and are garbage-collected with it.
    echo "spark.driver.host ${POD_IP}"
    echo "spark.kubernetes.driver.pod.name ${POD_NAME}"
  } > "${SPARK_CONF_DIR}/spark-defaults.conf"
  exec tini -s -- python -m "$@"
  ;;
*)
  exec tini -s -- "$@"
  ;;
esac
