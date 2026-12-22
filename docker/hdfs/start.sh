#!/usr/bin/env bash
set -euo pipefail

case "${1:-}" in
  namenode)
    if [[ ! -s /var/hadoop/name/current/VERSION ]]; then
      hdfs namenode -format -nonInteractive
    fi
    exec hdfs namenode
    ;;
  datanode)
    export HDFS_DATANODE_OPTS="${HDFS_DATANODE_OPTS:-} -Ddfs.datanode.hostname=$(hostname)"
    exec hdfs datanode
    ;;
  *)
    exec "$@"
    ;;
esac
