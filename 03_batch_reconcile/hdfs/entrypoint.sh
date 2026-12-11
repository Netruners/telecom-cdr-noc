#!/usr/bin/env bash
set -euo pipefail

case "${1:-}" in
    namenode)
        NAME_DIR=/var/lib/hdfs/namenode

        if [ -f "$NAME_DIR/current/VERSION" ]; then
            echo "Existing NameNode metadata found."
        elif [ -z "$(ls -A "$NAME_DIR")" ]; then
            echo "Formatting new NameNode volume."
            hdfs namenode -format -nonInteractive
        else
            echo "ERROR: NameNode directory is not empty but VERSION is missing."
            exit 1
        fi

        exec hdfs namenode
        ;;

    datanode)
        exec hdfs datanode
        ;;

    *)
        echo "Expected namenode or datanode"
        exit 1
        ;;
esac
