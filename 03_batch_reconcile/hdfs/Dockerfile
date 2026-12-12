FROM apache/hadoop:3.5.0

USER root

RUN mkdir -p /var/lib/hdfs/namenode \
             /var/lib/hdfs/datanode \
             /opt/cdr-hdfs && \
    chown -R hadoop /var/lib/hdfs /opt/cdr-hdfs

COPY conf/core-site.xml /opt/hadoop/etc/hadoop/core-site.xml
COPY conf/hdfs-site.xml /opt/hadoop/etc/hadoop/hdfs-site.xml
COPY entrypoint.sh /opt/cdr-hdfs/entrypoint.sh

ENV HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop
ENV HADOOP_HEAPSIZE_MAX=512
ENV TZ=UTC

USER hadoop

ENTRYPOINT ["/bin/bash", "/opt/cdr-hdfs/entrypoint.sh"]
