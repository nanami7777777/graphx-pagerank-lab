FROM --platform=$BUILDPLATFORM eclipse-temurin:11-jre-jammy AS distribution
ARG TARGETARCH
RUN set -eux; \
    case "$TARGETARCH" in \
      amd64) archive=hadoop-3.4.2-lean; digest=53582b3dae515316933c8486cdbd688a93530deb4bcc842e6a599f33dfeb51b17d79f61dc15b6febe95715325c2d2f4fc503bfae6ec3226851644ba7ebae8930 ;; \
      arm64) archive=hadoop-3.4.2-aarch64-lean; digest=d99a36c499d445152bb097531b3746d2bb4130c801d50fffa93aff63a13b43db135d06d636f9aaf6fcae5ebb882a069bd07ce53ade8edb66cff37b839049a2d9 ;; \
    esac; \
    path="hadoop/common/hadoop-3.4.2/$archive.tar.gz"; \
    curl -fsSL --connect-timeout 15 --retry 2 "https://dlcdn.apache.org/$path" -o /tmp/hadoop.tgz || \
      curl -fsSL --connect-timeout 15 --retry 2 "https://archive.apache.org/dist/$path" -o /tmp/hadoop.tgz; \
    echo "$digest  /tmp/hadoop.tgz" | sha512sum -c -; \
    mkdir /opt/hadoop; \
    tar -xzf /tmp/hadoop.tgz -C /opt/hadoop --strip-components=1; \
    rm /tmp/hadoop.tgz
FROM eclipse-temurin:11-jre-jammy
LABEL org.opencontainers.image.source="https://github.com/nanami7777777/graphx-pagerank-lab"
ENV HADOOP_HOME=/opt/hadoop \
    HADOOP_HEAPSIZE_MAX=512m \
    PATH=/opt/hadoop/bin:$PATH
COPY --from=distribution /opt/hadoop /opt/hadoop
COPY docker/hdfs/core-site.xml docker/hdfs/hdfs-site.xml /opt/hadoop/etc/hadoop/
COPY --chmod=755 docker/hdfs/start.sh /usr/local/bin/start-hdfs
ENTRYPOINT ["/usr/local/bin/start-hdfs"]
