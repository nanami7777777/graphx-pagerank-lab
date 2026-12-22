FROM --platform=$BUILDPLATFORM maven:3.9-eclipse-temurin-17 AS compiler
WORKDIR /build
COPY job/pom.xml .
COPY job/src src
RUN mvn -B -ntp package && mkdir /state

FROM apache/spark:3.5.8-java17-python3@sha256:dbe5f3b3926b01fa0b818ae8463c2994bfd2945d8db96d2337e23dc62d6fa73d
LABEL org.opencontainers.image.source="https://github.com/nanami7777777/graphx-pagerank-lab"
USER root
COPY --from=compiler --chown=185:0 /state/ /app/state/
COPY --from=compiler /build/target/graphx-pagerank.jar /app/graphx-pagerank.jar
COPY docker/hdfs/core-site.xml docker/hdfs/hdfs-site.xml /opt/spark/conf/
COPY docker/spark/log4j2.properties /opt/spark/conf/
COPY web/app.py /app/
COPY web/static /app/static
COPY data/demo.txt /app/data/demo.txt
WORKDIR /app
USER 185
ENTRYPOINT []
