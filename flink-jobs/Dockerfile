FROM maven:3.10.2-eclipse-temurin-21-alpine AS build
ARG MAVEN_REPO_CENTRAL=https://repo.maven.apache.org/maven2
WORKDIR /build
COPY pom.xml .
COPY src ./src
RUN --mount=type=cache,id=iot-streaming-maven-${MAVEN_REPO_CENTRAL},target=/root/.m2,sharing=locked \
    mvn -B -ntp -C package

FROM flink:2.3.1-scala_2.12-java21
COPY --from=build /build/target/telemetry-job.jar /opt/flink/usrlib/telemetry-job.jar
COPY submit-telemetry.sh /opt/flink/submit-telemetry.sh
