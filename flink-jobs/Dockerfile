FROM maven:3.10.2-eclipse-temurin-21-alpine AS build
WORKDIR /build
COPY pom.xml .
COPY src ./src
RUN --mount=type=cache,target=/root/.m2 mvn -B -ntp package

FROM flink:2.3.1-scala_2.12-java21
COPY --from=build /build/target/telemetry-job.jar /opt/flink/usrlib/telemetry-job.jar
COPY submit-telemetry.sh /opt/flink/submit-telemetry.sh
