# syntax=docker/dockerfile:1.7
# One Dockerfile for all three services. Pick the service with --build-arg MODULE=<name>.
# Multi-stage: the JDK + Maven build image is thrown away, and only a small JRE image ships.

FROM maven:3.9-eclipse-temurin-21 AS build
ARG MODULE
WORKDIR /src
# Copy POMs first so dependency resolution is cached separately from source changes.
COPY pom.xml .
COPY common/pom.xml common/
COPY mock-gateway/pom.xml mock-gateway/
COPY webhook-ingestion/pom.xml webhook-ingestion/
COPY event-processor/pom.xml event-processor/
COPY e2e-tests/pom.xml e2e-tests/
COPY common/src common/src
COPY ${MODULE}/src ${MODULE}/src
# -pl <module> -am builds just this service plus what it depends on (common).
# The cache mount keeps ~/.m2 between builds, so re-builds do not re-download the internet.
RUN --mount=type=cache,target=/root/.m2 \
    mvn -B -q -pl ${MODULE} -am package -DskipTests \
 && cp ${MODULE}/target/${MODULE}-*.jar /app.jar

FROM eclipse-temurin:21-jre-alpine
# Run as a non-root user.
RUN addgroup -S app && adduser -S app -G app
USER app
WORKDIR /app
COPY --from=build /app.jar app.jar
# Size the heap from the container memory limit instead of the host's RAM.
ENV JAVA_OPTS="-XX:MaxRAMPercentage=75 -XX:+ExitOnOutOfMemoryError"
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/app.jar"]
