FROM docker.io/gradle:8.14.9-jdk21 AS builder
WORKDIR /src
COPY build.gradle.kts settings.gradle.kts ./
RUN gradle --no-daemon -q dependencies > /dev/null
COPY src ./src
RUN gradle --no-daemon -q bootJar

FROM mcr.microsoft.com/openjdk/jdk:21-distroless@sha256:89d3948b44bead28ce2433f305e974db882488c52f7fe0e5e8d4edd8aa4d3cb7
ARG GIT_SHA=unknown
ENV APP_VERSION=${GIT_SHA}
COPY --from=builder /src/build/libs/svc-batch.jar /app.jar
USER 65532:65532
EXPOSE 8080
CMD ["-jar", "/app.jar"]
