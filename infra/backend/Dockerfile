# OPS-809 backend 이미지. build context = backend/ (infra/compose.prototype.yml 참고)
# OPS-816 · 결정 0031: JDK 25(LTS). backend/build.gradle 의 toolchain 버전과 같아야 한다.

FROM eclipse-temurin:25-jdk AS build
WORKDIR /src
COPY gradlew settings.gradle build.gradle ./
COPY gradle gradle
RUN --mount=type=cache,target=/root/.gradle sed -i 's/\r$//' gradlew && chmod +x gradlew && ./gradlew --no-daemon -q dependencies > /dev/null
COPY src src
# 테스트는 호스트의 ./gradlew build 에서 돌린다. 이미지는 실행 파일만 만든다.
RUN --mount=type=cache,target=/root/.gradle ./gradlew --no-daemon -q bootJar -x test && cp build/libs/*-SNAPSHOT.jar /app.jar

FROM eclipse-temurin:25-jre
# Temurin 25 이미지에는 curl이 없다(21 이미지에는 있었음). compose healthcheck(`curl …/actuator/health/*`)와
# `docker compose exec backend curl …` 점검이 쓰므로 설치한다(OPS-816).
RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /var/lib/oht-backend
COPY --from=build /app.jar /app/app.jar
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
