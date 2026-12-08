# syntax=docker/dockerfile:1

# Spring Boot 공식 문서(Container Images > Dockerfiles)의 계층 추출 방식을 따른다.
# 문서 예시는 미리 빌드한 jar를 복사하지만, JDK 없이 Docker만으로 이미지를 만들 수 있도록 빌드 단계를 앞에 더했다.

# 1단계: Gradle로 실행 가능한 jar를 만든다. 캐시 마운트로 다시 빌드할 때 Gradle과 의존성을 새로 받지 않는다
FROM bellsoft/liberica-openjdk-debian:21 AS build
WORKDIR /workspace
COPY gradlew settings.gradle build.gradle ./
COPY gradle gradle
COPY src/main src/main
RUN --mount=type=cache,target=/root/.gradle ./gradlew bootJar --no-daemon

# 2단계: jar를 의존성, 로더, 애플리케이션 계층으로 푼다. 코드만 바뀌면 마지막 계층만 바뀐다
FROM bellsoft/liberica-openjre-debian:21-cds AS builder
WORKDIR /builder
COPY --from=build /workspace/build/libs/*.jar application.jar
RUN java -Djarmode=tools -jar application.jar extract --layers --destination extracted

# 3단계: 실행 이미지. 권한이 필요 없으므로 고정 UID의 일반 사용자로 실행한다
FROM bellsoft/liberica-openjre-debian:21-cds
RUN groupadd --system --gid 10001 wikibard \
 && useradd --system --uid 10001 --gid wikibard --no-log-init wikibard
WORKDIR /application
COPY --from=builder /builder/extracted/dependencies/ ./
COPY --from=builder /builder/extracted/spring-boot-loader/ ./
COPY --from=builder /builder/extracted/snapshot-dependencies/ ./
COPY --from=builder /builder/extracted/application/ ./
# 컨테이너 로그는 표준 출력으로만 남겨 docker logs로 본다. 파일 로그(logging.file.name)는 끈다
ENV LOGGING_FILE_NAME=""
USER wikibard
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "application.jar"]
