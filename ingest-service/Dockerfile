# syntax=docker/dockerfile:1

# ---- Stage 1: build ----------------------------------------------------------
# A full JDK plus the Maven wrapper compiles the code and builds the jar.
# None of this (JDK, Maven, source code, ~/.m2) ends up in the final image.
FROM eclipse-temurin:21-jdk-noble AS build
WORKDIR /workspace

# Copy the build definition first, so the dependency download is cached as its
# own layer and only re-runs when pom.xml changes, not on every code change.
COPY .mvn/ .mvn/
COPY mvnw pom.xml ./
RUN --mount=type=cache,target=/root/.m2 ./mvnw -B -q dependency:go-offline

COPY src/ src/
# Tests run in CI (Phase 2), so they are skipped here to keep image builds fast.
RUN --mount=type=cache,target=/root/.m2 ./mvnw -B -q -DskipTests package \
 && mv target/ingest-service-*.jar app.jar \
 # Split the jar into layers: dependencies change rarely, our code often.
 && java -Djarmode=tools -jar app.jar extract --layers --launcher --destination extracted

# ---- Stage 2: runtime --------------------------------------------------------
# Only a JRE (no compiler), so the image is smaller and has less to scan for CVEs.
FROM eclipse-temurin:21-jre-noble
WORKDIR /app

# A fixed, numeric, non-root user. Kubernetes "runAsNonRoot" (Phase 4) can only
# verify a numeric UID.
RUN groupadd --system --gid 10001 app \
 && useradd --system --uid 10001 --gid app --no-create-home --shell /usr/sbin/nologin app

# Least-changing layer first, so a code change only rebuilds the last small layer.
COPY --from=build /workspace/extracted/dependencies/ ./
COPY --from=build /workspace/extracted/spring-boot-loader/ ./
COPY --from=build /workspace/extracted/snapshot-dependencies/ ./
COPY --from=build /workspace/extracted/application/ ./

USER 10001:10001
EXPOSE 8080

# Size the heap from the container's memory limit instead of the host's RAM.
ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75 -XX:+ExitOnOutOfMemoryError"
ENTRYPOINT ["java", "org.springframework.boot.loader.launch.JarLauncher"]
