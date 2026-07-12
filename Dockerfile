# ─────────────────────────────────────────────────────────────────────────────
# Stage 1 — build the fat jar
# ─────────────────────────────────────────────────────────────────────────────
FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /app

# Cache dependency layer separately so re-builds are fast when only src changes
COPY pom.xml .
RUN mvn -q dependency:go-offline -DskipTests

COPY src ./src
RUN mvn -q -DskipTests package

# ─────────────────────────────────────────────────────────────────────────────
# Stage 2 — minimal JRE runtime image
# ─────────────────────────────────────────────────────────────────────────────
FROM eclipse-temurin:17-jre-alpine
WORKDIR /app

# Add a non-root user for security
RUN addgroup -S appgroup && adduser -S appuser -G appgroup
USER appuser

COPY --from=build /app/target/kafka-mastery-*.jar app.jar

EXPOSE 8090

# Activate the 'docker' Spring profile so it uses broker:29092 (INTERNAL listener)
ENV SPRING_PROFILES_ACTIVE=docker

ENTRYPOINT ["java", \
  "-Xmx512m", \
  "-Xms256m", \
  "-XX:+UseG1GC", \
  "-XX:MaxGCPauseMillis=100", \
  "-jar", "app.jar"]
