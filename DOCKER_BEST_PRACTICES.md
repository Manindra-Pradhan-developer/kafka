# Docker & Kafka Deployment Best Practices Guide

## 📋 Table of Contents
1. [Overview](#overview)
2. [Build Best Practices](#build-best-practices)
3. [Docker Image Best Practices](#docker-image-best-practices)
4. [Docker Compose Best Practices](#docker-compose-best-practices)
5. [Deployment Workflow](#deployment-workflow)
6. [Monitoring & Observability](#monitoring--observability)
7. [Security Best Practices](#security-best-practices)
8. [Performance Optimization](#performance-optimization)
9. [Troubleshooting](#troubleshooting)

---

## Overview

This guide covers industry best practices for building, containerizing, and deploying Spring Boot applications with Kafka, Prometheus, and Grafana using Docker.

### Architecture Components
- **Spring Boot App**: Main application with Kafka integration
- **Kafka**: Message broker (KRaft mode - no Zookeeper)
- **Kafka UI**: Web interface for Kafka management
- **Prometheus**: Metrics collection and storage
- **Grafana**: Metrics visualization and dashboards

---

## Build Best Practices

### 1. Multi-Stage Docker Builds ✅

**Why**: Reduces final image size by 60-80% by excluding build tools and dependencies.

```dockerfile
# Build stage - includes Maven and build tools
FROM maven:3.9-eclipse-temurin-17-alpine AS build
# ... build steps ...

# Runtime stage - only JRE and application JAR
FROM eclipse-temurin:17-jre-alpine AS runtime
# ... runtime configuration ...
```

**Benefits**:
- Build stage: ~500MB
- Runtime stage: ~200MB
- Faster deployments and reduced storage costs

### 2. Layer Caching Optimization ✅

**Strategy**: Copy files in order of change frequency (least → most)

```dockerfile
# 1. Copy POM first (changes rarely)
COPY pom.xml .
RUN mvn dependency:go-offline

# 2. Copy source code (changes frequently)
COPY src ./src
RUN mvn package
```

**Impact**: 
- First build: 3-5 minutes
- Subsequent builds with code changes only: 30-60 seconds

### 3. Use .dockerignore ✅

**Purpose**: Exclude unnecessary files from build context

```
# .dockerignore
.git
*.md
target/test-classes/
node_modules/
.env
```

**Benefits**:
- Faster builds (smaller context)
- Better security (excludes secrets)
- Reduced image size

---

## Docker Image Best Practices

### 1. Security Hardening ✅

#### Use Non-Root User
```dockerfile
RUN addgroup -g 1001 -S appuser && \
    adduser -u 1001 -S appuser -G appuser
USER appuser
```

**Why**: Prevents privilege escalation attacks

#### Keep Base Images Updated
```dockerfile
FROM eclipse-temurin:17-jre-alpine
RUN apk upgrade --no-cache
```

### 2. Signal Handling (PID 1 Problem) ✅

**Problem**: Java apps don't handle SIGTERM properly when PID 1

**Solution**: Use `dumb-init` or `tini`
```dockerfile
RUN apk add --no-cache dumb-init
ENTRYPOINT ["/usr/bin/dumb-init", "--"]
CMD ["java", "-jar", "app.jar"]
```

**Benefits**:
- Graceful shutdown
- Proper signal forwarding
- Zombie process reaping

### 3. Health Checks ✅

```dockerfile
HEALTHCHECK --interval=30s --timeout=10s --start-period=60s --retries=3 \
  CMD wget --no-verbose --tries=1 --spider http://localhost:8090/actuator/health || exit 1
```

**Why**: 
- Container orchestrators can detect unhealthy containers
- Automatic restarts on failure
- Better monitoring

### 4. Resource Limits ✅

```dockerfile
ENV JAVA_OPTS="-Xmx512m -Xms256m -XX:+UseG1GC"
```

**Best Practices**:
- Set memory limits 20-30% lower than container limit
- Use G1GC for containers (better for limited memory)
- Enable JVM container awareness (automatic in Java 17+)

---

## Docker Compose Best Practices

### 1. Use Named Networks ✅

```yaml
networks:
  kafka-network:
    driver: bridge
    name: kafka-network
```

**Benefits**:
- Service isolation
- DNS-based service discovery
- Better security

### 2. Dependency Management ✅

```yaml
depends_on:
  kafka:
    condition: service_healthy
```

**Why**: Ensures services start in correct order

### 3. Volume Management ✅

```yaml
volumes:
  kafka-data:
    driver: local
    name: kafka-data
```

**Types**:
- **Named volumes**: Persistent data (databases, Kafka logs)
- **Bind mounts**: Configuration files
- **tmpfs**: Temporary data

### 4. Resource Constraints ✅

```yaml
deploy:
  resources:
    limits:
      memory: 768M
      cpus: '1.0'
    reservations:
      memory: 512M
```

**Why**: Prevents one service from consuming all resources

### 5. Health Checks in Compose ✅

```yaml
healthcheck:
  test: wget --no-verbose --tries=1 --spider http://localhost:8080 || exit 1
  interval: 30s
  timeout: 10s
  retries: 3
  start_period: 60s
```

**Parameters**:
- `interval`: How often to check
- `timeout`: Max time for check
- `retries`: Failures before unhealthy
- `start_period`: Grace period for startup

### 6. Restart Policies ✅

```yaml
restart: unless-stopped
```

**Options**:
- `no`: Never restart
- `always`: Always restart
- `on-failure`: Only on error
- `unless-stopped`: Restart unless manually stopped

---

## Deployment Workflow

### Option 1: Using Scripts (Recommended)

#### Windows (PowerShell)
```powershell
# Build and deploy
.\docker-ops.ps1 -Action build
.\docker-ops.ps1 -Action up -Production

# View logs
.\docker-ops.ps1 -Action logs -Service kafka-mastery-app

# Restart specific service
.\docker-ops.ps1 -Action restart -Service kafka

# Clean up
.\docker-ops.ps1 -Action clean
```

#### Linux/Mac (Bash)
```bash
# Make script executable
chmod +x docker-ops.sh

# Build and deploy
./docker-ops.sh build
./docker-ops.sh up --production

# View logs
./docker-ops.sh logs --service kafka-mastery-app

# Health check
./docker-ops.sh health
```

### Option 2: Manual Commands

```bash
# 1. Build JAR with Maven
mvn clean package -DskipTests

# 2. Build Docker image
docker build -t kafka-mastery:1.0.0 -f Dockerfile.production .

# 3. Start services
docker compose -f docker-compose.enhanced.yml up -d

# 4. Check status
docker compose -f docker-compose.enhanced.yml ps

# 5. View logs
docker compose -f docker-compose.enhanced.yml logs -f kafka-mastery-app

# 6. Stop services
docker compose -f docker-compose.enhanced.yml down
```

### Option 3: CI/CD Pipeline

```yaml
# Example GitHub Actions workflow
name: Build and Deploy

on:
  push:
    branches: [main]

jobs:
  build:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v3
      
      - name: Set up JDK 17
        uses: actions/setup-java@v3
        with:
          java-version: '17'
          
      - name: Build with Maven
        run: mvn clean package -DskipTests
        
      - name: Build Docker image
        run: docker build -t kafka-mastery:${{ github.sha }} .
        
      - name: Push to registry
        run: docker push kafka-mastery:${{ github.sha }}
```

---

## Monitoring & Observability

### 1. Metrics Collection Architecture

```
Application (Spring Boot)
    ↓ /actuator/prometheus
Prometheus (scrapes every 15s)
    ↓ PromQL queries
Grafana (visualizes)
```

### 2. Key Metrics to Monitor

#### Application Metrics
- **JVM**: heap usage, GC pauses, thread count
- **HTTP**: request rate, latency, error rate
- **Kafka Consumer**: lag, consumption rate, partition assignment
- **Kafka Producer**: send rate, batch size, compression ratio

#### Infrastructure Metrics
- **Container**: CPU, memory, network I/O
- **Kafka Broker**: disk usage, partition count, leader elections
- **Disk**: I/O ops, latency, utilization

### 3. Prometheus Configuration

```yaml
# prometheus.yml
scrape_configs:
  - job_name: 'kafka-mastery-app'
    metrics_path: '/actuator/prometheus'
    scrape_interval: 10s
    static_configs:
      - targets: ['kafka-mastery-app:8090']
```

### 4. Spring Boot Actuator

```yaml
# application.yml
management:
  endpoints:
    web:
      exposure:
        include: health,prometheus,info,metrics
  metrics:
    export:
      prometheus:
        enabled: true
    tags:
      application: kafka-mastery
```

### 5. Grafana Dashboards

**Recommended Dashboards**:
1. **JVM Dashboard**: ID 4701
2. **Spring Boot Dashboard**: ID 6756
3. **Kafka Exporter**: ID 7589

**Import**: Grafana UI → Dashboards → Import → Enter ID

---

## Security Best Practices

### 1. Container Security ✅

- **Non-root user**: Run as UID 1001
- **Read-only filesystem**: Where possible
- **Drop capabilities**: Minimize Linux capabilities
- **No privileged mode**: Never use `--privileged`

### 2. Network Security ✅

```yaml
# Use internal networks
networks:
  kafka-network:
    internal: true  # No external access
```

### 3. Secrets Management ❗

**DON'T**:
```dockerfile
ENV DB_PASSWORD=secret123  # ❌ Never hardcode secrets
```

**DO**:
```yaml
# Use Docker secrets or environment variables
environment:
  DB_PASSWORD: ${DB_PASSWORD}
```

Or use dedicated tools:
- Docker Secrets (Swarm)
- Kubernetes Secrets
- HashiCorp Vault
- AWS Secrets Manager

### 4. Image Scanning

```bash
# Scan for vulnerabilities
docker scan kafka-mastery:1.0.0

# Use Trivy
trivy image kafka-mastery:1.0.0
```

### 5. Base Image Selection

**Recommended Order**:
1. `eclipse-temurin:17-jre-alpine` (smallest, most secure)
2. `eclipse-temurin:17-jre` (Ubuntu-based, larger)
3. `openjdk:17-jre` (deprecated, avoid)

---

## Performance Optimization

### 1. JVM Tuning

```bash
JAVA_OPTS="
  -Xmx512m                      # Max heap
  -Xms256m                      # Initial heap
  -XX:+UseG1GC                  # G1 garbage collector
  -XX:MaxGCPauseMillis=100      # Target GC pause
  -XX:+UseStringDeduplication   # Reduce string memory
  -XX:+UseContainerSupport      # Container awareness
"
```

### 2. Kafka Producer Tuning

```yaml
spring:
  kafka:
    producer:
      batch-size: 32768          # 32KB batches
      linger-ms: 10              # Wait up to 10ms for batching
      compression-type: snappy   # Fast compression
      acks: 1                    # Balance durability/performance
```

### 3. Kafka Consumer Tuning

```yaml
spring:
  kafka:
    consumer:
      max-poll-records: 500      # Process 500 records per poll
      fetch-min-size: 1024       # Min 1KB before fetch returns
      fetch-max-wait: 500        # Max 500ms wait
```

### 4. Docker Build Optimization

```bash
# Use BuildKit (faster builds)
export DOCKER_BUILDKIT=1

# Multi-platform builds
docker buildx build --platform linux/amd64,linux/arm64 -t kafka-mastery .

# Build cache
docker build --cache-from kafka-mastery:latest -t kafka-mastery:1.0.1 .
```

---

## Troubleshooting

### Common Issues

#### 1. Container Won't Start

**Check logs**:
```bash
docker logs kafka-mastery-app
docker compose logs -f kafka-mastery-app
```

**Common causes**:
- Port already in use
- Out of memory
- Missing dependencies (Kafka not ready)

**Solution**:
```yaml
depends_on:
  kafka:
    condition: service_healthy  # Wait for Kafka
```

#### 2. High Memory Usage

**Check stats**:
```bash
docker stats kafka-mastery-app
```

**Solutions**:
- Reduce JVM heap: `-Xmx512m`
- Enable container support: `-XX:+UseContainerSupport`
- Set Docker memory limit: `mem_limit: 768m`

#### 3. Kafka Connection Issues

**Check connectivity**:
```bash
docker exec -it kafka-mastery-app sh
wget -qO- http://kafka:9092
```

**Common issues**:
- Using `localhost` instead of `kafka` (service name)
- Wrong port (9092 for internal, different for external)
- Kafka not ready (use health checks)

#### 4. Slow Builds

**Solutions**:
- Use `.dockerignore`
- Enable BuildKit
- Use layer caching
- Run `mvn dependency:go-offline` separately

#### 5. Port Conflicts

**Check ports**:
```bash
# Windows
netstat -ano | findstr :8090

# Linux/Mac
lsof -i :8090
```

**Solution**: Change port mapping in docker-compose.yml

---

## Quick Reference

### Service URLs
- **Application**: http://localhost:8090
- **Health Check**: http://localhost:8090/actuator/health
- **Metrics**: http://localhost:8090/actuator/prometheus
- **Kafka UI**: http://localhost:8080
- **Prometheus**: http://localhost:9090
- **Grafana**: http://localhost:3000 (admin/admin)

### Essential Commands

```bash
# Build
docker build -t kafka-mastery:1.0.0 .

# Start all services
docker compose -f docker-compose.enhanced.yml up -d

# Check status
docker compose ps

# View logs
docker compose logs -f kafka-mastery-app

# Restart service
docker compose restart kafka-mastery-app

# Stop all
docker compose down

# Clean up (including volumes)
docker compose down -v

# Access container shell
docker exec -it kafka-mastery-app sh

# Check resource usage
docker stats
```

---

## Production Checklist

- [ ] Multi-stage Dockerfile
- [ ] Non-root user
- [ ] Health checks configured
- [ ] Resource limits set
- [ ] Proper signal handling (dumb-init)
- [ ] Secrets externalized
- [ ] Logging to stdout/stderr
- [ ] Monitoring configured
- [ ] Volume persistence for data
- [ ] Network isolation
- [ ] Image scanning enabled
- [ ] Backup strategy defined
- [ ] Rollback procedure documented
- [ ] Load testing completed
- [ ] DR plan established

---

## Additional Resources

- **Spring Boot Docker Guide**: https://spring.io/guides/topicals/spring-boot-docker/
- **Docker Best Practices**: https://docs.docker.com/develop/dev-best-practices/
- **Kafka Docker Images**: https://hub.docker.com/r/bitnami/kafka
- **Prometheus Configuration**: https://prometheus.io/docs/prometheus/latest/configuration/
- **Grafana Dashboards**: https://grafana.com/grafana/dashboards/

---

**Last Updated**: 2026-07-12  
**Version**: 1.0.0
