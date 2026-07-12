# 🚀 Quick Start Guide

This guide gets you up and running with the Kafka Mastery application in Docker in under 5 minutes.

---

## 📋 Prerequisites

- Docker Desktop installed and running
- Docker Compose available
- 4GB RAM available for Docker
- Ports available: 8080, 8090, 9090, 9092, 3000

---

## ⚡ Quick Start (1 Minute)

Choose your platform:

### Windows (PowerShell)
```powershell
# Build and start everything
.\docker-ops.ps1 -Action rebuild -Production

# Check status
.\docker-ops.ps1 -Action status
```

### Linux/Mac (Bash)
```bash
# Make script executable
chmod +x docker-ops.sh

# Build and start everything
./docker-ops.sh rebuild --production

# Check status
./docker-ops.sh status
```

### Using Make (All Platforms)
```bash
# Quick start (recommended)
make quick-start

# Or manual steps
make build-prod
make up-prod
make status
```

That's it! 🎉

---

## 🌐 Access Your Services

Once running, access these URLs:

| Service | URL | Credentials |
|---------|-----|-------------|
| **Application** | http://localhost:8090 | - |
| **Health Check** | http://localhost:8090/actuator/health | - |
| **Metrics** | http://localhost:8090/actuator/prometheus | - |
| **Kafka UI** | http://localhost:8080 | - |
| **Prometheus** | http://localhost:9090 | - |
| **Grafana** | http://localhost:3000 | admin / admin |

---

## 🧪 Verify Everything Works

### 1. Check Health
```bash
# Windows
.\docker-ops.ps1 -Action status

# Linux/Mac
./docker-ops.sh health

# Make
make health
```

### 2. View Logs
```bash
# Windows
.\docker-ops.ps1 -Action logs -Service kafka-mastery-app

# Linux/Mac  
./docker-ops.sh logs --service kafka-mastery-app

# Make
make logs-app
```

### 3. Test the Application
```bash
# Check health endpoint
curl http://localhost:8090/actuator/health

# Should return: {"status":"UP"}
```

---

## 📚 Common Operations

### View Status
```bash
# Windows
.\docker-ops.ps1 -Action status

# Linux/Mac
./docker-ops.sh status

# Make
make status
```

### View All Logs
```bash
# Windows
.\docker-ops.ps1 -Action logs

# Linux/Mac
./docker-ops.sh logs

# Make
make logs
```

### Restart a Service
```bash
# Windows
.\docker-ops.ps1 -Action restart -Service kafka

# Linux/Mac
./docker-ops.sh restart --service kafka

# Make
docker compose restart kafka
```

### Stop Everything
```bash
# Windows
.\docker-ops.ps1 -Action down

# Linux/Mac
./docker-ops.sh down

# Make
make down
```

### Clean Up (Remove All Data)
```bash
# Windows
.\docker-ops.ps1 -Action clean

# Linux/Mac
./docker-ops.sh clean

# Make
make clean
```

---

## 🔧 Troubleshooting

### Port Already in Use
```bash
# Find what's using the port (Windows)
netstat -ano | findstr :8090

# Find what's using the port (Linux/Mac)
lsof -i :8090

# Change port in docker-compose.enhanced.yml
```

### Services Won't Start
```bash
# Check logs
docker compose logs kafka-mastery-app

# Check Docker resources
docker system df

# Restart Docker Desktop
```

### Kafka Connection Issues
```bash
# Check if Kafka is healthy
docker exec kafka kafka-topics.sh --bootstrap-server localhost:9092 --list

# Restart Kafka
docker compose restart kafka
```

### Out of Memory
```bash
# Check resource usage
docker stats

# Reduce memory limits in docker-compose.enhanced.yml
# Or increase Docker Desktop memory allocation
```

---

## 🎯 Development Workflow

### 1. Make Code Changes
Edit your Java files in `src/main/java/`

### 2. Rebuild and Deploy
```bash
# Windows
.\docker-ops.ps1 -Action rebuild -Production

# Linux/Mac
./docker-ops.sh rebuild --production

# Make
make rebuild
```

### 3. Test Changes
```bash
# Run tests
mvn test

# Or with Make
make test
```

### 4. View Logs
```bash
# Follow application logs
make logs-app
```

---

## 🏗️ File Structure

```
kafka-tutorial/
├── src/                              # Source code
├── docker-compose.enhanced.yml       # Production Docker setup
├── Dockerfile.production             # Production Dockerfile
├── docker-ops.ps1                    # Windows management script
├── docker-ops.sh                     # Linux/Mac management script
├── Makefile                          # Make commands
├── DOCKER_BEST_PRACTICES.md          # Comprehensive guide
├── COMPARISON.md                     # Current vs Enhanced comparison
└── QUICK_START.md                    # This file
```

---

## 📖 Next Steps

1. **Read Full Guide**: See [DOCKER_BEST_PRACTICES.md](DOCKER_BEST_PRACTICES.md) for details
2. **Compare Setups**: See [COMPARISON.md](COMPARISON.md) for improvements
3. **Configure Application**: Edit `application-docker.yml` for settings
4. **Add Dashboards**: Import Grafana dashboards (IDs: 4701, 6756, 7589)
5. **Set Up CI/CD**: Use the Docker setup in your pipeline

---

## 🆘 Need Help?

### Check Documentation
- **Best Practices**: [DOCKER_BEST_PRACTICES.md](DOCKER_BEST_PRACTICES.md)
- **Comparison**: [COMPARISON.md](COMPARISON.md)
- **Architecture**: [ARCHITECTURE.md](ARCHITECTURE.md)

### View Service Status
```bash
docker compose ps
```

### Check Logs
```bash
docker compose logs -f
```

### Access Container Shell
```bash
# Application
docker exec -it kafka-mastery-app sh

# Kafka
docker exec -it kafka sh
```

---

## ✅ Quick Reference

### Essential Commands

| Action | Windows | Linux/Mac | Make |
|--------|---------|-----------|------|
| **Start** | `.\docker-ops.ps1 -Action up -Production` | `./docker-ops.sh up -p` | `make up-prod` |
| **Stop** | `.\docker-ops.ps1 -Action down` | `./docker-ops.sh down` | `make down` |
| **Logs** | `.\docker-ops.ps1 -Action logs` | `./docker-ops.sh logs` | `make logs` |
| **Status** | `.\docker-ops.ps1 -Action status` | `./docker-ops.sh status` | `make status` |
| **Health** | - | `./docker-ops.sh health` | `make health` |
| **Rebuild** | `.\docker-ops.ps1 -Action rebuild -Production` | `./docker-ops.sh rebuild -p` | `make rebuild` |
| **Clean** | `.\docker-ops.ps1 -Action clean` | `./docker-ops.sh clean` | `make clean` |

---

## 🎓 Learning Path

1. ✅ **Quick Start** (You are here!)
2. 📖 Read [DOCKER_BEST_PRACTICES.md](DOCKER_BEST_PRACTICES.md)
3. 🔍 Review [COMPARISON.md](COMPARISON.md) to understand improvements
4. 🧪 Experiment with Kafka topics and consumers
5. 📊 Set up Grafana dashboards
6. 🚀 Deploy to production

---

## 🌟 Features Included

- ✅ Multi-stage Docker builds (optimized images)
- ✅ Health checks for all services
- ✅ Resource limits and reservations
- ✅ Data persistence with named volumes
- ✅ Network isolation and service discovery
- ✅ Prometheus metrics collection
- ✅ Grafana dashboards
- ✅ Kafka UI for management
- ✅ Graceful shutdown handling
- ✅ Non-root user for security
- ✅ Comprehensive monitoring
- ✅ Production-ready configuration

---

## 💡 Pro Tips

1. **Always use production config** for testing: `-Production` or `--production`
2. **Check health regularly**: `make health` or health check commands
3. **Monitor resources**: `docker stats` to see CPU/memory usage
4. **Backup volumes** before cleaning: `make backup-volumes`
5. **Use Make commands** for consistency: `make <command>`
6. **View metrics**: http://localhost:8090/actuator/prometheus
7. **Import Grafana dashboards**: IDs 4701 (JVM), 6756 (Spring Boot)

---

**Happy Coding! 🎉**

For detailed information, see [DOCKER_BEST_PRACTICES.md](DOCKER_BEST_PRACTICES.md)
