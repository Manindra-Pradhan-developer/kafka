# Makefile for Kafka Mastery Project
# Simplifies common Docker and Maven operations
# Usage: make <target>

.PHONY: help build build-prod up down restart logs clean status health test package

# Default target
.DEFAULT_GOAL := help

# Variables
IMAGE_NAME := kafka-mastery
IMAGE_TAG := 1.0.0
COMPOSE_FILE := docker-compose.yml
COMPOSE_FILE_PROD := docker-compose.enhanced.yml

# Colors for output
CYAN := \033[0;36m
GREEN := \033[0;32m
YELLOW := \033[1;33m
NC := \033[0m # No Color

##@ Help

help: ## Display this help message
	@echo "$(CYAN)Kafka Mastery - Make Commands$(NC)"
	@echo ""
	@awk 'BEGIN {FS = ":.*##"; printf "Usage:\n  make $(CYAN)<target>$(NC)\n\nTargets:\n"} /^[a-zA-Z_-]+:.*?##/ { printf "  $(CYAN)%-15s$(NC) %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

##@ Build

package: ## Build JAR with Maven
	@echo "$(YELLOW)📦 Building JAR with Maven...$(NC)"
	./mvnw clean package -DskipTests
	@echo "$(GREEN)✅ JAR built successfully$(NC)"

build: ## Build Docker image (development)
	@echo "$(YELLOW)🔨 Building Docker image (dev)...$(NC)"
	docker build -t $(IMAGE_NAME):$(IMAGE_TAG) -t $(IMAGE_NAME):latest -f Dockerfile .
	@echo "$(GREEN)✅ Image built successfully$(NC)"

build-prod: ## Build Docker image (production)
	@echo "$(YELLOW)🔨 Building Docker image (production)...$(NC)"
	docker build -t $(IMAGE_NAME):$(IMAGE_TAG) -t $(IMAGE_NAME):latest -f Dockerfile.production .
	@echo "$(GREEN)✅ Production image built successfully$(NC)"

rebuild: down build up ## Rebuild and restart all services

##@ Docker Compose

up: ## Start all services (development)
	@echo "$(YELLOW)🚀 Starting services (dev)...$(NC)"
	docker compose -f $(COMPOSE_FILE) up -d
	@echo "$(GREEN)✅ Services started$(NC)"
	@sleep 2
	@make status

up-prod: ## Start all services (production)
	@echo "$(YELLOW)🚀 Starting services (production)...$(NC)"
	docker compose -f $(COMPOSE_FILE_PROD) up -d
	@echo "$(GREEN)✅ Services started$(NC)"
	@sleep 2
	@make status

down: ## Stop all services
	@echo "$(YELLOW)🛑 Stopping services...$(NC)"
	docker compose -f $(COMPOSE_FILE) down 2>/dev/null || true
	docker compose -f $(COMPOSE_FILE_PROD) down 2>/dev/null || true
	@echo "$(GREEN)✅ Services stopped$(NC)"

restart: ## Restart all services
	@echo "$(YELLOW)🔄 Restarting services...$(NC)"
	docker compose -f $(COMPOSE_FILE) restart
	@echo "$(GREEN)✅ Services restarted$(NC)"

##@ Monitoring & Logs

logs: ## View logs for all services
	docker compose -f $(COMPOSE_FILE) logs -f

logs-app: ## View logs for application only
	docker compose -f $(COMPOSE_FILE) logs -f kafka-mastery-app

logs-kafka: ## View logs for Kafka only
	docker compose -f $(COMPOSE_FILE) logs -f kafka

status: ## Show status of all services
	@echo "$(CYAN)📊 Services Status:$(NC)"
	@docker compose -f $(COMPOSE_FILE) ps 2>/dev/null || docker compose -f $(COMPOSE_FILE_PROD) ps
	@echo ""
	@echo "$(CYAN)🌐 Access URLs:$(NC)"
	@echo "  • Application:  http://localhost:8090"
	@echo "  • Health:       http://localhost:8090/actuator/health"
	@echo "  • Kafka UI:     http://localhost:8080"
	@echo "  • Prometheus:   http://localhost:9090"
	@echo "  • Grafana:      http://localhost:3000 (admin/admin)"

health: ## Run health checks on all services
	@echo "$(YELLOW)🏥 Running health checks...$(NC)"
	@echo -n "Application... "
	@curl -sf http://localhost:8090/actuator/health > /dev/null && echo "$(GREEN)✅ Healthy$(NC)" || echo "❌ Unhealthy"
	@echo -n "Kafka UI... "
	@curl -sf http://localhost:8080 > /dev/null && echo "$(GREEN)✅ Healthy$(NC)" || echo "❌ Unhealthy"
	@echo -n "Prometheus... "
	@curl -sf http://localhost:9090/-/healthy > /dev/null && echo "$(GREEN)✅ Healthy$(NC)" || echo "❌ Unhealthy"
	@echo -n "Grafana... "
	@curl -sf http://localhost:3000/api/health > /dev/null && echo "$(GREEN)✅ Healthy$(NC)" || echo "❌ Unhealthy"

##@ Testing

test: ## Run unit tests
	@echo "$(YELLOW)🧪 Running tests...$(NC)"
	./mvnw test
	@echo "$(GREEN)✅ Tests completed$(NC)"

test-integration: up ## Run integration tests (requires Docker)
	@echo "$(YELLOW)🧪 Running integration tests...$(NC)"
	@sleep 10  # Wait for services to be ready
	./mvnw verify -Pintegration-tests
	@echo "$(GREEN)✅ Integration tests completed$(NC)"

##@ Cleanup

clean: ## Clean build artifacts and Docker resources
	@echo "$(YELLOW)🧹 Cleaning up...$(NC)"
	./mvnw clean
	docker compose -f $(COMPOSE_FILE) down -v --rmi local 2>/dev/null || true
	docker compose -f $(COMPOSE_FILE_PROD) down -v --rmi local 2>/dev/null || true
	@echo "$(GREEN)✅ Cleanup completed$(NC)"

clean-volumes: ## Remove all Docker volumes (destructive!)
	@echo "$(YELLOW)⚠️  This will delete all data. Continue? [y/N] $(NC)" && read ans && [ $${ans:-N} = y ]
	docker compose -f $(COMPOSE_FILE) down -v
	docker compose -f $(COMPOSE_FILE_PROD) down -v
	docker volume rm kafka-data prometheus-data grafana-data 2>/dev/null || true
	@echo "$(GREEN)✅ Volumes removed$(NC)"

prune: ## Prune Docker system (free up space)
	@echo "$(YELLOW)🧹 Pruning Docker system...$(NC)"
	docker system prune -f
	@echo "$(GREEN)✅ System pruned$(NC)"

##@ Development

shell-app: ## Open shell in application container
	docker exec -it kafka-mastery-app sh

shell-kafka: ## Open shell in Kafka container
	docker exec -it kafka sh

watch: ## Watch logs for all services
	docker compose -f $(COMPOSE_FILE) logs -f --tail=100

##@ Advanced

kafka-topics: ## List Kafka topics
	@echo "$(CYAN)📋 Kafka Topics:$(NC)"
	docker exec -it kafka kafka-topics.sh --bootstrap-server localhost:9092 --list

kafka-create-topic: ## Create a test topic (usage: make kafka-create-topic TOPIC=my-topic)
	docker exec -it kafka kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $(TOPIC) --partitions 6 --replication-factor 1

kafka-delete-topic: ## Delete a topic (usage: make kafka-delete-topic TOPIC=my-topic)
	docker exec -it kafka kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic $(TOPIC)

kafka-consumer-groups: ## List Kafka consumer groups
	@echo "$(CYAN)👥 Consumer Groups:$(NC)"
	docker exec -it kafka kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list

backup-volumes: ## Backup Docker volumes
	@echo "$(YELLOW)💾 Backing up volumes...$(NC)"
	@mkdir -p backups
	docker run --rm -v kafka-data:/data -v $(PWD)/backups:/backup alpine tar czf /backup/kafka-data-$(shell date +%Y%m%d-%H%M%S).tar.gz -C /data .
	@echo "$(GREEN)✅ Backup completed$(NC)"

##@ Documentation

docs: ## Open documentation in browser
	@echo "$(CYAN)📖 Opening documentation...$(NC)"
	@which xdg-open > /dev/null && xdg-open README.md || open README.md || start README.md

view-metrics: ## Open metrics endpoints
	@echo "$(CYAN)📊 Opening metrics...$(NC)"
	@which xdg-open > /dev/null && xdg-open http://localhost:8090/actuator/prometheus || open http://localhost:8090/actuator/prometheus || start http://localhost:8090/actuator/prometheus

##@ Quick Start

quick-start: ## Quick start (build and run everything)
	@echo "$(CYAN)╔════════════════════════════════════════════╗$(NC)"
	@echo "$(CYAN)║   Kafka Mastery - Quick Start             ║$(NC)"
	@echo "$(CYAN)╚════════════════════════════════════════════╝$(NC)"
	@make build-prod
	@make up-prod
	@echo ""
	@echo "$(GREEN)✅ All services are running!$(NC)"
	@echo ""
	@make status

full-rebuild: clean build-prod up-prod ## Full rebuild from scratch
