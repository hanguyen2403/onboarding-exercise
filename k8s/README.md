# Kubernetes Deployment for Exercise1

## Overview

This directory contains Kubernetes manifests for deploying the Exercise1 application with PostgreSQL and Kafka.

## Architecture

- **PostgreSQL**: Database layer
- **Zookeeper**: Kafka coordination service
- **Kafka**: Message broker for event-driven architecture
- **Spring Boot App**: Main application (2 replicas)

## Quick Start

### Prerequisites

- Kubernetes cluster (minikube, kind, Docker Desktop)
- kubectl configured
- Docker installed

### Deploy

```bash
