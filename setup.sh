#!/bin/bash

# Sekolah Mana Dashboard - Quick Setup Script
# This script helps you set up the project quickly

set -e

echo "🏫 Sekolah Mana Dashboard - Setup Script"
echo "=========================================="
echo ""

# Colors for output
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m' # No Color

# Check if Docker is installed
echo "📋 Checking prerequisites..."
if ! command -v docker &> /dev/null; then
    echo -e "${RED}❌ Docker is not installed. Please install Docker Desktop first.${NC}"
    exit 1
fi
echo -e "${GREEN}✅ Docker found${NC}"

# Check if Docker Compose is available
if ! docker compose version &> /dev/null; then
    echo -e "${RED}❌ Docker Compose is not available. Please update Docker Desktop.${NC}"
    exit 1
fi
echo -e "${GREEN}✅ Docker Compose found${NC}"

# Create .env file if it doesn't exist
if [ ! -f .env ]; then
    echo ""
    echo "📝 Creating .env file from template..."
    cp .env.example .env
    echo -e "${YELLOW}⚠️  Please edit .env file and add your AWS credentials${NC}"
    echo ""
else
    echo -e "${GREEN}✅ .env file already exists${NC}"
fi

# Make init script executable
echo ""
echo "🔧 Making database init script executable..."
chmod +x sql/init-db.sh
echo -e "${GREEN}✅ Init script is executable${NC}"

# Create necessary directories
echo ""
echo "📁 Creating required directories..."
mkdir -p airflow/logs airflow/plugins powerbi docs
echo -e "${GREEN}✅ Directories created${NC}"

# Start Docker services
echo ""
echo "🐳 Starting Docker services..."
echo "This may take a few minutes on first run..."
docker compose up -d

echo ""
echo "⏳ Waiting for services to be healthy..."
sleep 30

# Check if services are running
if docker ps | grep -q sekolah_mana_postgres; then
    echo -e "${GREEN}✅ PostgreSQL is running${NC}"
else
    echo -e "${RED}❌ PostgreSQL failed to start${NC}"
fi

if docker ps | grep -q sekolah_mana_airflow_webserver; then
    echo -e "${GREEN}✅ Airflow Webserver is running${NC}"
else
    echo -e "${RED}❌ Airflow Webserver failed to start${NC}"
fi

echo ""
echo "🎉 Setup Complete!"
echo ""
echo "Next steps:"
echo "1. Configure AWS credentials in .env file"
echo "2. Access Airflow UI: http://localhost:8080 (admin/admin)"
echo "3. Check PostgreSQL: docker exec -it sekolah_mana_postgres psql -U airflow -d education_dw"
echo ""
echo "To stop services: docker compose down"
echo "To view logs: docker compose logs -f"
echo ""