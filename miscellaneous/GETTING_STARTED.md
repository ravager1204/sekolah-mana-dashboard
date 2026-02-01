# 🚀 Quick Start Guide - Sekolah Mana Dashboard

This guide will get you up and running in **15 minutes**.

---

## ✅ Checklist Before Starting

- [ ] Docker Desktop installed and running
- [ ] AWS account created (free tier is fine)
- [ ] Power BI Desktop installed
- [ ] 8GB RAM available
- [ ] Internet connection

---

## 📝 Step-by-Step Setup

### 1️⃣ Get AWS Credentials (5 minutes)

1. Go to AWS Console: https://console.aws.amazon.com
2. Navigate to IAM → Users → Create User
3. User name: `sekolah-mana-s3`
4. Attach policy: `AmazonS3FullAccess`
5. Create access key → Download CSV

**Save these values:**
- AWS_ACCESS_KEY_ID
- AWS_SECRET_ACCESS_KEY

### 2️⃣ Clone and Configure (2 minutes)

```bash
# Clone the repository
git clone <your-repo-url>
cd sekolah-mana-dashboard

# Copy environment template
cp .env.example .env

# Edit .env file - add your AWS credentials
nano .env  # or use any text editor
```

**Required changes in .env:**
```bash
AWS_ACCESS_KEY_ID=your-key-here
AWS_SECRET_ACCESS_KEY=your-secret-here
S3_BUCKET_NAME=sekolah-mana-data-<your-name>  # Must be globally unique!
```

### 3️⃣ Create S3 Bucket (2 minutes)

```bash
# Make sure AWS CLI is configured
aws configure

# Create bucket (choose unique name)
aws s3 mb s3://sekolah-mana-data-yourname --region ap-southeast-1

# Verify
aws s3 ls
```

### 4️⃣ Start the Stack (3 minutes)

```bash
# Make setup script executable
chmod +x setup.sh

# Run setup
./setup.sh
```

This will:
- Create necessary directories
- Start PostgreSQL
- Start Airflow (webserver, scheduler, worker)
- Initialize database schemas

### 5️⃣ Verify Everything Works (3 minutes)

**Check Airflow:**
```bash
# Open browser
http://localhost:8080

# Login: admin / admin
# You should see the Airflow UI
```

**Check PostgreSQL:**
```bash
# Connect to database
docker exec -it sekolah_mana_postgres psql -U airflow -d education_dw

# List schemas
\dn

# You should see: bronze, silver, gold, metadata
# Exit
\q
```

**Check Docker Containers:**
```bash
# All should be "healthy"
docker ps

# Expected containers:
# - sekolah_mana_postgres
# - sekolah_mana_airflow_webserver
# - sekolah_mana_airflow_scheduler
# - sekolah_mana_airflow_worker
# - sekolah_mana_redis
```

---

## 🎯 What's Next?

You're ready to build the pipeline! The next steps are:

1. **Phase 2:** Create Airflow DAG to fetch OpenDOSM data
2. **Phase 3:** Build dbt models (Bronze → Silver → Gold)
3. **Phase 4:** Add data quality tests
4. **Phase 5:** Connect Power BI and build dashboard

---

## 🆘 Troubleshooting

### Airflow UI not accessible

```bash
# Check if webserver is running
docker ps | grep webserver

# Check logs
docker logs sekolah_mana_airflow_webserver

# Restart
docker compose restart airflow-webserver
```

### PostgreSQL connection failed

```bash
# Check if Postgres is running
docker ps | grep postgres

# Check logs
docker logs sekolah_mana_postgres

# Try connecting
docker exec -it sekolah_mana_postgres psql -U airflow -d education_dw
```

### Port 5432 or 8080 already in use

Edit `docker-compose.yml`:
```yaml
# Change ports:
ports:
  - "5433:5432"  # PostgreSQL - use 5433 instead
  - "8081:8080"  # Airflow - use 8081 instead
```

### Docker running slow

- Increase Docker memory: Docker Desktop → Settings → Resources → Memory (8GB recommended)
- Close other applications

---

## 📚 Useful Commands

```bash
# Start all services
docker compose up -d

# Stop all services
docker compose down

# View logs (all services)
docker compose logs -f

# View logs (specific service)
docker logs -f sekolah_mana_airflow_scheduler

# Restart a service
docker compose restart airflow-scheduler

# Connect to PostgreSQL
docker exec -it sekolah_mana_postgres psql -U airflow -d education_dw

# Execute bash in Airflow container
docker exec -it sekolah_mana_airflow_scheduler bash

# Check disk usage
docker system df

# Clean up unused resources
docker system prune -a
```

---

## 🎓 Learning Resources

- **Airflow**: https://airflow.apache.org/docs/
- **dbt**: https://docs.getdbt.com/
- **PostgreSQL**: https://www.postgresql.org/docs/
- **OpenDOSM API**: https://developer.data.gov.my/static-api/opendosm

---

## ✅ You're All Set!

Your development environment is ready. Time to build the data pipeline! 🚀

**Next file to create:** `airflow/dags/opendosm_education_pipeline.py`