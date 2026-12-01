# reset.ps1
# Full environment reset — wipes ALL volumes and rebuilds from scratch.
# Run from the docker/ directory:
#   cd docker && .\reset.ps1
#
# Use this whenever you see:
#   - NodeExistsException (Kafka broker already registered in ZK)
#   - InconsistentClusterIdException (Kafka/ZK volume mismatch)
#   - Any "dependency failed to start" that persists after a normal restart

Write-Host "=== Smart Inventory — Full Reset ===" -ForegroundColor Cyan
Write-Host "This will STOP all containers and DELETE all volumes (data will be lost)."
$confirm = Read-Host "Continue? (y/N)"
if ($confirm -ne "y" -and $confirm -ne "Y") {
    Write-Host "Aborted." -ForegroundColor Yellow
    exit 0
}

Write-Host "`n[1/4] Stopping and removing containers + volumes..." -ForegroundColor Yellow
docker compose down -v --remove-orphans 2>&1 | Select-Object -Last 5

Write-Host "`n[2/4] Pruning dangling volumes..." -ForegroundColor Yellow
docker volume prune -f 2>&1 | Select-Object -Last 3

Write-Host "`n[3/4] Building images and starting stack..." -ForegroundColor Yellow
docker compose up -d --build 2>&1

Write-Host "`n[4/4] Waiting 60s then checking container health..." -ForegroundColor Yellow
Start-Sleep -Seconds 60
docker ps --filter "name=inventory_" --format "table {{.Names}}`t{{.Status}}" 2>&1

Write-Host "`nDone. Access the dashboard at http://localhost:3000" -ForegroundColor Green
Write-Host "Run the initial data load after all containers are healthy:" -ForegroundColor Green
Write-Host "  docker exec -it inventory_spark_master bash /opt/spark-apps/batch/submit_batch_jobs.sh load_reference --mode full" -ForegroundColor Cyan
