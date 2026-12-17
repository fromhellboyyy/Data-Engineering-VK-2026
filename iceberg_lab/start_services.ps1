New-Item -ItemType Directory -Force logs | Out-Null
docker rm -f decision-svc sink-svc 2>$null
docker run -d --name sink-svc -v "${PWD}:/work" -w /work --network lab-net iceberg-lab python -u sink.py
docker run -d --name decision-svc -v "${PWD}:/work" -w /work --network lab-net iceberg-lab python -u decision_service.py
Start-Sleep -Seconds 5
docker ps --filter name=svc
