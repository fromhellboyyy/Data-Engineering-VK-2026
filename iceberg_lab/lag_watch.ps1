New-Item -ItemType Directory -Force logs | Out-Null
while ($true) {
    $t = Get-Date -Format "yyyy-MM-dd HH:mm:ss"
    Add-Content -Path logs\lag.log -Value "[$t] group decision-service" -Encoding ASCII
    docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group decision-service 2>&1 | Add-Content -Path logs\lag.log -Encoding ASCII
    Add-Content -Path logs\lag.log -Value "[$t] group iceberg-sink" -Encoding ASCII
    docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group iceberg-sink 2>&1 | Add-Content -Path logs\lag.log -Encoding ASCII
    Start-Sleep -Seconds 10
}
