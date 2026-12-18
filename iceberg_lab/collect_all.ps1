[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$out = "results\shots_lab7_all.txt"
"" | Out-File $out -Encoding UTF8
function Sec($t) { "`n`n########## $t ##########" | Out-File $out -Append -Encoding UTF8 }
function Add($x) { $x | Out-String | Out-File $out -Append -Encoding UTF8 }
$run = { docker run --rm -v "${PWD}:/work" -w /work --network lab-net iceberg-lab python -u $args }

Sec "SHOT 1: containers and topics"
Add (docker ps --filter name=kafka --filter name=svc --filter name=rustfs)
Add (docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe)

Sec "SHOT 2: prepare_batch.py"
Add (& $run prepare_batch.py)

Sec "SHOT 3: start of services (service logs)"
Add (Get-Content logs\decision_service.log -Encoding UTF8 -TotalCount 2)
Add (Get-Content logs\sink.log -Encoding UTF8 -TotalCount 1)

Sec "SHOT 4: producer"
Add (Get-Content logs\producer.log -Encoding UTF8)

Sec "SHOT 5: lag.log (start of the run)"
Add (Get-Content logs\lag.log -Encoding ASCII | Select-Object -First 48)

Sec "SHOT 6: consumer groups after the run (lag 0)"
Add (docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group decision-service)
Add (docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group iceberg-sink)

Sec "SHOT 7: kill at 16:39:56 and restart at 16:40:22 (decision_service.log)"
Add (Get-Content logs\decision_service.log -Encoding UTF8 | Select-String "offset=1[4-6] |ASSIGN|offset=1[7-9] ")

Sec "SHOT 8a: sink crash (traceback, end)"
Add (Get-Content logs\sink_crash.log -Encoding UTF8 | Select-Object -Last 4)
Sec "SHOT 8b: sink restart (sink.log)"
Add (Get-Content logs\sink.log -Encoding UTF8 | Select-Object -Last 4)

Sec "SHOT 9: check_integrity.py"
Add (& $run check_integrity.py)