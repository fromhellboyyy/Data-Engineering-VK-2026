[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$out = "results\shots_lab7.txt"
"" | Out-File $out -Encoding UTF8
function Sec($t) { "`n########## $t ##########" | Out-File $out -Append -Encoding UTF8 }
function Add($x) { $x | Out-String | Out-File $out -Append -Encoding UTF8 }

Sec "1 docker ps and topics"
Add (docker ps)
Add (docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list)

Sec "2 batch file"
Add (Get-Content results\batch_vacancies.jsonl -Encoding UTF8 | Measure-Object -Line)

Sec "3 service start (decision_svc.log head)"
Add (Get-Content logs\decision_svc.log -Encoding UTF8 -TotalCount 4)
Add (Get-Content logs\sink_svc.log -Encoding UTF8 -TotalCount 3)

Sec "4 producer"
Add (Get-Content logs\producer.log -Encoding UTF8)

Sec "5 lag.log fragment"
Add (Get-Content logs\lag.log -Encoding ASCII | Select-Object -First 40)

Sec "6 consumer groups now"
Add (docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group decision-service)
Add (docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group iceberg-sink)

Sec "7 kill and restart (decision_svc.log around the restart)"
Add (Get-Content logs\decision_svc.log -Encoding UTF8 | Select-String "offset=1[3-6] |ASSIGN|offset=1[7-9] ")

Sec "8 sink crash and restart"
Add (docker ps -a --filter name=svc)
Add (Get-Content logs\sink_crash.log -Encoding UTF8 | Select-Object -Last 4)
Add (Get-Content logs\sink_svc.log -Encoding UTF8 | Select-Object -Last 4)

Sec "9 check_integrity"
Add (docker run --rm -v "${PWD}:/work" -w /work --network lab-net iceberg-lab python -u check_integrity.py)