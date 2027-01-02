# Flash Sale 00:00 monitoring

This optional local stack observes the running step 10 services and the step 11 integration result. It runs in its own Compose project, `flash-sale-monitoring`. Leave the pipeline containers and original networks running. Keep ports 13000 and 19090 free.

## Start from Windows PowerShell

~~~powershell
& {
    $py = ".\.venv\Scripts\python.exe"
    & $py -m unittest discover -s tests
    if ($LASTEXITCODE) { throw "Unit tests failed" }
    & $py -u scripts/check_quality.py
    if ($LASTEXITCODE) { throw "Quality checks failed" }
    & $py -u scripts/run_monitoring.py
    if ($LASTEXITCODE) { throw "Monitoring check failed" }
}
~~~

The launcher creates a local administrator password in the ignored file `.env.grafana`. Keep that file on the machine with the Grafana volume. [Grafana](http://127.0.0.1:13000/d/flash-ops/flash-sale?orgId=1&kiosk) permits anonymous viewing on this local installation. Anyone with access to that endpoint can view metrics. Keep the host ports bound to loopback and do not publish them through a tunnel. The exporter reads the existing dashboard reader file and mounts the Kafka and quality reports read-only. It has no host port. The services use the original network names from steps 3 and 9.

## Read the dashboard

| Panel | Meaning |
|---|---|
| Exporter | Prometheus can scrape the collector. |
| Kafka | The expected cluster and topic are visible. Three partitions each have an in-sync leader. |
| Scheduler | Airflow reports its scheduler heartbeat as healthy. |
| Airflow backend | The metadata database, DAG processor and triggerer are all healthy. |
| Serving DB | The existing dashboard reader can fetch one active PostgreSQL overview. |
| Last audit match | The saved integration result passed 10 checks, matches the current replay and agrees with the serving counts and amounts. |

Prometheus scrapes every 15 seconds. The chart uses observation time. The sales cards show a snapshot of the active synthetic sale. They can remain constant while the health traces change. A missing database produces no sales sample. Audit age measures time since the matching check began. A matching report may be old. Run the step 11 checker again to refresh it. Spark uses bounded jobs, so checkpoint verification comes from step 11.

View [scrape targets](http://127.0.0.1:19090/targets) and [alerts](http://127.0.0.1:19090/alerts). The three rules cover an unavailable exporter, a failed dependency and a mismatched audit. They fire after one minute of continuous failure. No email or chat notifications are configured. Use the Scheduler card and the health chart if a DAG stops progressing.

## Operate

~~~powershell
docker compose -f compose.monitoring.yaml ps
docker compose -f compose.monitoring.yaml logs --tail 30 sale-exporter
& .\.venv\Scripts\python.exe scripts/run_monitoring.py --check-only
docker compose -f compose.monitoring.yaml exec -T prometheus promtool test rules /etc/prometheus/rules-test.yml
~~~

The exporter needs read permission for `.env.serving-reader`. If running on native Linux with a private mode-600 file, configure the exporter to run as the file owner. Do not commit credentials. If Docker memory is tight during Spark jobs, stop only the monitoring services with `docker compose -f compose.monitoring.yaml stop`. Rerun the launcher to start them again. Existing pipeline data and checkpoints stay in their original volumes.
