# Concierge experiments on Ingest6

[Part B findings](REPORT.md) · [Three model profiles](evidence/charts-aws/comparison.md) · [Overload comparison](evidence/charts-aws-overload/comparison.md)

Build from the repository root with `mvn -f concierge-service/pom.xml clean package`. See [the agent API](../../concierge-service/README.md). Use an isolated Tomcat 9 base with its own PID, loopback connector 8082 and shutdown port 8006. Deploy concierge.war there. Set SKITRAK_BASE_URL=http://127.0.0.1:8080/ski-servlet and MOCK_LLM_BASE_URL=http://127.0.0.1:9000 in that base. Leave the ingest JVM running.

On the host, use Python 3 with Flask in a virtual environment and run from tools/mock-llm. Set TOOL_CALL_RATE as below for every profile. Restart the mock between profiles in a clean shell.

```bash
export MOCK_LLM_TOOL_CALL_RATE=1
# Healthy and overload use defaults. For slow only, export both tail settings.
# export MOCK_LLM_TAIL_RATE=0.4 MOCK_LLM_TAIL_LATENCY_MS=15000
# For rate limiting only, use the default tails and export the next setting.
# export MOCK_LLM_RATE_LIMIT_RATE=0.3
python3 -m flask --app mock_llm run --host 127.0.0.1 --port 9000 --no-reload
```

Check /config on port 9000. Restart only the dedicated Concierge base before each Python profile to clear its in-memory state. In a separate terminal run `ssh -N -L 18082:127.0.0.1:8082 "$SSH_HOST"` with your own SSH alias. On the client set STATS_BASE to the ingest URL including /ski-servlet. From load-tests/concierge run the following with a fresh label. Use existing test data only.

```bash
python3 make_test_data.py --stats-base "$STATS_BASE" --skiers 2,3,4,6,9,77 --day 1
run=aws-healthy  # or aws-slow-model, aws-rate-limited, aws-overload
phases=0.5:60,1.0:60,2.0:60
ratio=0.1
if [ "$run" = aws-overload ]; then phases=1:30,8:60; ratio=0; fi
python3 concierge_load.py --base http://127.0.0.1:18082/concierge --label "$run" --skier-file skiers.csv --phases "$phases" --recap-ratio "$ratio" --seed 6650
```

Run monitoring/a2/system_metrics.sh on the host with a fresh CSV path and interval 2 for each test. Copy the Python run's CSV to results/$run/ingest6.csv. Wait for both queues and inFlight counts to reach zero. The JMeter test resets counters and uses the same model settings.

```bash
(
cd jmeter || exit
mkdir -p results
jmeter -n -t concierge.jmx -Jhost=127.0.0.1 -Jport=18082 -Jthreads=6 -Jrampup=60 -Jduration=180 -l "results/$run.jtl" -e -o "results/$run-report"
curl -fsS http://127.0.0.1:18082/concierge/metrics -o "results/$run-metrics.json"
)
# After all four runs, use Python with matplotlib.
python3 plot_results.py results/aws-{healthy,slow-model,rate-limited} --out charts-new
python3 plot_results.py results/aws-{healthy,overload} --out charts-stress
python3 plot_system.py "results/$run/ingest6.csv" --summary "results/$run/summary.json" --out "charts-new/resources-$run.png"
```

Repeat the resource command per label. Raw logs, input CSVs, HTML dashboards and local keys stay outside version control. Preserve them separately. Only run the overload phase on a host reserved for testing.
