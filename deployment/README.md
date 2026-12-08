# Deployment — AWS (Learner Lab, us-west-2)

```
                       ┌──────────── ALB :80 (sticky lb_cookie, idle 300 s) ───────────┐
 Client ──HTTP/WS──►   │      target group skitrak-ingest, health /ski-servlet/health  │
                       └──────┬─────────────┬─────────────┬─────────────┬─────────────┘
                         ingest-1      ingest-2      ingest-3      ingest-4     (t3.micro, Tomcat 9, server-v2)
                          │  ▲          │  ▲          │  ▲          │  ▲
             publish swipe│  │fanout    │  │          │  │          │  │
                          ▼  │          ▼  │          ▼  │          ▼  │
                       ┌──────────────────── RabbitMQ (broker EC2) ───────────────────┐
                       │ skitrak.exchange (topic) ─► resort.1 … resort.10 ─► DLX/DLQ  │
                       │ leaderboard.fanout ─► leaderboard.ws.<serverId>.* (1 / server)│
                       └──────────────┬─────────────────────────▲─────────────────────┘
                                      ▼ consume (manual ack)    │ publish leaderboards
                                    consumer EC2 (systemd, /health :8081)
```

Instances: 1 broker, 1 consumer, 1–4 ingest. `t3.micro` works for the ingest servers. Give the broker and the consumer a `t3.small` if you can. The consumer keeps every skier's total in memory: about 100 MB of heap for the 1M run, plus RabbitMQ's own memory watermark.

## 0. Security groups

| SG | Inbound |
|---|---|
| `skitrak-broker` | 5672 from `skitrak-ingest` and `skitrak-consumer`; 15672 and 22 from **My IP** |
| `skitrak-consumer` | 22 and 8081 from **My IP** (8081 = `/health`, `/metrics`) |
| `skitrak-ingest` | 8080 from `skitrak-alb` (and from My IP for direct tests); 22 from My IP |
| `skitrak-alb` | 80 from **My IP** (or the client machine) |

Always use the **private** IP of the broker in `RABBITMQ_HOST`. Traffic then stays inside the VPC, and the private IP doesn't change when the Learner Lab restarts.

## 1. Broker

```bash
scp -i $KEY deployment/rabbitmq/install-rabbitmq.sh ec2-user@$BROKER_IP:
ssh -i $KEY ec2-user@$BROKER_IP 'RABBITMQ_USER=skitrak RABBITMQ_PASS=<pw> ./install-rabbitmq.sh'
```

Open `http://$BROKER_IP:15672` to check it. The queues appear as soon as the first app connects.

> Did you run an older server-v2 against this broker? Its queues have no dead-letter arguments, so the new code gets `PRECONDITION_FAILED`. Run `deployment/rabbitmq/reset-queues.sh` once on the broker.

## 2. Consumer

Edit `consumer/consumer.env.template` (broker private IP and password) first, then:

```bash
KEY=$KEY deployment/consumer/install-consumer.sh $CONSUMER_IP
curl http://$CONSUMER_IP:8081/health      # {"status":"UP", "activeResortConsumers":10, ...}
```

- **Auto-restart on failure.** `Restart=always` in `skitrak-consumer.service` restarts the JVM 5 s after any crash. `skitrak-consumer-health.timer` restarts it when `/health` stops answering 3 times in a row, which catches a hung JVM.
- **Logs.** Run `sudo journalctl -u skitrak-consumer -f`. A metrics line appears every 10 s: processed, rate, depth, threads, lag.
- **Changing a tuning knob.** Edit `/etc/skitrak/consumer.env`, then run `sudo systemctl restart skitrak-consumer`.

## 3. Ingest servers (repeat per instance)

1. Set up Tomcat as in A1, in `/opt/tomcat9`.
2. Create `/opt/tomcat9/bin/setenv.sh` from `deployment/ingest/setenv.sh.template`. Each instance needs its own `SERVER_ID`.
3. Deploy to all instances at once:

```bash
KEY=$KEY deployment/ingest/deploy-ingest.sh $INGEST1_IP $INGEST2_IP $INGEST3_IP $INGEST4_IP
```

Every server prints its `/health`, for example `"serverId":"ingest-2","brokerConnected":true,"backplaneConnected":true`.

## 4. ALB

```bash
export VPC_ID=vpc-... SUBNETS="subnet-a subnet-b" ALB_SG=sg-... INSTANCES="i-1 i-2"
deployment/alb/create-alb.sh                         # prints the client baseUrl
deployment/alb/check-stickiness.sh <alb-dns>         # distribution + cookie stickiness
TG_ARN=... deployment/alb/add-targets.sh register i-3 i-4    # 2 -> 4 instances
```

| Setting | Value | Why |
|---|---|---|
| Health check | `/ski-servlet/health`, interval 30 s, timeout 5 s, healthy 2, unhealthy 3 | As the assignment specifies. The path carries the WAR's context path. |
| Stickiness | `lb_cookie`, 1 day | Pins the WebSocket upgrade and any reconnect to the server that holds the session. |
| Idle timeout | 300 s (default 60) | Keeps an idle WebSocket from being cut. |
| Deregistration delay | 30 s (default 300) | Lets failover tests finish quickly. |
| WebSocket | nothing to switch on | The ALB passes `Upgrade: websocket` through on HTTP listeners. |

**Why the swipes still spread evenly with stickiness on.** The A1 client's `java.net.http.HttpClient` has no `CookieHandler`, so it never sends `AWSALB` back. Each POST is routed round-robin across healthy targets. A stickiness cookie only binds clients that return it, such as browsers, `wscat` reconnects, or `curl -b`. If the client did store cookies, all 128 threads would stick to one instance and adding servers would gain nothing.

## 5. Test runs (results go in `/results`)

On your Mac, use three terminals. On each EC2 instance, start `monitoring/system_metrics.sh <name>.csv`.

```bash
python3 monitoring/queue_monitor.py --host $BROKER_IP --user skitrak --password '<pw>' --out results/queue_4inst.csv
python3 monitoring/consumer_monitor.py --url http://$CONSUMER_IP:8081 --out results/consumer_4inst.csv
cd client-part2 && mvn -q package dependency:build-classpath -Dmdep.outputFile=cp.txt
java -cp target/classes:$(cat cp.txt) LoadClientMsg http://<alb-dns>/ski-servlet 256 1000000
#                                                   args: baseUrl  mainThreads  totalSwipes(default 500000)
```

1. **Single instance.** Point the client straight at `http://$INGEST1_IP:8080/ski-servlet` with 500K swipes.
2. **ALB with 2 targets**, 500K swipes.
3. **ALB with 4 targets**, 500K swipes, then the 1M stress run (third argument `1000000`).

Evidence the assignment asks for:
- Client output.
- Queue CSV and PNG (`plot_queue.py`).
- A screenshot of the RabbitMQ "Overview" message-rates chart.
- CloudWatch target-group `RequestCount` per target.
- The client's "Last leaderboard received per resort" block.
- `curl http://$CONSUMER_IP:8081/leaderboard?resort=7&day=1` for comparison. The subscriber's last message must match the consumer's ground truth.

**Failover test.** During a run, stop Tomcat on one ingest instance. Its targets go unhealthy after 3 × 30 s. The client sees a few retries and no failures. Subscribers that were on that server reconnect (the A1 client reconnects on close), the ALB sends them to a healthy server, and that server sends them its cached latest leaderboard immediately.
