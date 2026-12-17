# AI usage | Member 4, SkiTrak Concierge

I used an AI assistant for the Ingest6 preflight plan and deployment scripts. I continued in Codex for the AWS test workflow, interpreting JMeter and CloudWatch, organizing evidence, drafting the report and this reflection, and preparing Git changes. The two conversations cover different stages of the work.

## Suggestions I used

- I kept the second Tomcat on loopback port 8082 and reached it through an SSH tunnel. This let me test Concierge without restarting the ingest service on 8080. The measurements include the tunnel and cannot predict public load-balancer performance.
- I repeated the same skier/day recap and checked token usage alongside latency. The repeat took 3 ms with zero tokens after a 931 ms request. A quick response alone could also have been a fallback.

## Where I changed course

- I used the existing Ingest6 host instead of the proposed new EC2 deployment. This avoided provisioning another host, but the CPU readings include other processes. I cannot assign a CPU spike to Concierge alone.
- I corrected how I applied the three-hour CloudWatch guidance. Choosing a six-hour aggregation period gave a blank graph in my shorter window. I set the UTC start and end separately and used one-minute averages so the short peaks remained visible.

## A judgment call

I questioned whether the HTML dashboard alone proved the overload run reached EC2. I kept the server counters and resource samples alongside the client evidence. The six-thread test slowed its submissions while waiting for jobs. The independent arrival schedule continued to submit work, filled the queue and received 132 HTTP 503 responses. Combining the two error rates would conceal the admission limit.

I would also track the share of answers with a narrative. In the slow run 200 jobs completed, but only 27 avoided fallback. Optimizing median latency alone would reward the system for skipping its core feature.

[Experiment evidence](load-tests/concierge/REPORT.md)
