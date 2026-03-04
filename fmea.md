# Confluent Replicator — Failure Mode and Effects Analysis (FMEA)

**Component:** `io.confluent.connect.replicator.ReplicatorSourceConnector`
**Platform:** Confluent Platform 7.x | Kafka Connect Framework
**Monitoring Framework:** REDS (Rate · Errors · Duration · Saturation)
**Environment:** Axon Cross-Cluster Replication Pipeline

---

## Introduction

This FMEA covers the **most critical and commonly occurring** failure modes for Confluent Replicator in production. Each entry is based on real exception signatures, not generic descriptions. Entries marked 🔴 are the highest-priority failures that have caused production incidents or carry high silent-failure risk.

---

## System Architecture & Pipeline Metrics
 
```mermaid
flowchart LR
  SRC[Source Cluster]
  T1[t1 MessagesInPerSec source]
  F[Consumer Fetch]
  P[Connect Task POLL]
  W[Connect Task WRITE]
  S[Producer Send]
  T5[t5 MessagesInPerSec dest]
  DEST[Destination Cluster]
 
  SRC --> T1
  T1 --> F
  F --> P
  P --> W
  W --> S
  S --> T5
  T5 --> DEST
```

> **The golden rule:** At steady state `t1 ≈ t2 ≈ t3 ≈ t4 ≈ t5`. Any persistent gap between these values is a failure signal.

| Metric | Prometheus Query | What a Drop Means |
|--------|-----------------|-------------------|
| **t1** | `sum(kafka_server_brokertopicmetrics_messagesinpersec{topic=<T>,job=axon-brokers-source})` | Upstream producer stopped |
| **t2** | `sum(kafka_connect_source_record_poll_total{job=kafka-connect-replicator})` | Consumer/task not polling |
| **t3** | `sum(kafka_connect_source_record_write_total{job=kafka-connect-replicator})` | Write stage blocked |
| **t4** | `sum(kafka_producer_record_send_total{job=kafka-connect-replicator,client_id=~"connector-producer.*"})` | Producer cannot send |
| **t5** | `sum(kafka_server_brokertopicmetrics_messagesinpersec{topic=<T>,job=axon-brokers-destination})` | Messages not arriving at dest |

---

## REDS Framework

| Signal | What It Measures | Primary Indicators |
|--------|-----------------|-------------------|
| **R** — Rate | Throughput drop anywhere in t1→t5 pipeline | `MessagesInPerSec`, `record-send-rate`, `source-record-poll-rate` |
| **E** — Errors | Task FAILED state, exceptions, error rate | `task state=FAILED`, `total-record-errors`, `record-error-rate` |
| **D** — Duration | Latency, replication lag, recovery time | `records-lag-max`, `fetch-latency-avg`, `request-latency-avg` |
| **S** — Saturation | Buffer, disk, CPU, memory, consumer lag | `buffer-available-bytes`, `disk-usage`, `HeapMemoryUsage` |

---

## RPN Scoring Model

> **RPN = Severity (S) × Occurrence (O) × Detection (D)**

| Factor | Scale | 10 means… |
|--------|-------|-----------|
| **Severity (S)** | 1–10 | Critical data loss / full outage |
| **Occurrence (O)** | 1–10 | Happens very frequently in production |
| **Detection (D)** | 1–10 | Completely undetectable without specific check |

| RPN | Priority | Action |
|-----|----------|--------|
| ≥ 140 | 🔴 CRITICAL | Immediate — escalate to P1 |
| 100–139 | 🟠 HIGH | Current sprint |
| 70–99 | 🟡 MEDIUM | Next quarter |
| < 70 | 🟢 LOW | Monitor |

---

---

# 🔴 FEATURED: Slow Consumer — Rate (R) Deep Dive

> **Why this is featured first:** Slow consumer is the most common production symptom in Confluent Replicator. It always shows as a **Rate (R)** signal first — t2 drops below t1 — before any other metric fires. Understanding *where* in the pipeline the rate drops tells you the root cause.

## Slow Consumer Diagnostic Flow
 
```mermaid
flowchart TD
  A{t1 healthy}
  A -- NO --> UP[Upstream producer issue Row 6]
 
  A -- YES --> B{t2 keeps up with t1}
  B -- NO --> C{Consumer slow}
 
  C --> SC1[Consumer lag Row 2]
  C --> SC2[Rebalance loop Row 3]
  C --> SC3[Source cluster slow Row 4]
  C --> SC4[Silent partition gap Row 5]
 
  B -- YES --> D{t3 keeps up with t2}
  D -- NO --> WB[Write backpressure Row 17]
 
  D -- YES --> E{t4 keeps up with t3}
  E -- NO --> PB[Producer throttle backpressure Rows 20 to 25]
 
  E -- YES --> F{t5 equals t4}
  F -- NO --> SD[Silent destination failure Row 30]
  F -- YES --> OK[Healthy steady state]
```

## Slow Consumer FMEA Entries

| No | Scenario | Component | Failure | Symptoms | Root Cause | Impact | Criticality | S | O | D | RPN | Replicator Resiliency | REDS | Metrics | Action | Comment |
|----|----------|-----------|---------|----------|------------|--------|-------------|---|---|---|-----|-----------------------|------|---------|--------|---------|
| 1 🔴 | Destination cluster is slow consumer — producer backpressure, lag and latency | Dest Cluster | Destination broker write path is slow causing producer send backlog and throughput collapse | `t4` drops below `t3`. `record-send-rate` falls. `buffer-available-bytes` trends down. `record-queue-time-avg` and `request-latency-avg` rise. `records-lag-max` grows with no immediate task failure | Destination broker disk I/O saturation (log flush, page cache pressure), network congestion/loss, broker CPU saturation, memory pressure, throttled replication catch-up, or overloaded controllers. Sometimes manifests as ISR churn / `UnderReplicatedPartitions` spikes | Replication throughput degrades, lag increases, end-to-end latency increases. Can cascade to consumer-side slowdown and retention risk if sustained | P1 |  |  |  |  | Degraded — tasks RUNNING but falling behind | **R, D, S** | `kafka.producer:type=producer-metrics,buffer-available-bytes` `record-queue-time-avg` `kafka.network:type=RequestMetrics,name=TotalTimeMs,request=Produce` `kafka.server:type=BrokerTopicMetrics,name=FailedProduceRequestsPerSec` Dest disk, network, CPU telemetry | Fix destination bottleneck first (disk, network, broker sizing). Alert on sustained `request-latency-avg` and producer buffer depletion. Scale dest brokers/storage. Reduce burst load during catchup | This is the most common real-world cause of "Replicator is running but lag keeps growing" |
| 2 🔴 | Consumer lag growing — cannot keep up with production | Consumer | Consumer cannot sustain required fetch/processing rate (consumption rate < production rate) | `records-lag-max` increasing continuously. `t2 < t1` gap visible. `records-consumed-rate < MessagesInPerSec`. Tasks appear RUNNING with no errors | Insufficient `tasks.max` relative to partition count. Source traffic burst. SMT processing overhead. Under-provisioned worker CPU/memory | Replication delay grows unboundedly. **Data loss risk** if source `retention.ms` expires before Replicator catches up. SLA breach for near-real-time pipelines | P1 |  |  |  |  | Degraded — lag accumulates silently | **R, S** | `kafka.consumer:type=consumer-fetch-manager-metrics,records-lag-max` `confluent.replicator:type=confluent-replicator-task-metrics,confluent-replicator-task-topic-partition-message-lag` Gap: `records-consumed-rate` vs `MessagesInPerSec` | Increase `tasks.max` to match partition count (1:1). Tune `fetch.min.bytes=1048576`, `max.poll.records=1000`. Scale Replicator workers. Alert: lag > 10,000 (warn) / > 50,000 (critical). Ensure `retention.ms` >> max expected lag recovery time | **First sign of trouble is always t2 dropping below t1** |
| 3 | Consumer group rebalance loop — repeated group instability | Consumer | Consumer repeatedly rebalances causing intermittent partition unassignment | `records-consumed-rate` spikes to 0 periodically. `CommitFailedException: Commit cannot be completed since group has already rebalanced`. `rebalance-rate-per-hour > 2`. `t2` drops repeatedly | `max.poll.interval.ms` exceeded due to slow SMT. `session.timeout.ms` too short relative to GC pauses. Rolling worker restarts triggering repeated rebalances | Replication rate drops to zero during each rebalance (10–60s). Repeated cycles prevent steady throughput | P2 |  |  |  |  | Intermittent — auto-recovers after each rebalance | **E, R** | `kafka.consumer:type=consumer-coordinator-metrics,rebalance-rate-per-hour` `assigned-partitions` fluctuating `last-heartbeat-seconds-ago` approaching `session.timeout.ms` | Increase `max.poll.interval.ms=600000`. Set `session.timeout.ms=30000`, `heartbeat.interval.ms=10000`. Use static membership: `group.instance.id`. Reduce `max.poll.records` if SMT processing is slow | Tune JVM GC first — most rebalance loops are caused by GC pauses |
| 4 | High fetch latency from source — slow data delivery to consumer | Consumer | Consumer fetch from source is slow (high fetch latency constrains consumption) | `fetch-latency-avg > 200ms`. `records-consumed-rate` below expected. `t2 < t1` gap grows slowly. No task failures | Source broker CPU/disk saturation. Cross-datacenter network latency. GC pauses on source brokers | Replication lag grows proportionally to fetch delay. No task failure. Downstream consumers on dest see delayed data. SLA breach for near-real-time use cases | P2 |  |  |  |  | Degraded — replication continues but slow | **R, D** | `kafka.network:type=RequestMetrics,name=TotalTimeMs,request=Fetch` `kafka.consumer:type=consumer-fetch-manager-metrics,fetch-latency-avg` Cross-datacenter network latency monitoring | Scale source cluster. Tune `fetch.max.wait.ms=500`. Optimize source broker GC: `-XX:+UseG1GC -XX:MaxGCPauseMillis=200`. Check inter-datacenter network path and MTU | Common in multi-region deployments with high inter-DC latency |
| 5 🔴 | tasks.max less than partition count — silent permanent partial replication | Connect Task | Some topic partitions never assigned to any task (permanent replication gap) | **No exception. No warning. No log entry.** `t2` and `t3` consistently lower than `t1`. Missing data on destination that never arrives | `tasks.max=2` for 3-partition topic. Connect creates only 2 tasks. 3rd partition has **no task and is permanently unreplicated** | **Permanent silent data loss** for all messages on unassigned partitions. Consumers on dest get only partial data. No error, no DLQ, no alert unless specifically monitored | P1 |  |  |  |  | **No detection mechanism — completely silent** | **R** | Compare `tasks.max` vs `kafka-topics --describe` (PartitionCount) `curl http://localhost:8083/connectors/<n>/tasks` (count active tasks) Per-partition throughput gap in Replicator metrics | **`tasks.max` MUST equal partition count** (1:1 mandatory). Add partition count validation to deployment automation. Alert if active task count < topic partition count. Audit ALL existing connectors | **Single most common deployment error in Replicator** |

---

---

## Table 1: Source Kafka Cluster

> Most critical failures at the source that starve the replication pipeline.

| No | Scenario | Component | Failure | Symptoms | Root Cause | Impact | Criticality | S | O | D | RPN | Replicator Resiliency | REDS | Metrics | Action | Comment |
|----|----------|-----------|---------|----------|------------|--------|-------------|---|---|---|-----|-----------------------|------|---------|--------|---------|
| 6 🔴 | Source topic zero production — upstream producer stopped | Source Cluster | Complete pipeline starvation | t1=0. No new messages. Consumer blocks on `poll()` indefinitely. Tasks stay RUNNING but idle. No errors fired | Upstream Axon producer failure. Topic deleted. Deployment issue on producer side | Complete replication stop. **Tasks show RUNNING — silent failure.** SLA breach if downstream expects continuous data | P1 |  |  |  |  | None — Replicator waits indefinitely | **R** | `kafka.server:type=BrokerTopicMetrics,name=MessagesInPerSec,topic=<T>` `kafka.server:type=BrokerTopicMetrics,name=BytesInPerSec,topic=<T>` `kafka-topics --describe` | Alert on `MessagesInPerSec=0` sustained > 5 min on any production topic. Implement dead-man-switch: minimum expected message rate per business hour. Check upstream Axon producer health | **Tasks show healthy — requires proactive rate monitoring on t1** |
| 7 | Source partition leader unavailable — broker failure | Source Cluster | Consumer cannot fetch from one or more partitions (leader unavailable) | `LeaderNotAvailableException` during fetch. Per-partition rate = 0. `UnderReplicatedPartitions > 0`. Only affected partitions stall | Source broker crash or network isolation. Leader election in progress | Affected partitions stall. Tasks on those partitions stop fetching. Other partitions continue. Gap until new leader elected (seconds to minutes) | P1 |  |  |  |  | Partial — other tasks/partitions unaffected | **E, R** | `kafka.server:type=ReplicaManager,name=UnderReplicatedPartitions` `kafka.cluster:type=Partition,name=InSyncReplicasCount,topic=<T>,partition=<P>` | Configure `min.insync.replicas=2`. Set `unclean.leader.election.enable=false`. Alert on `UnderReplicatedPartitions > 0` immediately | Specific to affected partitions only — check per-partition lag |
| 8 | Source ACL/authentication failure — cannot consume | Source Cluster | Consumer authorization failure (cannot READ source topic/group) | `TopicAuthorizationException: Not authorized to access topics: [<topic>]` or `GroupAuthorizationException`. Task state = FAILED. t2 = 0 | Replicator consumer principal missing READ ACL. Credentials rotated without updating Replicator config | All tasks FAILED. Zero replication. Clearly visible in task trace | P1 |  |  |  |  | No resiliency — authorization required | **E** | Task state = FAILED with `TopicAuthorizationException` `kafka-acls --list --topic <T>` | Grant READ ACL: `kafka-acls --add --allow-principal User:<principal> --operation READ --topic <T> --group <group>`. Validate auth in deployment checklist | Obvious and fast to fix — include in deployment pre-flight |
| 9 | Offset out of range — retention expired during downtime | Source Cluster | Stored consumer offset invalid (offset out of range / behind log start) | `OffsetOutOfRangeException: Fetch position <offset> is out of range for partition <T>-<P>`. Task fails or skips | Source `retention.ms` expired while Replicator was paused. Stored offset now behind `LogStartOffset` | **Data loss:** messages between expired offset and current `LogStartOffset` permanently gone | P1 |  |  |  |  | No resiliency — data permanently lost | **E, D** | `OffsetOutOfRangeException` in task logs `kafka.log:type=Log,name=LogStartOffset,topic=<T>,partition=<P>` vs consumer offset | Set `retention.ms` >> worst-case downtime (≥ 168h for P1 topics). Alert when lag × rate approaches retention boundary. Set `auto.offset.reset=earliest` | **Most common cause of data loss during planned maintenance** |
| 10 | Source topic deleted while replicator running | Source Cluster | Task crash on topic access | Task FAILED. `UnknownTopicOrPartitionException` in trace. `topic.whitelist` topic no longer exists | Admin accidentally deleted replicated topic | Entire connector fails if only one topic in whitelist. Rate drops to 0 | P1 |  |  |  |  | No resiliency — topic required | **E, R** | `UnknownTopicOrPartitionException` in task logs `kafka-topics --describe --topic <T>` | Add deletion protection on replicated topics. Alert on `UnknownTopicOrPartitionException`. Use `topic.regex` for dynamic topic discovery | Add topic protection to Kafka admin policy |

---

## Table 2: Consumer / Fetch Layer

> See also **Slow Consumer section above** for Rate-specific consumer failures (Rows 1 through 5).

| No | Scenario | Component | Failure | Symptoms | Root Cause | Impact | Criticality | S | O | D | RPN | Replicator Resiliency | REDS | Metrics | Action | Comment |
|----|----------|-----------|---------|----------|------------|--------|-------------|---|---|---|-----|-----------------------|------|---------|--------|---------|

---

## Table 3: Connect Task (POLL & WRITE — Unified Source Task)

| No | Scenario | Component | Failure | Symptoms | Root Cause | Impact | Criticality | S | O | D | RPN | Replicator Resiliency | REDS | Metrics | Action | Comment |
|----|----------|-----------|---------|----------|------------|--------|-------------|---|---|---|-----|-----------------------|------|---------|--------|---------|
| 15 | Connector RUNNING but all tasks FAILED — zero replication | Connect Task | Connector reports RUNNING while tasks are FAILED (connector/task state divergence) | `connector.state=RUNNING` but `tasks[0,1,2].state=FAILED`. t2=0, t3=0, t4=0. No data moving | Tasks fail on first poll attempt (SR down, dest unreachable, schema mismatch). Connector coordinator stays RUNNING | **Zero replication despite connector appearing healthy.** Critical monitoring gap if alerts check only connector-level state | P1 |  |  |  |  | No resiliency — all tasks stopped | **E, R** | `curl http://localhost:8083/connectors/<n>/status \| python3 -m json.tool` Each task `.state` field `kafka.connect:type=connector-task-metrics,status=FAILED` | **Alert on individual task state, not connector state.** Read `.trace` field for root cause. Restart: `POST /connectors/<n>/tasks/{id}/restart` or `?includeTasks=true` | **Must monitor task-level state — connector-level state is misleading** |
| 16 | Task crash — uncaught exception stops partition replication | Connect Task | Task fails due to uncaught exception (task enters FAILED state) | `task-error-count` increases. Task state = FAILED with stack trace. Lag grows only on failed task's partitions | Uncaught exception in task thread. OOM in task. Invalid connector config | Partitions assigned to failed task stop. Other tasks continue | P1 |  |  |  |  | Partial — other tasks continue | **E** | `kafka.connect:type=task-error-metrics,total-errors-logged` `kafka.connect:type=connector-task-metrics,status=FAILED` | Read full stack trace before restarting. Configure `errors.tolerance=all` with DLQ. Enable task restart policy | Always read trace — restarting without fixing loops |
| 17 | Write rate drops below poll rate — backpressure cascade | Connect Task | Internal queue fills, t3 < t2 | `source-record-write-rate < source-record-poll-rate`. `buffer-available-bytes` dropping. Tasks RUNNING but throughput degraded | Destination cluster slowing. Producer buffer filling. Cross-cluster network congestion | Queue backs up. Memory pressure grows. Eventually poll blocks. Latency rises even though tasks appear RUNNING | P2 |  |  |  |  | Backpressure accumulation | **R, S** | `kafka.connect:type=source-task-metrics,source-record-write-rate` vs `source-record-poll-rate` `kafka.producer:type=producer-metrics,buffer-available-bytes` `record-queue-time-avg > 100ms` | Increase `buffer.memory=134217728` (128MB). Fix destination cluster bottleneck. Alert on write/poll rate gap > 20% | Root cause is always destination — fix dest, not buffer size |
| 18 | Connect internal topic unavailable — offset commit failure | Connect Task | Cannot track replication progress | `ConnectException: Failed to fetch offsets` `Failed to commit offsets to __connect-offsets`. Task state = FAILED | `__connect-offsets` topic unavailable on dest cluster. ISR < `min.insync.replicas` | All tasks fail. Cannot restore position or commit. Full replication outage | P1 |  |  |  |  | No resiliency — offset infrastructure required | **E** | `kafka-topics --describe --topic __connect-offsets` (check ISR) Failed offset commit in Connect worker logs | Ensure `__connect-offsets`, `__connect-configs`, `__connect-status` have RF ≥ 3 and `min.insync.replicas=2` | Never run Connect internal topics on a degraded destination cluster |
| 19 | Destination time drift breaks timestamp-based offset translation | Connect Task | Timestamp-based offset mapping incorrect due to clock skew | DR drill shows consumer translation gaps/duplicates. `__consumer_timestamps` entries appear in the future/past. Inconsistent failover behavior between environments | NTP not enforced. Clock drift between Connect workers, brokers, or consumers across clusters | Failover correctness degraded. Duplicates or gaps during DR events. Difficult to debug post-incident | P1 |  |  |  |  | No automatic correction — must fix time sync | **D** | Node time offset monitoring (NTP/Chrony). Compare broker `LogAppendTime` patterns. Validate `__consumer_timestamps` sanity in DR test | Enforce NTP/Chrony on all nodes. Add time drift alerts (> 1s warn, > 5s critical). Repeat DR translation tests after infra changes | Time sync is a prerequisite for timestamp-based DR guarantees |

---

## Table 4: Producer / Send Layer

| No | Scenario | Component | Failure | Symptoms | Root Cause | Impact | Criticality | S | O | D | RPN | Replicator Resiliency | REDS | Metrics | Action | Comment |
|----|----------|-----------|---------|----------|------------|--------|-------------|---|---|---|-----|-----------------------|------|---------|--------|---------|
| 20 | Producer throttled by destination quota — lag grows silently | Producer | Producer throttled by quota (send rate capped without errors) | `produce-throttle-time-avg > 0` sustained. `record-send-rate` capped below poll rate. Lag grows. **No exception logged** | Destination enforces `producer_byte_rate` quota on Replicator principal. Common after cluster reconfig | Throughput capped. Lag grows at `production_rate - throttle_rate`. No task failure. Very hard to detect | P2 |  |  |  |  | Controlled throttle — tasks RUNNING | **R, S** | `kafka.producer:type=producer-metrics,produce-throttle-time-avg > 0` `produce-throttle-time-max` `kafka-configs --describe --entity-type clients --entity-name <principal>` | Increase quota: `kafka-configs --alter --entity-type clients --entity-name <principal> --add-config producer_byte_rate=<limit>`. Alert on `produce-throttle-time-avg > 100ms` | `produce-throttle-time-avg` is often missing from default dashboards — add it |
| 21 | Send failures — destination broker unreachable | Producer | Produce requests fail (destination brokers unreachable / request timeouts) | `record-error-rate > 0`. `TimeoutException: Expiring record(s)`. `NetworkException: server disconnected`. `record-retry-rate` increases | Destination broker unreachable or overloaded. Network issue. ISR issues with `acks=all` | With `retries=max` data preserved in buffer. With limited retries: **data loss** | P1 |  |  |  |  | Retries with backoff — data in buffer during outage | **E, R** | `kafka.producer:type=producer-metrics,record-error-rate > 0` `record-retry-rate` `record-send-rate` drop | Set `retries=2147483647`. Enable `enable.idempotence=true`. Alert on `record-error-rate > 0` | `retries=max` is mandatory — prevents data loss during transient outage |
| 22 | Producer buffer exhausted — all replication blocked | Producer | Producer buffer exhausted causing send() to block/fail allocations | `BufferExhaustedException` or `TimeoutException: Failed to allocate memory`. `buffer-available-bytes=0`. All task threads blocked on `producer.send()` | Destination write latency high. Default `buffer.memory=32MB` exhausted | All task threads block. All replication stops. Cascades upstream — consumer lag grows | P1 |  |  |  |  | Complete blocking until buffer frees | **R, S** | `kafka.producer:type=producer-metrics,buffer-available-bytes` approaching 0 `record-queue-time-avg > 1000ms` | Increase `buffer.memory=134217728` (128MB). Set `max.block.ms=60000`. Fix dest bottleneck. Alert on `buffer-available-bytes < 10%` | Fix destination — buffer increase only delays failure |
| 23 | Record too large — large message rejected by destination | Producer | Record rejected due to message size limit (record too large) | `RecordTooLargeException: The message is X bytes`. `record-error-rate` spikes for those messages | Source `max.message.bytes` > destination `max.message.bytes` | Affected large messages dropped or sent to DLQ. Silent data loss if DLQ not monitored | P2 |  |  |  |  | Partial — small messages continue | **E** | `RecordTooLargeException` count in logs `kafka-configs --describe --topic <T>` (compare src vs dest) | Enable `topic.config.sync=true` to auto-sync source topic configs. Increase dest `message.max.bytes` and `replica.fetch.max.bytes` | Enable `topic.config.sync=true` — prevents this class of config drift |
| 24 | Idempotence disabled — duplicates on retries during broker failover | Producer | Duplicate records produced during retry/failover | During dest broker failover: `record-retry-rate` spikes, downstream consumers see duplicates. No connector error. | `enable.idempotence=false` or incompatible producer config. Misconfigured acks/inflight requests. Custom overrides in connector worker | Duplicate delivery breaks exactly-once assumptions in downstream systems | P2 |  |  |  |  | Retries happen but duplicates not prevented | **D** | Downstream dedupe metrics. `kafka.producer:type=producer-metrics,record-retry-rate` Correlate with broker failover events | Enforce `enable.idempotence=true`. Keep `acks=all`. Ensure `max.in.flight.requests.per.connection<=5` when idempotence enabled | This is often missed because replication “looks fine” |
| 25 | DNS resolution failure — brokers intermittently unreachable | Producer | Broker endpoints cannot be resolved (intermittent connect failures) | `UnknownHostException` in worker logs. Bursty send failures. Tasks flap between RUNNING/FAILED depending on retries | DNS outage, bad resolver config in container, short TTL with unstable upstream | Intermittent replication outages and lag spikes | P2 |  |  |  |  | Retries mask the issue until max.block / request timeout | **E, D** | Worker logs for `UnknownHostException`. DNS resolver health. Network telemetry for failed lookups | Use stable DNS, redundant resolvers. Prefer static IPs/hostAliases where appropriate. Increase DNS cache TTL in JVM if needed | Easy to confuse with “network flakiness” without log-based alerting |

---

## Table 5: Schema Registry & Avro Serialization

| No | Scenario | Component | Failure | Symptoms | Root Cause | Impact | Criticality | S | O | D | RPN | Replicator Resiliency | REDS | Metrics | Action | Comment |
|----|----------|-----------|---------|----------|------------|--------|-------------|---|---|---|-----|-----------------------|------|---------|--------|---------|
| 26 | Destination Schema Registry unreachable — all tasks FAILED | Schema Registry (Dest) | Cannot reach destination Schema Registry (schema lookup/deserialize fails) | `connector.state=RUNNING`, `tasks[0,1,2].state=FAILED`. Trace: `DataException: Failed to deserialize data for topic <T> to Avro` → `Caused by: java.net.ConnectException: Connection refused to https://<SR>:8081` | Dest SR pod stopped. Network route broken. Fresh task start has no schema cache → immediate failure on all tasks | All tasks fail immediately. Zero replication. Source lag grows. No cached schemas to fall back on | P1 |  |  |  |  | No resiliency on fresh deploy | **E, R** | `kafka.connect:type=connector-task-metrics,status=FAILED` `task-error-count` `docker logs kafka-connect \| grep "Connection refused.*8081"` | Restart Dest SR: `docker start schema-registry`. Verify: `curl -k https://<SR>:8081/subjects`. Restart tasks. Add SR health check to readiness probe. SR HA with ≥ 3 replicas | Most common Avro replication failure. Restart alone not enough — verify SR health first |
| 27 | Unknown magic byte — non-Avro message in Avro-configured topic | Schema Registry | Non-Avro payload in Avro topic (unknown magic byte) | `SerializationException: Unknown magic byte!` `at io.confluent.kafka.serializers.AbstractKafkaSchemaSerDe.getByteBuffer(AbstractKafkaSchemaSerDe.java:638)` | Plain-text message produced into Avro topic. First byte must be `0x00`. Caused by `kafka-console-producer` or misconfigured producer | Task crashes on that partition. **Restart does not fix — must clear message via topic cleanup or offset reset** | P1 |  |  |  |  | Partial — other partitions on separate tasks continue | **E** | `kafka.connect:type=task-error-metrics,total-record-errors` `docker logs \| grep "Unknown magic byte"` `kafka-console-consumer \| cat -v` (first byte must be `^@`) | Delete/recreate topic to remove corrupted messages. Reset offsets: `kafka-consumer-groups --reset-offsets --to-latest`. Enforce ACLs to block non-Avro producers | **Redeploying connector without clearing topic always re-fails** |
| 28 | Schema subject not found — error 40403 | Schema Registry | Task fails to serialize | `RestClientException: Schema not found; error code: 40403`. `SerializationException: Error retrieving Avro schema for id 1` | Schema subject deleted from Dest SR. Schema never registered on Dest SR before connector started | Task fails for affected schema subject. All tasks on partitions using that schema stop | P1 |  |  |  |  | No resiliency — schema must exist on Dest SR | **E, R** | `curl https://<DestSR>:8081/subjects` `RestClientException 40403` count in logs | Re-register schema: `curl -X POST .../subjects/<topic>-value/versions`. Verify schema ID matches source. Use Schema Linking (CP 7.2+) | Schema must exist on Dest SR before connector starts |
| 29 | Schema ID mismatch — silent data corruption across clusters | Schema Registry | No errors — wrong data silently delivered | **No exception. No error. No alert.** Tasks RUNNING. Messages replicated. But consumers read garbled/wrong-typed data | Src SR `id=1` → Schema A. Dest SR independently `id=1` → Schema B. Avro embeds only the ID. Dest consumers use wrong schema | **Silent data corruption.** No task failure. No alert. Data appears to replicate successfully but content is semantically wrong | P1 |  |  |  |  | **Completely undetectable from Replicator metrics** | **D** | Compare schema content: `curl <SrcSR>/schemas/ids/1` vs `curl <DestSR>/schemas/ids/1` End-to-end payload validation Consumer deserialization output inspection | Register schemas on Dest SR in same order as Src SR to preserve IDs. Use Schema Linking. Implement end-to-end payload validation in DR testing | **Highest detection difficulty of all failure modes in this document** |

---

## Table 6: Destination Kafka Cluster

| No | Scenario | Component | Failure | Symptoms | Root Cause | Impact | Criticality | S | O | D | RPN | Replicator Resiliency | REDS | Metrics | Action | Comment |
|----|----------|-----------|---------|----------|------------|--------|-------------|---|---|---|-----|-----------------------|------|---------|--------|---------|
| 30 | t5=0 while t4>0 — silent zero throughput on destination | Dest Cluster | No messages arriving despite healthy producer | `record-send-rate > 0` (t4). `MessagesInPerSec=0` on dest topic (t5). Replicator shows RUNNING. Dest consumers starved | Partition leaders on failed brokers. Wrong topic name from `topic.rename.format` mismatch. Transactions not completing | **Silent complete failure.** Replicator and producer look healthy. Only t5 monitoring reveals the problem | P1 |  |  |  |  | **No detection from Replicator side alone** | **R** | `kafka.server:type=BrokerTopicMetrics,name=MessagesInPerSec,topic=<T>,job=dest-brokers` (t5) Compare t4 vs t5 gap | **Monitor t5 independently.** Alert when t5=0 while t4>0. End-to-end message count validation. Check dest topic partition leader health | **Must monitor both t4 AND t5** |
| 31 | Destination broker crash — offline partitions | Dest Cluster | Write failures for affected partitions | `OfflinePartitionsCount > 0`. `NetworkException` from producer. `FailedProduceRequestsPerSec > 0` | Dest broker OOM, hardware failure, OS crash | With RF=3, `min.insync.replicas=2`: auto-recovery. Without HA: complete failure for affected partitions | P1 |  |  |  |  | Auto-recovery with proper HA config | **E, R** | `kafka.controller:type=KafkaController,name=OfflinePartitionsCount` `kafka.server:type=ReplicaManager,name=UnderReplicatedPartitions` | Deploy with RF=3, `min.insync.replicas=2`. Enable broker auto-restart. Alert on `OfflinePartitionsCount > 0` | HA is the only resiliency — no config = full failure |
| 32 | Destination disk full — writes blocked | Dest Cluster | All produce to affected broker fails | `LogDirectoryOffline`. `FailedProduceRequestsPerSec > 0`. `IOException: No space left on device` | Disk exhausted. Insufficient retention config. Unexpected replication catchup burst | All produce to that broker fails. Replicator retries (data in buffer). Partitions unavailable for writes | P1 |  |  |  |  | Retries preserve data in buffer temporarily | **R, S** | `kafka.log:type=LogManager,name=LogDirectoryOffline` OS disk usage > 90% `kafka.server:type=BrokerTopicMetrics,name=FailedProduceRequestsPerSec` | Alert at 80% disk with 1-hour forecast. Auto-scale volumes. Set `retention.ms=604800000`. Pre-size for catchup bursts | Size destination disk for replication catchup, not just steady state |
| 33 | Destination ACL — Replicator cannot produce | Dest Cluster | Producer authorization failure (cannot WRITE destination topic) | Task state = FAILED. `TopicAuthorizationException: Not authorized to access topics: [<dest-topic>]`. `FailedProduceRequestsPerSec > 0` | Replicator principal missing WRITE ACL on destination topic | All tasks FAILED. Zero replication. Immediately obvious in task trace | P1 |  |  |  |  | No resiliency — authorization required | **E** | Task state = FAILED with `TopicAuthorizationException` `kafka-acls --list --topic <dest-topic>` | Grant WRITE ACL: `kafka-acls --add --allow-principal User:<principal> --operation WRITE --topic <dest-topic>`. Automate in topic creation workflow | Fast fix — include in destination topic creation runbook |

---

## Table 7: Confluent Replicator Platform-Specific

> Platform-level failures — most are preventable with operational discipline and proactive monitoring.

| No | Scenario | Component | Failure | Symptoms | Root Cause | Impact | Criticality | S | O | D | RPN | Replicator Resiliency | REDS | Metrics | Action | Comment |
|----|----------|-----------|---------|----------|------------|--------|-------------|---|---|---|-----|-----------------------|------|---------|--------|---------|
| 34 | Confluent license expiry — all replication halts | Platform | All connectors stop simultaneously | `LicenseExpiredException: License for io.confluent.connect.replicator.ReplicatorSourceConnector has expired`. ALL tasks FAILED after 30-day grace period | License expired. Stored in `_confluent-command` topic. 30-day grace period then complete halt | **All Replicator connectors stop at same time.** Zero replication until renewed | P1 |  |  |  |  | 30-day grace period only | **E, R** | `LicenseExpiredException` in Connect worker logs `kafka-topics --describe --topic _confluent-command` Confluent Control Center license status | Alert 90/60/30 days before expiry. Renew before expiry. Update `_confluent-command`. Test renewal in staging | Calendar alert 90 days in advance — renewal coordination takes time |
| 35 | SSL/TLS certificate expiry — all connections fail | Platform | TLS authentication fails due to expired/invalid certificate | `SSLHandshakeException: PKIX path validation failed: validity check failed`. All tasks FAILED. Affects broker and SR connections | JKS keystore or truststore certificate expired. No automated cert renewal | All tasks fail immediately. Zero replication | P1 |  |  |  |  | No resiliency — TLS required for all connections | **E** | `SSLHandshakeException` in Connect worker logs `openssl x509 -in /tmp/sr/client-cert.pem -noout -enddate` | Monitor cert expiry 60 days ahead. Automate with cert-manager or Vault PKI. Test rotation in staging | Add cert expiry check to monthly operational checklist |

---

---

## Scenario Explanations (Rows 1 to 35)
 
 > Detailed, presentation-ready explanations will be inserted here.

### Row 1 - Destination cluster is slow consumer - producer backpressure, lag and latency
 - **What it is**
   Replicator tasks stay RUNNING, but the destination broker write path is slow. Producer sends back up, so overall replication throughput collapses while lag and end-to-end latency grow.
 - **Why it happens**
   Destination brokers are saturated: disk I/O saturation (log flush, page cache pressure), network congestion/loss, broker CPU saturation, memory pressure, throttled replication catch-up, or overloaded controllers. Sometimes manifests as ISR churn / `UnderReplicatedPartitions` spikes
 - **How to detect (metrics/logs)**
   Producer: `buffer-available-bytes` trends down, `record-queue-time-avg` rises, `record-send-rate` drops below write stage.
   Destination: Produce request latency rises (`RequestMetrics TotalTimeMs Produce` / `request-latency-avg`), `UnderReplicatedPartitions` spikes, broker disk/network/CPU saturation telemetry.
 - **How to confirm fast**
   Validate that consumption and write are not the bottleneck: t2 and t3 are healthy, but t4 collapses with rising producer queue time, and destination produce latency is elevated.
 - **First actions**
   Fix destination bottleneck first (disk, network, broker sizing). Alert on sustained producer buffer depletion + high produce latency; scale destination or reduce catch-up burst.

### Row 2 - Consumer lag growing - cannot keep up with production
 - **What it is**
   Consumer side cannot sustain required fetch/processing rate, so lag grows continuously without immediate task failures.
 - **Why it happens**
   Not enough tasks for partition count, bursty production, SMT overhead, under-provisioned worker CPU/memory, or source-side fetch constraints.
 - **How to detect (metrics/logs)**
   `records-lag-max` increases continuously, t2 stays below t1, and `records-consumed-rate` is persistently below `MessagesInPerSec`.
 - **How to confirm fast**
   Compare `tasks.max` to partition count and verify worker saturation (CPU, GC). Check if lag is uniform across partitions or concentrated on a subset.
 - **First actions**
   Increase `tasks.max` (prefer 1:1 with partitions for critical topics), scale workers, reduce SMT cost, and ensure `retention.ms` covers worst-case catch-up time.

### Row 3 - Consumer group rebalance loop - repeated group instability
 - **What it is**
   Frequent rebalances cause intermittent partition unassignment, making replication “stop and go”.
 - **Why it happens**
   `max.poll.interval.ms` exceeded (slow processing), `session.timeout.ms` too low vs GC pauses, rolling restarts, network jitter, or unstable workers.
 - **How to detect (metrics/logs)**
   `rebalance-rate-per-hour` elevated, `CommitFailedException` in logs, `assigned-partitions` flaps, and throughput periodically drops to 0.
 - **How to confirm fast**
   Correlate rate drops with rebalance events. Check worker logs around poll/heartbeat timing and GC pause windows.
 - **First actions**
   Increase `max.poll.interval.ms`, tune `session.timeout.ms`/`heartbeat.interval.ms`, fix GC/CPU starvation, and consider static membership.

### Row 4 - High fetch latency from source - slow data delivery to consumer
 - **What it is**
   The consumer fetch path is slow, capping consumption rate and driving lag growth.
 - **Why it happens**
   Source broker disk/CPU saturation, cross-datacenter latency, broker GC pauses, or network path issues.
 - **How to detect (metrics/logs)**
   `fetch-latency-avg` high; source Fetch request latency increases; t2 remains below t1 with tasks RUNNING.
 - **How to confirm fast**
   Compare fetch latency to baseline RTT and source broker health. Identify whether the slowdown is cluster-wide or topic/partition-specific.
 - **First actions**
   Fix source cluster constraints (scale, tune GC, storage), validate inter-DC network; only then tune fetch settings.

### Row 5 - tasks.max less than partition count - silent permanent partial replication
 - **What it is**
   Some partitions are never assigned to any task, so those partitions are permanently not replicated with no explicit error.
 - **Why it happens**
   `tasks.max` is set lower than the topic partition count; Connect creates fewer tasks than partitions.
 - **How to detect (metrics/logs)**
   No exception. Detect by comparing Connect task count to partition count and by per-partition throughput gaps.
 - **How to confirm fast**
   `GET /connectors/<n>/tasks` count vs `kafka-topics --describe` partition count.
 - **First actions**
   Enforce `tasks.max` equals partition count (guardrail). Add a deployment validation step and alert on task/partition mismatch.

### Row 6 - Source topic zero production - upstream producer stopped
 - **What it is**
   There is nothing to replicate. Replicator looks healthy but is idle (a classic silent operational failure if you only monitor connector state).
 - **Why it happens**
   Upstream producer outage, deployment issue, topic deleted, or business process stops producing.
 - **How to detect (metrics/logs)**
   t1 `MessagesInPerSec` for the topic is 0 for longer than expected business idle time.
 - **How to confirm fast**
   Verify source topic input rate directly on brokers; check producer health and recent deploys.
 - **First actions**
   Implement dead-man-switch alerting on minimum expected t1 rate per topic (and per business hours).

### Row 7 - Source partition leader unavailable - broker failure
 - **What it is**
   Consumer cannot fetch from one or more partitions because the leader is unavailable, so impacted partitions stall while others may continue.
 - **Why it happens**
   Broker crash, network isolation, or leader election in progress.
 - **How to detect (metrics/logs)**
   `LeaderNotAvailableException` / fetch errors, `UnderReplicatedPartitions` rises, partition-level lag spikes.
 - **How to confirm fast**
   Identify stalled partitions and check leader/ISR state; correlate with broker health events.
 - **First actions**
   Restore broker health and ensure correct RF/ISR settings; alert immediately on `UnderReplicatedPartitions > 0` for critical pipelines.

### Row 8 - Source ACL/authentication failure - cannot consume
 - **What it is**
   Replicator consumer is not authorized to read the source topic or join the group; tasks fail and replication stops.
 - **Why it happens**
   Missing READ ACLs, wrong principal, expired/rotated credentials, or misconfigured SASL/TLS settings.
 - **How to detect (metrics/logs)**
   Task state FAILED with `TopicAuthorizationException` or `GroupAuthorizationException` in the task trace.
 - **How to confirm fast**
   Check task `.trace`, then validate ACLs with `kafka-acls --list` for the principal and topic/group.
 - **First actions**
   Fix ACLs/credentials; add auth validation as a pre-flight check in deployments.

### Row 9 - Offset out of range - retention expired during downtime
 - **What it is**
   Stored consumer offsets are no longer valid because the data has aged out. Replicator cannot fetch from the recorded position, and gaps are permanent.
 - **Why it happens**
   Replicator was paused/down while the source topic retention advanced beyond the committed offsets; common after long outages or maintenance.
 - **How to detect (metrics/logs)**
   `OffsetOutOfRangeException` in task trace/logs. Offsets behind broker `LogStartOffset`.
 - **How to confirm fast**
   Compare consumer group offset vs partition `LogStartOffset` (broker metrics or `kafka-log-dirs`/describe output).
 - **First actions**
   Increase retention for critical topics; alert when lag × rate approaches retention boundary; define an outage runbook that checks retention risk.

### Row 10 - Source topic deleted while replicator running
 - **What it is**
   Connector fails because the topic disappears; replication stops for that topic immediately.
 - **Why it happens**
   Admin deletion, automation mistakes, or environment recreation without updating connector allowlist/regex.
 - **How to detect (metrics/logs)**
   `UnknownTopicOrPartitionException` in task trace; tasks FAILED; t2/t3/t4 drop for that topic.
 - **How to confirm fast**
   `kafka-topics --describe --topic <T>` returns not found; check broker delete logs/audit.
 - **First actions**
   Protect replicated topics from deletion; add alerts for unknown topic exceptions; tighten admin controls.

### Row 11 - Consumer heartbeat timeout - GC pause evicts consumer
 - **What it is**
   Consumer is removed from the group due to missed heartbeats; rebalances pause replication across partitions.
 - **Why it happens**
   Stop-the-world GC, CPU contention, noisy neighbors, or too many tasks per worker.
 - **How to detect (metrics/logs)**
   `last-heartbeat-seconds-ago` climbs; rebalance rate increases; GC collection time spikes; throughput drops periodically.
 - **How to confirm fast**
   Correlate heartbeat gaps/rebalances with JVM GC metrics and worker CPU saturation.
 - **First actions**
   Tune heap/GC, scale out workers, reduce task density; adjust `session.timeout.ms` and `heartbeat.interval.ms` only after stabilizing GC.

### Row 12 - Consumer deserialization errors - bad record in topic
 - **What it is**
   Records cannot be deserialized; either tasks fail (default) or records are skipped if error tolerance is enabled.
 - **Why it happens**
   Wrong converter config, schema mismatch, corrupt data, or mixed-format producers.
 - **How to detect (metrics/logs)**
   `SerializationException` in task trace; `total-record-errors` / `total-record-failures` rise.
 - **How to confirm fast**
   Identify the failing partition/offset from trace; inspect the record with a consumer using the expected converter.
 - **First actions**
   Enable DLQ + `errors.tolerance=all` where acceptable; fix producer/schema issues; block invalid producers via ACLs.

### Row 13 - Consumer OOM - worker JVM crash takes all tasks down
 - **What it is**
   Worker JVM crashes due to OOM; all connectors/tasks on that worker stop and reassign.
 - **Why it happens**
   Undersized heap, memory leak, large schema cache, large messages, or too many connectors per worker.
 - **How to detect (metrics/logs)**
   `OutOfMemoryError` in logs; container restart count; `HeapMemoryUsage` trends high with long GC pauses.
 - **How to confirm fast**
   Check restart timestamps and heap usage trend before crash; confirm whether failure is repeatable after restart.
 - **First actions**
   Increase heap and spread connectors; add GC logging and heap dump on OOM; reduce max in-flight/poll sizes if necessary.

### Row 14 - Connector RUNNING but all tasks FAILED - zero replication
 - **What it is**
   Connector-level state misleads; tasks are FAILED so data movement is actually zero.
 - **Why it happens**
   Immediate task failures (auth, SR down, broker unreachable) while the connector coordinator still reports RUNNING.
 - **How to detect (checks)**
   `GET /connectors/<n>/status` shows tasks FAILED even when connector RUNNING; t2/t3/t4 all near 0.
 - **How to confirm fast**
   Read each task `.trace` field to find the first exception; confirm it reproduces on task restart.
 - **First actions**
   Alert on task states; fix root cause first, then restart tasks with `POST /connectors/<n>/tasks/{id}/restart`.

### Row 15 - Task crash - uncaught exception stops partition replication
 - **What it is**
   One or more tasks fail; only the partitions assigned to those tasks stop replicating.
 - **Why it happens**
   Uncaught exception, bad record handling, connector bug, or resource exhaustion on a single worker.
 - **How to detect (metrics/logs)**
   Task state FAILED; per-partition lag grows only for partitions owned by the failed task.
 - **How to confirm fast**
   Map partitions to tasks and identify which task owns the lagging partitions.
 - **First actions**
   Use the task trace to remediate; restart only impacted tasks; add alerting for partial partition lag divergence.

### Row 16 - Write backpressure: write rate drops below poll rate
 - **What it is**
   The task WRITE stage cannot keep up with POLL; internal buffering grows and lag/latency increase.
 - **Why it happens**
   Downstream producer/destination slowness, network congestion, or too-small producer buffers.
 - **How to detect (metrics/logs)**
   `source-record-write-rate < source-record-poll-rate`; rising `record-queue-time-avg`; falling `buffer-available-bytes`.
 - **How to confirm fast**
   Validate destination produce latency and producer buffer pressure at the same time as the write/poll divergence.
 - **First actions**
   Treat as destination-side issue first; scale destination, reduce catch-up load; consider buffer increases only as mitigation.

### Row 17 - Connect internal topic unavailable - offset commit failure
 - **What it is**
   Tasks cannot commit or fetch offsets from `__connect-offsets`, so replication progress tracking breaks and tasks fail.
 - **Why it happens**
   Internal topics degraded/unavailable, ISR below `min.insync.replicas`, or destination cluster instability.
 - **How to detect (metrics/logs)**
   Connect worker logs show offset commit/fetch failures; tasks transition to FAILED.
 - **How to confirm fast**
   Describe `__connect-offsets` and check ISR/URP; verify broker availability.
 - **First actions**
   Restore destination/internal topic health; ensure RF>=3 and `min.insync.replicas=2` for internal topics.

### Row 18 - Connect offsets topic misconfigured - compaction disabled or retention too low
 - **What it is**
   Offsets are lost/corrupted; after restart, tasks may replay, duplicate, or skip data.
 - **Why it happens**
   `cleanup.policy=delete` or aggressive retention on `__connect-offsets` due to misconfig or defaults.
 - **How to detect (checks)**
   Unexpected offset resets after restart; missing offset records; internal topic config drift.
 - **How to confirm fast**
   Check `__connect-offsets` topic configuration and recent changes/audit.
 - **First actions**
   Enforce `cleanup.policy=compact` and protect internal topic configs; review cluster defaults applied to internal topics.

### Row 19 - Destination time drift breaks timestamp-based offset translation
 - **What it is**
   Timestamp-based translation produces incorrect mappings, causing gaps/duplicates in DR failover scenarios.
 - **Why it happens**
   Clock skew across brokers/workers/consumers or between clusters; NTP not enforced.
 - **How to detect (checks)**
   DR drill mismatch; time offset monitoring indicates drift; `__consumer_timestamps` appears inconsistent.
 - **How to confirm fast**
   Compare system times and NTP offsets across all participating nodes.
 - **First actions**
   Enforce NTP/Chrony; add drift alerts; re-run DR translation validation after infra changes.

### Row 20 - Producer throttled by destination quota - lag grows silently
 - **What it is**
   Producer send rate is capped by quota without throwing errors; lag grows slowly and can be missed.
 - **Why it happens**
   Destination enforces a client quota (`producer_byte_rate`) on the Replicator principal.
 - **How to detect (metrics/logs)**
   `produce-throttle-time-avg` > 0 sustained; t4 is capped below t3 while tasks remain RUNNING.
 - **How to confirm fast**
   Describe quotas for the Replicator principal/client-id and correlate throttle time with throughput ceiling.
 - **First actions**
   Increase quota or re-balance load; add explicit alerting on throttle time.

### Row 21 - Send failures - destination broker unreachable
 - **What it is**
   Produce requests fail or time out; replication stalls or becomes extremely slow depending on retries and blocking behavior.
 - **Why it happens**
   Destination broker outage, network partition, TLS/SASL failures, or ISR issues when using `acks=all`.
 - **How to detect (metrics/logs)**
   Producer `record-error-rate` > 0; `TimeoutException: Expiring record(s)`; `NetworkException: server disconnected`; retry rate increases and send rate drops.
 - **How to confirm fast**
   Correlate error bursts with destination broker/network alerts; confirm connectivity from workers to destination bootstrap.
 - **First actions**
   Restore broker/network health; ensure `retries` is effectively infinite and `enable.idempotence=true` to avoid loss/duplicates during recovery.

### Row 22 - Producer buffer exhausted - all replication blocked
 - **What it is**
   The producer cannot allocate buffer; `send()` blocks and the replication pipeline effectively stops even though tasks may still appear RUNNING.
 - **Why it happens**
   Destination write latency is high and the producer accumulates in-flight records; default `buffer.memory` is too small for sustained backpressure.
 - **How to detect (metrics/logs)**
   `buffer-available-bytes` approaches 0; `record-queue-time-avg` rises sharply; `TimeoutException: Failed to allocate memory` / buffer exhaustion symptoms.
 - **How to confirm fast**
   Check destination produce latency at the same time; validate that `t3` continues but `t4` slows while producer queue time rises.
 - **First actions**
   Fix destination slowness first; increase `buffer.memory` and set `max.block.ms` as mitigation to buy time.

### Row 23 - Record too large - large message rejected by destination
 - **What it is**
   Large records fail to produce due to destination size limits; small records may continue, leading to selective loss.
 - **Why it happens**
   Source allows larger messages than destination (`max.message.bytes` / broker `message.max.bytes` mismatch).
 - **How to detect (metrics/logs)**
   `RecordTooLargeException` in worker logs; spikes in producer error rate during large messages.
 - **How to confirm fast**
   Compare source vs destination topic/broker limits: `message.max.bytes`, `max.message.bytes`, `replica.fetch.max.bytes`.
 - **First actions**
   Align limits across clusters; enable topic config sync where appropriate; validate max message size as a release gate.

### Row 24 - Idempotence disabled - duplicates on retries during broker failover
 - **What it is**
   During retries and broker failovers, duplicates can be written to destination, breaking exactly-once assumptions downstream.
 - **Why it happens**
   `enable.idempotence=false` or conflicting producer overrides (`acks`, `max.in.flight.requests.per.connection`) in worker/connector configs.
 - **How to detect (metrics/logs)**
   Producer retry rate spikes (`record-retry-rate`), and downstream consumers observe duplicates even though Replicator shows RUNNING.
 - **How to confirm fast**
   Inspect effective producer configs from the worker and correlate duplicate windows with broker failovers/retries.
 - **First actions**
   Enforce idempotence and compatible settings; add downstream dedupe/validation checks for critical data sets.

### Row 25 - DNS resolution failure - brokers intermittently unreachable
 - **What it is**
   Producers intermittently cannot resolve broker hostnames; replication becomes flaky and lag spikes.
 - **Why it happens**
   DNS outages, resolver misconfiguration in containers, short TTL with unstable upstream, or split-horizon DNS issues.
 - **How to detect (metrics/logs)**
   `UnknownHostException` bursts in worker logs; intermittent connection failures that look like random network issues.
 - **How to confirm fast**
   Perform DNS lookups from the worker nodes/pods; compare against resolver health and recent DNS changes.
 - **First actions**
   Fix DNS resiliency (redundant resolvers, stable records); consider static endpoints where appropriate; alert on `UnknownHostException`.

### Row 26 - Destination Schema Registry unreachable - all tasks FAILED
 - **What it is**
   Tasks fail immediately because they cannot fetch schemas; replication stops until SR connectivity is restored.
 - **Why it happens**
   Destination SR down, network route broken, TLS/auth failure, or SR DNS issues; new tasks have no schema cache.
 - **How to detect (metrics/logs)**
   Task traces show SR connection refused/timeouts; tasks FAILED; t2/t3/t4 may drop to 0.
 - **How to confirm fast**
   `curl -k https://<SR>:8081/subjects` from the worker network; confirm service endpoints and certificates.
 - **First actions**
   Restore SR first, then restart tasks; add SR health checks and HA.

### Row 27 - Unknown magic byte - non-Avro message in Avro-configured topic
 - **What it is**
   A single bad record blocks replication for a partition; restarts will re-fail until the record is skipped/removed.
 - **Why it happens**
   A non-Avro producer wrote to an Avro topic; the first byte is not `0x00`.
 - **How to detect (metrics/logs)**
   `SerializationException: Unknown magic byte!` in task trace/logs; repeated failures at the same offset.
 - **How to confirm fast**
   Consume the record raw and inspect the first byte; verify producer population for the topic.
 - **First actions**
   Remove/skip the bad record (topic cleanup or offset reset) and block invalid producers via ACLs.

### Row 28 - Schema subject not found - error 40403
 - **What it is**
   Serialization fails because the expected subject is missing; tasks fail for partitions using that schema.
 - **Why it happens**
   Subject deleted in destination SR or never registered.
 - **How to detect (metrics/logs)**
   `RestClientException: Schema not found; error code: 40403` in task trace.
 - **How to confirm fast**
   List subjects on destination SR and verify the expected `<topic>-value`/`<topic>-key` subjects exist.
 - **First actions**
   Re-register schema or implement Schema Linking; protect subjects from deletion.

### Row 29 - Schema ID mismatch - silent data corruption across clusters
 - **What it is**
   Replication succeeds, but consumers on destination read wrong schema for a given ID, silently corrupting meaning.
 - **Why it happens**
   Src and Dest SR assign the same numeric ID to different schema content because they evolved independently.
 - **How to detect (validation)**
   Compare schema content for the same ID on both SRs (`/schemas/ids/<N>`). Replicator metrics look healthy, so only payload validation catches it.
 - **How to confirm fast**
   Pick a schema ID observed in traffic and diff Src vs Dest schema JSON; run a canary consumer to validate decoded payload.
 - **First actions**
   Use Schema Linking or enforce ID alignment; add end-to-end payload validation in DR drills and pre-prod tests.

### Row 30 - t5=0 while t4>0 - silent zero throughput on destination
 - **What it is**
   Producer send succeeds (t4 > 0), but destination topic shows zero ingress (t5 = 0). Replicator appears healthy; destination consumers starve.
 - **Why it happens**
   Wrong topic mapping (`topic.rename.format` mismatch), destination leadership/partition issues, transactions not completing, or writing to a different topic than expected.
 - **How to detect (metrics/logs)**
   t4 continues but destination `MessagesInPerSec` for the expected topic is 0; often no Replicator-side error.
 - **How to confirm fast**
   Validate destination topic name, partitions, and leaders; compare actual written topic metrics vs expected topic metrics.
 - **First actions**
   Always monitor t5 independently; fix destination topic mapping/leaders; add end-to-end message count checks.

### Row 31 - Destination broker crash - offline partitions
 - **What it is**
   Some partitions go offline; produce fails for impacted partitions and lag spikes.
 - **Why it happens**
   Broker crash/OOM/hardware failure; insufficient HA settings increase blast radius.
 - **How to detect (metrics/logs)**
   `OfflinePartitionsCount > 0`; `FailedProduceRequestsPerSec` rises; producer errors/timeouts.
 - **How to confirm fast**
   Identify offline partitions and brokers; check controller events and broker health dashboards.
 - **First actions**
   Restore broker and leadership; ensure RF>=3 and `min.insync.replicas=2` for critical topics.

### Row 32 - Destination disk full - writes blocked
 - **What it is**
   Destination brokers cannot write new segments; production fails or stalls.
 - **Why it happens**
   Disk exhaustion due to retention mis-sizing, unexpected catch-up bursts, or storage failure.
 - **How to detect (metrics/logs)**
   `LogDirectoryOffline`; OS disk usage > 90%; IOExceptions such as "No space left on device".
 - **How to confirm fast**
   Check broker log directory status and filesystem utilization; identify hottest topics and retention configs.
 - **First actions**
   Expand/free disk; tune retention; size capacity for catch-up bursts; add forecast alerts.

### Row 33 - Destination ACL - Replicator cannot produce
 - **What it is**
   Replicator is not authorized to WRITE to destination topic; tasks fail and replication stops.
 - **Why it happens**
   Missing WRITE ACLs, principal mismatch, credential rotation, or incorrect SASL/TLS settings.
 - **How to detect (metrics/logs)**
   `TopicAuthorizationException` in task trace; task state FAILED.
 - **How to confirm fast**
   Validate destination ACLs for the Replicator principal and topic.
 - **First actions**
   Fix ACLs; automate ACL provisioning as part of topic creation/deploy.

### Row 34 - Confluent license expiry - all replication halts
 - **What it is**
   Replicator stops after grace period; all connectors fail around the same time.
 - **Why it happens**
   License not renewed or not correctly applied.
 - **How to detect (metrics/logs)**
   `LicenseExpiredException` in worker logs; widespread task failures across connectors.
 - **How to confirm fast**
   Check Control Center / license status and the `_confluent-command` topic where applicable.
 - **First actions**
   Renew/apply license before expiry; create 90/60/30-day alerts and a renewal runbook.

### Row 35 - SSL/TLS certificate expiry - all connections fail
 - **What it is**
   Worker cannot connect to brokers/SR due to TLS handshake failures; replication stops.
 - **Why it happens**
   Certificate expired, truststore not updated, or rotation done inconsistently.
 - **How to detect (metrics/logs)**
   `SSLHandshakeException` / PKIX validation errors; tasks FAILED.
 - **How to confirm fast**
   Check cert end dates (`openssl x509 -noout -enddate`) and validate trust chain from workers.
 - **First actions**
   Rotate certificates; automate renewal and expiry alerting; test rotation procedure in staging.

## Alert Thresholds Reference

| Metric | Warning | Critical | REDS | Action |
|--------|---------|----------|------|--------|
| Any task `status=FAILED` | 1 task | Multiple tasks | **E** | Immediate: read full `.trace`, identify root cause |
| `records-lag-max` | > 10,000 | > 50,000 | **S, D** | Scale tasks, check source/dest health, compare to retention window |
| `buffer-available-bytes` (producer) | < 20% | < 5% | **S** | Increase `buffer.memory`, fix destination backpressure |
| `UnderReplicatedPartitions` (dest) | > 0 | > 3 | **E** | Fix dest broker immediately |
| `request-latency-avg` (dest produce) | > 300ms | > 1000ms | **D** | Scale destination cluster |
| `HeapMemoryUsage` (Connect worker) | > 75% | > 90% | **S** | Increase `-Xmx`, profile for leaks |
| `produce-throttle-time-avg` | > 50ms | > 200ms | **R, S** | Increase producer quota on destination |
| `record-error-rate` | > 0 | Increasing | **E** | Investigate — any send error is critical |
| `rebalance-rate-per-hour` | > 2 | > 6 | **E, D** | Tune `session.timeout.ms`, check GC |
| t1 `MessagesInPerSec` on source | = 0 for > 5 min | = 0 for > 15 min | **R** | Check upstream producer health |
| SSL cert expiry | 60 days | 30 days | **E** | Renew certificate, update JKS on all workers |
| Confluent license expiry | 90 days | 30 days | **E** | Renew license |
| `source-record-write-rate` vs `source-record-poll-rate` gap | > 10% | > 30% | **R, S** | Check producer buffer, destination health |
| Disk usage on dest brokers | > 80% | > 90% | **S** | Expand disk, tune retention |

---

## Top Silent Failures — Require Purpose-Built Monitoring

> These will **never** raise an obvious alert. Require specific checks to detect.

| # | Failure | Why Silent | How to Detect |
|---|---------|------------|---------------|
| 1 | `tasks.max` < partition count (Row 5) | No error, partitions permanently ignored | `curl /connectors/<n>/tasks` count vs topic partition count |
| 2 | Schema ID mismatch Src SR vs Dest SR (Row 29) | Tasks RUNNING, data delivered — just wrong content | Compare `curl <SR>/schemas/ids/<N>` on both SRs |
| 3 | t5=0 while t4>0 (Row 30) | Producer send succeeds, Replicator shows healthy | Monitor t5 on dest brokers independently from Replicator |
| 4 | Provenance header dropping messages (Row 35) | No exception, no log entry for dropped messages | t1 vs t4 rate gap + header inspection |
| 5 | Source topic zero production (Row 6) | Tasks RUNNING, lag=0, no errors | Dead-man-switch alert on minimum expected t1 rate |
| 6 | Consumer offset translation missing (Row 18) | Only visible during actual DR failover | DR drill with consumer offset validation |
| 7 | Producer quota throttling (Row 20) | No exception — just slower rate, no error | Monitor `produce-throttle-time-avg` specifically |

---

*Document: Axon Operations Engineering*
*Framework: REDS (Rate · Errors · Duration · Saturation)*
*Coverage: 35 failure scenarios across 8 sections*
*Last reviewed: 2026-03*
