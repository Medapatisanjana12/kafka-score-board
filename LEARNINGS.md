
# Kafka Learning and Performance Analysis

## 1. Producer Delivery Semantics Experiment

### Objective
Compare Kafka producer performance using acks=1
and acks=all configurations.

### Test Configuration
- Total messages: 10,000
- Topic: match-events
- Partitions: 5
- Replication factor: 1

### Experiment Results

| Metric | acks=1 | acks=all |
|---|---|---|
| Messages | 10000 | 10000 |
| Execution Time | 1.805 | 1.925|
| Throughput | 5541.08 | 5196.05 |

### Observations

1. acks=1 waits for acknowledgement from the
   partition leader.
2. acks=all waits for acknowledgement from all
   in-sync replicas.
3. acks=all provides stronger acknowledgement
   guarantees but may introduce additional latency.
4. Since this experiment uses replication factor 1,
   it cannot demonstrate the benefits of replication.

### Conclusion

The experiment compares the performance and
acknowledgement behavior of both configurations.
The observed throughput and latency depend on the
broker configuration and system environment.
