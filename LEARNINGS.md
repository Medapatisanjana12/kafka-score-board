##### Kafka Learning and Performance Analysis

##### 1\. Producer Delivery Semantics Experiment

###### Objective

Compare Kafka producer performance using acks=1
and acks=all configurations.

###### Test Configuration

* Total messages: 10,000
* Topic: match-events
* Partitions: 5
* Replication factor: 1

###### Experiment Results

|Metric|acks=1|acks=all|
|-|-|-|
|Messages|10000|10000|
|Execution Time|1.805|1.925|
|Throughput|5541.08|5196.05|

###### Observations

1. acks=1 waits for acknowledgement from the
partition leader.
2. acks=all waits for acknowledgement from all
in-sync replicas.
3. acks=all provides stronger acknowledgement
guarantees but may introduce additional latency.
4. Since this experiment uses replication factor 1,
it cannot demonstrate the benefits of replication.

###### Conclusion

The experiment compares the performance and
acknowledgement behavior of both configurations.
The observed throughput and latency depend on the
broker configuration and system environment.



\## 2. Kafka Consumer Scaling Experiment



\### Objective

Understand how Kafka distributes partitions across

multiple consumer instances in a consumer group.



\### Configuration

\- Consumer Group: scoreboard-service

\- Match Events Partitions: 5

\- Match Alerts Partitions: 1

\- Total subscribed partitions: 6



\### Experiments



| Consumers | Observed Assignments |

|---|---|

| 1 | Record actual output |

| 2 | Record actual output |

| 3 | Record actual output |

| 4 | Record actual output |

| 5 | Record actual output |

| 6 | Record actual output |



\### Observations



1\. Kafka distributes partitions among consumers

&#x20;  belonging to the same consumer group.

2\. A partition is assigned to only one consumer

&#x20;  within a consumer group at a time.

3\. Adding consumers can improve parallel processing

&#x20;  when additional partitions are available.

4\. Consumers without assigned partitions remain idle.

5\. The maximum number of active consumers is limited

&#x20;  by the total number of subscribed partitions.



\### Conclusion



Consumer scaling demonstrates Kafka's horizontal

scalability and partition-based workload distribution.



