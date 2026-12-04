# 4. Kafka over TLS with SASL/SCRAM, and no topic creation

Status: accepted (2026-12-04; platform decisions KF-2, KF-3 and KF-8). Replaces the two parts of [decision 3](0003-orders-placed-consumer.md) named below.

## Context

The cluster's Kafka allows only SCRAM-SHA-512 over TLS, with one user per service and environment. The topic is declared in Git, automatic creation is off and no service may create topics. Until now the consumer connected in plaintext and created `orders.placed` itself when it was missing.

## Decision

- The connection is set by `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD` and `KAFKA_SSL_CA_FILE`, with the names and meaning shared with checkout-service and email-service. Unset is plaintext without authentication, as before. The broker's certificate and host name are always verified.
- A combination that cannot work (unknown protocol or mechanism, SASL without user or password, a CA file that cannot be read) stops the start. A refused password, an untrusted certificate or a missing right is a runtime warning that names the variable or the right to check; the consumer keeps trying and gRPC is unaffected. The password is never printed.
- The topic creation code is removed. The service's user needs `Read` and `Describe` on the topic and `Read` on its group.
- Before the first fetch the consumer asks the broker to describe the topic, with automatic creation forbidden in the request. A fetch from a topic that is not there, or from a broker that refuses the client, can stay silent; this question does not. While the topic is missing the consumer says so once at info, warns every 30th check (about a minute) and asks again every 2 s.

Rejected: client certificates (platform decision KF-2); trusting a certificate without verifying the host name (no switch for that); keeping creation as a fallback (the cluster refuses it, and a service that creates the topic would give it the broker's default partition count instead of the declared 6).

## Consequences

- Whoever runs the broker must create `orders.placed` (with `KAFKA_TOPIC_PREFIX` in front, if set): `KafkaTopic` in the cluster, a setup step in the local stack. Without it orders are still confirmed by checkout's `ConfirmOrder` call, but not from events.
- The password and the CA file are read at start: a rotated password or a new CA needs a restart.
- The checks of the secured connection need a broker with ACLs ([development](../development.md)); the shared pipeline does not run them.
