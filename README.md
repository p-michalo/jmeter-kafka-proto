# jmeter-kafka-proto

A JMeter 5.6.3 plugin (Java 17+, used with Java 22) that reads and writes Kafka topics with **Protobuf**
messages described by a `.desc` file. It supports SASL (SCRAM-SHA-512/256, PLAIN) and TLS (truststore), which is
what Strimzi on OpenShift needs. Messages are shown as **readable JSON**: `google.protobuf.Any` is unpacked with
`@type`, without `type_url` or unprintable bytes.

## Elements

| Element | Kind | What it does |
|---|---|---|
| Kafka Proto Consumer Config | Config Element | Connection and a list of topics. At test start (before the setUp Thread Group) it starts background readers for all topics and keeps the messages in memory. The readers stop at test end, also after Stop. |
| Kafka Proto Wait For Message | Sampler | Waits for a message on a topic alias that matches a condition (see *Match types*). |
| Kafka Proto Last Messages | Sampler | The last N messages of a topic (like `kcat -o-N -cN -e`). Long strings are shortened. Each message can be compared with the JSON in a variable (`==> EQUALS/DIFFERS`). |
| Kafka Proto Producer Config | Config Element | A separate connection (it can use another user) and the topic aliases to write to. |
| Kafka Proto Send Message | Sampler | Topic alias, key, record headers and a JSON body. The JSON is converted to Protobuf and sent to the topic. The response data is the formatted JSON. |

### Topics

The **Topics** field has one line per topic: `alias|topic|type`, for example:

```
txlog|dev.orders.TransactionLog|com.example.events.TransactionLog
```

- Lines starting with `#` are ignored.
- **name** is the config name in the plugin registry (default `default`). A sampler points to it with *Config name*;
  when that field is empty, the sampler uses the only config of its kind.

The readers use a manual `assign`, like kcat: there is no consumer group. They start at the end of the topic, or
at the beginning when that option is set. A message that cannot be decoded is stored as
`{"_decodeError": ..., "_rawBase64": ...}`.

### Match types (Wait For Message)

| Match type | Expression | Expected value |
|---|---|---|
| Any message | - | - (the first message not yet consumed) |
| JSON contains text | text | - |
| Key equals / Key contains | key | - |
| JSON matches regex (find) | regex | - |
| JSONPath (optionally equals value) | JSONPath | empty = the path exists, otherwise the value |
| JSON equals expected | the expected JSON | - (semantic compare; the differences are shown on timeout) |
| Same trace-id (Jaeger/W3C) | JSONPath of the trace field (default `$.traceId`) | the trace-id |

More options:
- **Consume the message:** later samplers skip a message that was already matched.
- **Extract part** (e.g. `$.payload`): the sampler returns only that part and logs the rest (INFO).
- **Store result in variable `<var>`:** sets `<var>` = `{"key": ..., "message": {...}}`, plus `<var>_key`,
  `<var>_full` (the whole message) and `<var>_headers` (the record headers as JSON).

Last Messages sets the variables `last_count` and `last_1`..`last_N` (1 = the newest), plus `last_N_equals` when a
compare variable is set.

### What the samplers show

The request (*sampler data*) of every sampler starts with a block that names the topic:

```
== SEND TO =======================================
Topic : dev.orders.TransactionLog
Alias : txlog
Type  : com.example.events.TransactionLog
Kafka : default (broker:443)
==================================================
```

Below the block come the details: key, headers and message for a send, or match, expression, expected value and
timeout for a wait. When the alias or config cannot be resolved, the block says why (`Topic : ? (not resolved: ...)`).
Received record headers are listed in the response.

## Trace context (Jaeger / OpenTelemetry)

A Kafka bridge with a tracing interceptor creates a new span for each message it forwards. The trace-id stays the
same, but the span-id changes, so the `traceId` field of the outgoing message differs from the one that was sent.
To follow a message through such a bridge:

1. Send a valid context, either in the body field or in a record header (`uber-trace-id` or `traceparent`).
2. Wait with the match type **Same trace-id**. It compares only the trace-id part of the field (or of the
   `uber-trace-id`/`traceparent` headers).

`com.kafkaproto.jmeter.common.TraceContext` (usable from Groovy):

| Method | Result |
|---|---|
| `newTraceId()` / `newSpanId()` | 32 / 16 hex characters |
| `uber(trace, span)` | `trace:span:0:1` (Jaeger `uber-trace-id`) |
| `traceparent(trace, span)` | `00-trace-span-01` (W3C) |
| `traceIdOf(value)` | the trace-id of a Jaeger or W3C value, padded to 32 characters and in lower case |
| `spanIdOf`, `parentSpanIdOf`, `isContext`, `describe` | the other parts of a context |

Record headers are set in Send Message, one `name: value` per line. `#` starts a comment, and a header with an
empty value is not sent.

## Paths

The descriptor file, the truststore file and the secrets file can be absolute or **relative to the folder of the
`.jmx`**, whatever folder JMeter was started from. Both `/` and `\` work. From Groovy:
`com.kafkaproto.jmeter.common.ScriptPaths.resolve("messages")` returns the absolute path, and `file(...)` returns
a `File`.

## Passwords and secrets

- **In a JMeter property:** put `${__P(kafka.pass)}` in a field and set `kafka.pass=...` in `user.properties` or
  pass `-Jkafka.pass=...`. Avoid commas in `__P(name,default)`; in `user.properties` they are safe. A password typed
  into the `.jmx` is stored there in plain text.
- **In a properties file kept outside the plan:** set the variable `SECRETS_FILE` in the Test Plan variables, then
  use `${__groovy(com.kafkaproto.jmeter.common.Secrets.get('kafka.app1.sitea.pass'))}`. The lookup order is the file,
  then a JMeter property with the same key, then an empty string. To fall back to a second key:
  `Secrets.get('a') ?: Secrets.get('b')`. Do not use a comma, because it splits the `__groovy` arguments.

The plugin never logs secret values. Error messages list key names only.

## TLS checks

Before the first connection, the plugin opens the truststore and logs the certificates it trusts. A missing file,
a wrong password or an empty store fails at once with the real reason. When a TLS handshake fails (PKIX), the
error says which truststore did not trust which bootstrap. If the truststore field is empty, the error also names
the secrets file and the keys that had no value.

To build a truststore from the server certificate chain:

```
keytool -printcert -sslserver host:443 -rfc
```

Then import each certificate with `keytool -importcert`. On Strimzi, the cluster CA is in the secret
`<cluster>-cluster-ca-cert`.

## Required libraries (in `JMETER_HOME/lib`, not bundled)

The plugin jar contains no libraries. `lib` must have:

- `kafka-clients-3.9.0.jar` (and `lz4-java`, `snappy-java`, `zstd-jni` if the topics are compressed)
- `protobuf-java-4.35.1.jar` and `protobuf-java-util-4.35.1.jar`. Keep only **one** protobuf version: an old
  3.x jar next to them causes `NioByteString overrides final method`.
- `gson-2.11.0.jar`
- `json-path-2.8.0.jar` (and `json-smart`, `accessors-smart`, `asm`, which come with JMeter)
- `guava` (needed by protobuf-java-util); `slf4j-api` comes with JMeter

Remove old Kafka plugins (`kafkameter`, `di-kafkameter`, `kafka_2.8.2_0.8.0`, `scala-library`): their classes
conflict with these.

## Install

```
mvn package
copy target\jmeter-kafka-proto-1.1.1.jar %JMETER_HOME%\lib\ext\
```

You can also download the jar from the GitHub release. Remove any older `jmeter-kafka-proto-*.jar` from `lib\ext`
(two copies conflict), then restart JMeter. The elements are under *Add > Config Element* and *Add > Sampler*.

## Use from scripts (JSR223 / Groovy)

```groovy
import com.kafkaproto.jmeter.common.KafkaProtoRegistry
import com.kafkaproto.jmeter.consumer.MessageMatchers

def store = KafkaProtoRegistry.consumer("default").store("txlog")          // MessageStore
def res = store.await(MessageMatchers.create("Key equals", "abc", ""), 30000, true, { false })
log.info(res.found()?.json())

KafkaProtoRegistry.producer("default").send("cmd", "key", '{"id":"1"}', ["uber-trace-id": "..."], 30000)
```

## Tests

`mvn test` runs 51 tests:
- JSON <-> Protobuf with `Any`;
- the message store and matchers, including trace-id;
- SASL/TLS properties, truststore checks and secrets;
- paths relative to the `.jmx`;
- the reader on `MockConsumer` and the producer on `MockProducer`;
- a GUI round trip;
- the real JMeter engine: `${VAR}` from User Defined Variables and `${__P(...)}` are already resolved in
  `testStarted`.

The plugin has also been used against Strimzi clusters through a Kafka bridge.

## Changes

- **1.1.1**
  - the Kafka client logs (`org.apache.kafka`) are set to `WARN` when the first client of a test is created, so
    jmeter.log has no ConsumerConfig / ProducerConfig dump per topic. JMeter property `kafkaproto.kafkaClientLogLevel`:
    another level, or `keep`;
  - one line per topic when a reader connects and when it disconnects (with the number of messages received);
  - every message read is logged at once (logger `com.kafkaproto.jmeter.received`, INFO): alias, topic,
    partition/offset, key, traceId and the JSON cut to `kafkaproto.log.receivedChars` (default 1000; 0 = none, -1 = all).
    A message longer than `kafkaproto.log.largeMessageLimit` (default 524288 = 0.5 MB) is always cut to
    `kafkaproto.log.largeMessageChars` (default 500).
- **1.1.0**
  - trace-id matching (Jaeger/W3C) and record headers, both sent and received;
  - a `SEND TO` / `RECEIVE FROM` topic block in the sampler request;
  - the Last Messages sampler;
  - the `Secrets` lookup;
  - paths relative to the `.jmx`;
  - truststore checks and PKIX hints.
- **1.0.0**
  - consumer and producer configs;
  - the Wait and Send samplers;
  - JSON extract;
  - a fail-fast SASL check.
