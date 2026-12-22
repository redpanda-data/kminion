# Redpanda Minion (KMinion) - Prometheus Exporter via Kafka API

[Redpanda](https://www.redpanda.com) Minion is a feature-rich and flexible Prometheus Exporter to monitor your Redpanda or Kafka cluster. 
All valuable information that are accessible via the Kafka protocol are supposed to be accessible using
KMinion.

## 🚀 Features

- **Kafka versions:** Supports all Kafka versions v0.11+
- **Supported SASL mechanisms:** plain, scram-sha-256/512, gssapi/kerberos, oauthbearer, aws-msk-iam
- **TLS support:** TLS is supported, regardless whether you need mTLS, a custom CA, encrypted keys or just the trusted
  root certs
- **Consumer Group Lags:** Number of messages a consumer group is lagging behind the latest offset. Group offsets are
  read either via the Admin API (default) or by consuming the `__consumer_offsets` topic, which additionally exports
  the number of offset commits per group. To find the partition whose lag grows, see
  [/docs/consumer-lag-growth.md](/docs/consumer-lag-growth.md)
- **Log dir sizes:** Metric for log dir sizes either grouped by broker or by topic
- **Broker info:** Metric for each broker with its address, broker id, controller and rack id
- **Configurable granularity:** Export metrics (e.g. consumer group lags) either per partition or per topic. Helps to reduce the number of exported metric series.
- **End to End Monitoring:** Sends messages to its own topic and consumes them, measuring a messages real-world "roundtrip" latency. Also provides ack-latency and offset-commit-latency. [More Info](/docs/end-to-end.md)
- **Connection health check:** Optionally opens a fresh connection to every broker periodically, to detect a broker
  that has silently stopped accepting new Kafka connections
- **Configurable targets:** You can configure what topics or groups you'd like to export using regex expressions
- **Multiple config parsers:** It's possible to configure KMinion using YAML, Environment variables or a mix of both

You can find a list of all exported metrics here: [/docs/metrics.md](/docs/metrics.md)

## Getting started

### 🐳 Docker image

All images will be built on each push to master or for every new release. You can find an overview of all available tags
in our [DockerHub repository](https://hub.docker.com/r/redpandadata/kminion/tags). Release images are also published to
[Amazon ECR Public](https://gallery.ecr.aws/l9j0i2e0/kminion).

```shell
docker pull redpandadata/kminion:latest
```

### 📦 Binaries

Prebuilt binaries for Linux, macOS and Windows (amd64 and arm64) are attached to every
[GitHub release](https://github.com/redpanda-data/kminion/releases).

To build KMinion from source you need the Go version declared in [go.mod](/go.mod) or newer:

```shell
go build -o kminion .
```

### ☸ Helm chart

A Helm chart will be maintained as part of Redpanda's [helm-charts](https://github.com/redpanda-data/helm-charts/tree/main/charts/kminion) repository.

### 🔧 Configuration

All options in KMinion can be configured via YAML or environment variables. Configuring some options via YAML and some
via environment variables is also possible. Environment variables take precedence in this case. You can find the
reference config with additional documentation in [/docs/reference-config.yaml](/docs/reference-config.yaml).

If you want to use a YAML config file, specify the path to the config file by setting the env variable
`CONFIG_FILEPATH`.

### 🌐 HTTP endpoints

KMinion listens on port 8080 by default (`exporter.port`) and serves:

- `/metrics`: the Prometheus metrics
- `/ready`: with `minion.consumerGroups.scrapeMode: offsetsTopic`, returns 503 until KMinion has caught up with the
  `__consumer_offsets` topic, and 200 after that. In the default `adminApi` mode it always returns 200. It does not check
  the connection to Kafka

#### 🔒 TLS

To serve the HTTP endpoints over TLS, set `exporter.webConfigFilepath` (env `EXPORTER_WEBCONFIGFILEPATH`) to the path
of a [Prometheus web config file](https://prometheus.io/docs/prometheus/latest/configuration/https/):

```yaml
tls_server_config:
  cert_file: /etc/kminion/tls/tls.crt
  key_file: /etc/kminion/tls/tls.key
```

KMinion uses [exporter-toolkit](https://github.com/prometheus/exporter-toolkit) for this, the same as Prometheus and
the official exporters. Upstream marks the file format as experimental. KMinion pins the toolkit version, and the
release notes say if an upgrade changes the format.

- KMinion checks the file at startup. A wrong file stops KMinion.
- KMinion reads the file again on each request and on each new TLS connection. A new certificate applies to new
  connections without a restart. To turn TLS on or off, or to change `http2`, restart KMinion.
- Replace the files atomically: write a new file, then rename it. A malformed web config file makes requests fail
  with 500 and new TLS connections fail until the file is valid again.
- In Kubernetes, mount the Secret as a directory. A Secret mounted with `subPath` does not get updates, so a rotated
  certificate does not reach KMinion.
- Relative paths in the file resolve against the directory of the web config file.
- With TLS, HTTP/2 is on. Set `http_server_config.http2: false` to use only HTTP/1.1.
- For Kubernetes probes, set `scheme: HTTPS`. The kubelet does not verify the certificate.

The same file format also has authentication settings (`client_auth_type`, `basic_auth_users`). They also apply to
`/ready`, so Kubernetes probes fail when they are set.

### 📊 Grafana Dashboards

There are three separate Grafana dashboards that can be used as inspiration in order to create your own dashboards. Please take note that these dashboards might not immediately work for you due to different labeling in your Prometheus config. They may also not cover newer metrics, such as the connection health check metrics.

Cluster Dashboard: https://grafana.com/grafana/dashboards/14012

Consumer Group Dashboard: https://grafana.com/grafana/dashboards/14014

Topic Dashboard: https://grafana.com/grafana/dashboards/14013

<p float="left">
  <img src="/docs/screenshots/kminion-cluster.png" width="250" />
  <img src="/docs/screenshots/kminion-groups.png" width="250" /> 
  <img src="/docs/screenshots/kminion-topics.png" width="250" />
</p>

### ⚡ Testing locally

This repo contains a docker-compose file that you can run on your machine. It will spin up a single-node Redpanda cluster
and starts KMinion on port 8080 which is exposed to your host machine:

```shell
# 1. Clone this repo
# 2. Browse to the repo's root directory and run:
docker compose up
```

## External Contributions

Submit external source code contributions as [GitHub issues](https://github.com/redpanda-data/kminion/issues). Each issue must define:

- The problem and its impact.
- Steps to reproduce, if applicable.
- The proposed solution and its technical rationale.
- Acceptance criteria and expected behavior.
- A link to a reference implementation, if available.

AI has made code generation easier. However, the increase in security attacks and spam has led us to temporarily suspend external pull requests. Our engineering teams and coding agents will work from GitHub issues.

Redpanda powers some of the world's most critical systems across government, transportation, payments, and logistics. We must maintain high standards of code quality, correctness, and security.

We intend to resume external pull requests when we can safely accept and verify contributions at scale.

## Chat with us

We use Slack to communicate. If you are looking for more interactive discussions or support, you are invited to join
our Slack server: https://redpanda.com/slack

## License

KMinion is distributed under the [MIT License](/LICENSE).
