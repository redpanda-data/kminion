# Changelog

All notable changes to KMinion are in this file. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and KMinion uses
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Unreleased

### Added
- CHANGELOG.md lists the changes of each release, and the GitHub release notes come from it ([#406](https://github.com/redpanda-data/kminion/pull/406))

### Changed
- Bump the AWS SDK to v1.50.0, which changes how the AWS_MSK_IAM mechanism refreshes credentials for an assumed role ([#407](https://github.com/redpanda-data/kminion/pull/407))

## [v2.7.0](https://github.com/redpanda-data/kminion/releases/tag/v2.7.0) - 2026-12-17
### Changes
- build(deps): bump go.uber.org/zap from 1.27.1 to 1.28.0 ([#399](https://github.com/redpanda-data/kminion/pull/399))
- build(deps): bump github.com/prometheus/client_golang from 1.23.2 to 1.25.0 ([#400](https://github.com/redpanda-data/kminion/pull/400))
- build(deps): bump the aws group with 4 updates ([#398](https://github.com/redpanda-data/kminion/pull/398))
- build: bump Redpanda image of the local test setup to v26.3.2 ([#403](https://github.com/redpanda-data/kminion/pull/403))
- build: add CODEOWNERS to request reviews from the maintainers ([#405](https://github.com/redpanda-data/kminion/pull/405))
- fix(config): let env vars override camelCase keys from the YAML file ([#404](https://github.com/redpanda-data/kminion/pull/404))
- feat: export the member that is assigned to each consumer group partition ([#402](https://github.com/redpanda-data/kminion/pull/402))
- feat: export committed offset per consumer group partition ([#401](https://github.com/redpanda-data/kminion/pull/401))

## [v2.6.3](https://github.com/redpanda-data/kminion/releases/tag/v2.6.3) - 2026-12-09
### Changes
- fix(e2e): bump franz-go to v1.22.4 and recover after the e2e topic is created again ([#397](https://github.com/redpanda-data/kminion/pull/397))

## [v2.6.2](https://github.com/redpanda-data/kminion/releases/tag/v2.6.2) - 2026-12-09
### Changes
- build: run go vet and go test on pull requests ([#387](https://github.com/redpanda-data/kminion/pull/387))
- build: check for Go module updates weekly ([#386](https://github.com/redpanda-data/kminion/pull/386))
- docs: ask external contributors to file issues ([#393](https://github.com/redpanda-data/kminion/pull/393))
- build(deps): bump golang.org/x/sync from 0.19.0 to 0.25.0 ([#392](https://github.com/redpanda-data/kminion/pull/392))
- build(deps): bump go.uber.org/atomic from 1.11.0 to 1.12.0 ([#391](https://github.com/redpanda-data/kminion/pull/391))
- build(deps): bump github.com/stretchr/testify from 1.11.1 to 1.12.1 ([#390](https://github.com/redpanda-data/kminion/pull/390))
- build(deps): bump the aws group with 4 updates ([#388](https://github.com/redpanda-data/kminion/pull/388))
- docs: use agreed external contributions wording ([#394](https://github.com/redpanda-data/kminion/pull/394))
- build: bump Go 1.26.11 to 1.26.12 ([#395](https://github.com/redpanda-data/kminion/pull/395))

## [v2.6.1](https://github.com/redpanda-data/kminion/releases/tag/v2.6.1) - 2026-11-13
### Changes
- fix(kafka): warn when SASL PLAIN or OAUTHBEARER is used without TLS ([#383](https://github.com/redpanda-data/kminion/pull/383))
- fix: limit the number of parallel /metrics requests ([#384](https://github.com/redpanda-data/kminion/pull/384))

### Behavior changes

- **Parallel scrapes (#384):** `/metrics` now allows 3 parallel requests. A further request gets `503 Service Unavailable` at once. Every scrape sends requests to all brokers, so this limits the load on the Kafka cluster. An HA Prometheus pair and one more client still fit in the limit.
- **HTTP timeouts (#384):** The `/metrics` handler now stops after 70 seconds (the 60-second collect timeout plus 10 seconds). The HTTP server closes a connection 90 seconds after the request if the client does not read the response, and closes idle keep-alive connections after 2 minutes.
- **SASL without TLS (#383):** KMinion now logs a warning at startup when SASL `PLAIN` or `OAUTHBEARER` is used without `kafka.tls.enabled`, because the credentials go over the network in plain text. KMinion still starts.

## [v2.6.0](https://github.com/redpanda-data/kminion/releases/tag/v2.6.0) - 2026-11-12
### Changes
- fix(config): ignore the env vars of Kubernetes service links ([#382](https://github.com/redpanda-data/kminion/pull/382))
- feat: support AWS MSK IAM authentication (AWS_MSK_IAM SASL mechanism) ([#345](https://github.com/redpanda-data/kminion/pull/345))

### Behavior changes

- **Kubernetes service links (#382):** KMinion now ignores the env vars that Kubernetes injects for every Service in the namespace, such as `EXPORTER_SERVICE_HOST` or `EXPORTER_PORT=tcp://10.0.0.1:8080`. Before, a Service with a name such as `exporter` could stop KMinion at startup. A real config value such as `EXPORTER_PORT=9000` still sets `exporter.port`.

## [v2.5.1](https://github.com/redpanda-data/kminion/releases/tag/v2.5.1) - 2026-11-11
### Changes
- build(deps): bump golang.org/x/crypto to v0.58.0 and golang.org/x/net to v0.62.0 ([#377](https://github.com/redpanda-data/kminion/pull/377))
- build: rename the Go module to github.com/redpanda-data/kminion/v2 ([#378](https://github.com/redpanda-data/kminion/pull/378))
- build: run the container as a numeric user ([#380](https://github.com/redpanda-data/kminion/pull/380))
- build: bump Go 1.26.10 to 1.26.11 ([#381](https://github.com/redpanda-data/kminion/pull/381))

### Behavior changes

- **Security (#381):** KMinion is built with Go 1.26.11, which fixes CVE-2026-97054 in `net/http`.
- **Image user (#380):** The image now runs as the numeric user `100:101`. The UID and GID do not change. Kubernetes can now check `runAsNonRoot` without a `runAsUser`.
- **Go module path (#378):** The module is now `github.com/redpanda-data/kminion/v2`. If you import or `go install` KMinion, use the new path.

## [v2.5.0](https://github.com/redpanda-data/kminion/releases/tag/v2.5.0) - 2026-11-05
### Changes
- fix(minion): report redpanda as the cluster version of a Redpanda cluster ([#371](https://github.com/redpanda-data/kminion/pull/371))
- build: generate release notes from pull requests ([#372](https://github.com/redpanda-data/kminion/pull/372))
- docs: refresh the README ([#370](https://github.com/redpanda-data/kminion/pull/370))
- fix: describe consumer groups using the consumer rebalance protocol (KIP-848) ([#352](https://github.com/redpanda-data/kminion/pull/352))
- fix(kafka): warn on a plain-HTTP OAuth token endpoint and time out the token request ([#374](https://github.com/redpanda-data/kminion/pull/374))
- fix(e2e): fix startup hang, config panics, a data race and log flooding ([#376](https://github.com/redpanda-data/kminion/pull/376))
- feat(kafka): support PKCS#8 encrypted TLS keys and warn on legacy PEM encryption ([#375](https://github.com/redpanda-data/kminion/pull/375))
- fix: report failed consumer group describe requests ([#373](https://github.com/redpanda-data/kminion/pull/373))

### Behavior changes

- **KIP-848 consumer groups (#352):** On Kafka 4.x, groups that use the consumer rebalance protocol now appear in the consumer group metrics. You can see new series for these groups.
- **`exporter_up` (#373):** If a group coordinator fails to respond, or an allowed group returns a Kafka error, the scrape is now reported as failed (`exporter_up` is 0). A group that was deleted during the scrape does not fail it.
- **Redpanda cluster version (#371):** For a Redpanda cluster, the `cluster_version` label of `kminion_kafka_cluster_info` is now `redpanda`. Before, it showed a wrong Kafka version guess. Update dashboards or alerts that filter on the old value.
- **Legacy encrypted TLS keys (#375):** A TLS key with legacy PEM encryption now logs a warning. PKCS#8 encrypted keys are now supported.
- **OAuth token endpoint (#374):** An `http://` token endpoint now logs a warning at startup, and kminion still accepts it. The token request now times out after 10 seconds.
- **End-to-end config (#376):** A negative `probeInterval` or `topicManagement.reconciliationInterval` now gives a config error at startup. Before, kminion panicked.

## [v2.4.2](https://github.com/redpanda-data/kminion/releases/tag/v2.4.2) - 2026-11-02
### Changes
- fix: skip topic metadata when topic collection is disabled ([#363](https://github.com/redpanda-data/kminion/pull/363))
- fix: report failed consumer group offset fetches in lag collection ([#366](https://github.com/redpanda-data/kminion/pull/366))
- fix: stop the init connection retry on shutdown ([#369](https://github.com/redpanda-data/kminion/pull/369))

## [v2.4.1](https://github.com/redpanda-data/kminion/releases/tag/v2.4.1) - 2026-10-30
### Changes
- Report the admin API error when collecting group lags ([#349](https://github.com/redpanda-data/kminion/pull/349))
- helm: remove the deprecated chart source ([#367](https://github.com/redpanda-data/kminion/pull/367))
- security: disable MPTCP for listeners by default (CVE-2026-98432) ([#362](https://github.com/redpanda-data/kminion/pull/362))
- build(deps): bump franz-go to v1.21.7 ([#368](https://github.com/redpanda-data/kminion/pull/368))
- fix: handle invalid UTF-8 in group labels and commas in env values ([#365](https://github.com/redpanda-data/kminion/pull/365))
- docs: add retryInitConnection to the reference config ([#364](https://github.com/redpanda-data/kminion/pull/364))

## [v2.4.0](https://github.com/redpanda-data/kminion/releases/tag/v2.4.0) - 2026-10-30
### Changes
- Upgrade Go to 1.26.10 for eMudhra CA compromise (CVE-2026-111943) ([#358](https://github.com/redpanda-data/kminion/pull/358))
- Make kafka maxConcurrentFetches configurable ([#353](https://github.com/redpanda-data/kminion/pull/353))

## [v2.3.9](https://github.com/redpanda-data/kminion/releases/tag/v2.3.9) - 2026-10-29
### Changes
- build(deps): bump klauspost/compress to v1.20.3

## [v2.3.8](https://github.com/redpanda-data/kminion/releases/tag/v2.3.8) - 2026-10-22
### Changes
- build: bump Go to 1.26.10

## [v2.3.7](https://github.com/redpanda-data/kminion/releases/tag/v2.3.7) - 2026-10-19
### Changes
- build: bump Go to 1.26.9

## [v2.3.6](https://github.com/redpanda-data/kminion/releases/tag/v2.3.6) - 2026-09-17
### Changes
- chore: ignore .worktrees directory
- feat(kafka): add opt-in connectionHealthCheck config
- feat(kafka): add per-broker connection probe loop
- feat: wire the connection health check into Service and main
- fix: address final review findings on connection probe
- Revert .gitignore change
- fix: address PR review feedback on connection probe
- refactor: move ConnectionHealthCheckConfig into the minion package
- style: trim doc comments to 2 sentences

## [v2.3.5](https://github.com/redpanda-data/kminion/releases/tag/v2.3.5) - 2026-08-17
### Changes
- security: bump Go toolchain to 1.26.6 (stdlib CVEs)

## [v2.3.4](https://github.com/redpanda-data/kminion/releases/tag/v2.3.4) - 2026-08-04
### Changes
- build(deps): bump klauspost/compress to v1.18.7

## [v2.3.3](https://github.com/redpanda-data/kminion/releases/tag/v2.3.3) - 2026-07-10
### Changes
- security: bump Go toolchain to 1.26.5 (CVE-2026-39822)

## [v2.3.2](https://github.com/redpanda-data/kminion/releases/tag/v2.3.2) - 2026-06-05
### Changes
- Bump Go toolchain to 1.26.3 to address Snyk findings
- security: bump golang.org/x/net to v0.55.0 (CVE-2026-39821)

## [v2.3.1](https://github.com/redpanda-data/kminion/releases/tag/v2.3.1) - 2026-04-28
### Changes
- chore(ci): upgrade GHA actions to Node.js 24-compatible versions
- Bump Go to 1.26 in Dockerfile and go.mod
- security: upgrade Alpine packages in builder stage to patch OpenSSL CVEs

## [v2.3.0](https://github.com/redpanda-data/kminion/releases/tag/v2.3.0) - 2026-03-11
### Changes
- fix(goreleaser): set GORELEASER_CURRENT_TAG to prevent wrong tag selection

## [v2.2.17](https://github.com/redpanda-data/kminion/releases/tag/v2.2.17) - 2026-02-25
### Changes
- Add a config to disable the partition balancing
- fix: use actual leaders in Phase 3 when rebalancePartitions is disabled

## [v2.2.16](https://github.com/redpanda-data/kminion/releases/tag/v2.2.16) - 2026-02-17
### Changes
- chore: update franz-go dependencies to adjust to changed consumer offset records in Kafka 4.1.0
- Remove MaxVersions option from NewKgoConfig and rely on automatically negotiate the highest supported version with the brokers
- fix: respect topicManagement.enabled for validation and alteration
- feat: minimize reassignments when actual leaders diverge from preferred
- fix: low watermark with admin api
- chore: update Go to 1.25 and all dependencies

## [v2.2.15](https://github.com/redpanda-data/kminion/releases/tag/v2.2.15) - 2026-01-19
### Changes
- chore: update franz-go dependencies to adjust to changed consumer offset records in Kafka 4.1.0
- Remove MaxVersions option from NewKgoConfig and rely on automatically negotiate the highest supported version with the brokers
- fix: respect topicManagement.enabled for validation and alteration
- feat: minimize reassignments when actual leaders diverge from preferred
- fix: low watermark with admin api
- chore: update Go to 1.25 and all dependencies

## [v2.2.14](https://github.com/redpanda-data/kminion/releases/tag/v2.2.14) - 2025-08-27
### Changes
- Check for nil krbClient with gssapi
- Return typedError instead of err ([#309](https://github.com/redpanda-data/kminion/pull/309))
- Fix EndToEndTopicConfig validation error ([#308](https://github.com/redpanda-data/kminion/pull/308))
- Update vulnerable golang.org/x dependencies ([#311](https://github.com/redpanda-data/kminion/pull/311))

## [v2.2.13](https://github.com/redpanda-data/kminion/releases/tag/v2.2.13) - 2025-05-05
### Changes
- gha: add ECR as registry to push images to
- gha: only push to ECR on git tags
- fix: incorrect error usage and typo ([#293](https://github.com/redpanda-data/kminion/pull/293))
- fix typed error check ([#295](https://github.com/redpanda-data/kminion/pull/295))
- gha: update buildkit to v0.21

## [v2.2.12](https://github.com/redpanda-data/kminion/releases/tag/v2.2.12) - 2025-03-13
### Changes
- gha: add permissions to release
- run `go mod tidy`

## [v2.2.10](https://github.com/redpanda-data/kminion/releases/tag/v2.2.10) - 2024-08-30
### Changes
- goreleaser - replace deprecated --rm-dist flag with --clean

## [v2.2.8](https://github.com/redpanda-data/kminion/releases/tag/v2.2.8) - 2024-04-05
### Changes
- update franz-go to latest version
- update go v1.22
- make init phase more robust if cluster is offline
- lower log level for expired/lost messages
- use TryProduce instead of blocking Produce if buffer is full
- fix disabling consumergroup or topic collection

## [v2.2.7](https://github.com/redpanda-data/kminion/releases/tag/v2.2.7) - 2024-03-04
### Changes
- Update image tag in Readme
- Add support for SASL/OAUTHBEARER ([#230](https://github.com/redpanda-data/kminion/pull/230))
- update docker pull image with latest
- removes snyk cli scan - this project will now use scm integration ([#241](https://github.com/redpanda-data/kminion/pull/241))
- chore: remove kics workflow ([#242](https://github.com/redpanda-data/kminion/pull/242))
- updating golang and various libs to fix security vulns ([#249](https://github.com/redpanda-data/kminion/pull/249))

## [v2.2.6](https://github.com/redpanda-data/kminion/releases/tag/v2.2.6) - 2023-11-08
### Changes
- helm: Package chart v0.11.3
- build: fix .gitignore to not ignore kminion helm chart
- Update README.md
- Make kminion helm chart compatible with K8s >= 1.25
- chore: release chart v0.12.0
- helm: allowPrivilegeEscalation=false
- Bump appVersion
- Revert "Bump appVersion"
- Use latest tag at time of writing in README

## [v2.2.5](https://github.com/redpanda-data/kminion/releases/tag/v2.2.5) - 2023-06-14
### Changes
- build: use the same alpine OS version in Dockerfile
- build: run OS pkg update on image build

## [v2.2.4](https://github.com/redpanda-data/kminion/releases/tag/v2.2.4) - 2023-05-11
### Changes
- Update all dependencies ([#194](https://github.com/redpanda-data/kminion/pull/194))
- fix: support ingress for clusters >= 1.22 ([#195](https://github.com/redpanda-data/kminion/pull/195))
- Release new chart version ([#197](https://github.com/redpanda-data/kminion/pull/197))
- fix: set apiVersion for PodDisruptionBudget depending on capabilities ([#198](https://github.com/redpanda-data/kminion/pull/198))
- publish kminion-0.11.1
- Add user to docker image to avoid running as root
- Update default docker repository ([#201](https://github.com/redpanda-data/kminion/pull/201))
- helm: Package chart v0.11.2 ([#204](https://github.com/redpanda-data/kminion/pull/204))
- build: update docker repo in release notes
- build: update go version to v1.20
- build: disable CGO when building
- chore: update dependencies

## [v2.2.3](https://github.com/redpanda-data/kminion/releases/tag/v2.2.3) - 2023-03-29
### Changes
- Add graceful shutdown to HTTP server
- update franz-go to v1.10.4
- Simplify signal handling logic
- add extraPorts for extraContainers
- adds snyk scanning
- adds cron for snyk scans ([#184](https://github.com/redpanda-data/kminion/pull/184))
- build: also push docker image to redpandadata ([#186](https://github.com/redpanda-data/kminion/pull/186))
- updates kics ([#192](https://github.com/redpanda-data/kminion/pull/192))
- fix: unmarshal ca, privateKey, cert as string instead of byte slice ([#193](https://github.com/redpanda-data/kminion/pull/193))

## [v2.2.2](https://github.com/redpanda-data/kminion/releases/tag/v2.2.2) - 2023-03-29
### Changes
- Add graceful shutdown to HTTP server
- update franz-go to v1.10.4
- Simplify signal handling logic
- add extraPorts for extraContainers
- adds snyk scanning
- adds cron for snyk scans ([#184](https://github.com/redpanda-data/kminion/pull/184))
- build: also push docker image to redpandadata ([#186](https://github.com/redpanda-data/kminion/pull/186))
- updates kics ([#192](https://github.com/redpanda-data/kminion/pull/192))
- fix: unmarshal ca, privateKey, cert as string instead of byte slice ([#193](https://github.com/redpanda-data/kminion/pull/193))

## [v2.2.1](https://github.com/redpanda-data/kminion/releases/tag/v2.2.1) - 2022-11-24
### Changes
- Update Helm chart with v2.2.0 image tag
- Fix the prom annotations sample (are not labels)
- Fix the prom annotations sample (are not labels)
- Revert "Fix the prom annotations sample (are not labels)"
- Upgrade franz-go to v1.4.1
- Increase membersWithEmptyAssignment when MemberAssignment is empty
- config: add possibility to specify tls as bytes
- Update CodeQL to latest versions
- Update Docker base image to Go v1.18
- do not use logger.Fatal when testing connection
- Use build flags for version and meta information instead of env variables
- Use single GH actions workflow to build Docker image and update used actions to the latest versions
- Update GoReleaser config and build for multi arch binaries
- Use docker registry vectorized
- do not log as info from testConnection func
- Run GoReleaser only on new tags
- Create binaries on release for arm64 and amd64
- Update all dependencies and require Go 1.18
- Add multi-platform docker builds
- Install qemu action for multi-platform builds
- Remove logging on info level from kafka service
- remove unused import
- Replace Discord link with Slack link
- Add support to set Deployment annotations
- feat: allow retry on init failure
- Add support for more features in helm chart
- Bump helm chart release version
- Fix emptyDir volume
- Add support for any extra volume type not just emptyDir
- Update example values.yaml
- Add deployment labels
- Revert customlabels variable
- Revert deployment annotations change
- add ignore exit fail for results
- add kics scanning
- fix action-specfic issues
- Revert move empty line in custom labels
- Optional readiness probe
- Update all dependencies including runtime image (Alpine)
- Fix Go releaser config
- build: Fix condition for semver docker tag

## [v2.2.0](https://github.com/redpanda-data/kminion/releases/tag/v2.2.0) - 2021-12-17
### Changes
- Make E2E service accept a prometheus registerer
- use right nil type to fix partition reassignments
- Validate number of specified brokers
- Order imports
- Handle other protocolTypes than consumer properly
- Lower produce request timeout to 3s
- Eagerly initialize failed metrics
- Fix race condition in message tracker
- Fix typo in enum variable name
- Fix indenting
- Fix broken format
- Bump chart version
- Add readiness probe for newer KMinion versions
- Only add consume config for appropriate scrapeMode
- Move comment into switch cases
- Remove line break to improve readability
- Fix error handling for topic metadata response
- Use typed error
- Create topic instead of panic, when error is UnknownTopicOrPartition
- Consider errors in metadata response for topic check
- Send first e2e init message immediately
- Update to franz-go v1.2.2
- Drop --name in helm install readme
- Propage kminion pod custom labels as metrics labels
- Release version 0.7.0
- Default value for serviceMonitor.relabelings
- Support metric relabeling
- Release chart version 0.6.0
- update according to changes in values
- change daemonset values structure
- update values to 10s and 15s
- Extract consumer group member_count as a separate metric
- fix indent
- support for dynamic scrapeTimeout and interval
- add daemonset template
- add serviceMonitor.targetLabels
- Implemented review comments
- Export number of members and assigned partitions for each topic in a consumer group
- Fixes #111
- Introduce a state property that tracks whether a msg has been produced successfully or not
- Fix partition reassignment and creation
- Change default for commitSla to 5s
- Move to new cache lib
- Update franz-go to v0.10.2
- Remove unused template literal
- Use oneliner to access the Kafka message keys
- Do not try to create or modify the topic if management is disabled
- Fix offset commit metrics
- Use named loggers everywhere
- Add clarifying log message during consumer init
- Add timeout for consumer initialization
- Fix consumer initialization process for empty topics
- Make all message metrics vectors with partition id as label
- Don't manage topics if not enabled
- Wait for a fully initialized consumer before starting the producer
- Consume from newest offset
- Add messages to messagetracker before getting produce response
- Update franz-go to v0.9.1
- Add partitionID in labels
- Fix bug where we marked successfully received messages as lost
- Rename metrics variable names
- Update to latest franz-go version
- Add timeout for producing records
- Add timeout for producing records
- Add counter for lost messages
- Move end to end message struct into it's own file
- Refactor produce methods so that it is no longer sequential
- Remove TODO in regards to a metric tracking the failed produces
- Add metrics for produced messages
- Release version 0.5.0
- Add PodDisruptionBudget resource
- Tidy go mod
- Use consistent naming convention for log fields
- Update franz-go library to 0.9.0
- [helm-chart] Append customLabels to all resources if defined
- Document ensureCompatibility method
- Introduce /ready endpoint that can be used in a readiness or startup probe
- Use cached consumer groups when listing offsets via Admin API
- Update minion/config_topic_config.go
- Update minion/config_topic_config.go
- Update minion/config_topic_config.go
- Allow to export configurable set of topic configuration keys
- Refactor some end-to-end functionality
- Update to franz-go v0.8.0
- Print aggregated error summary
- Add partitions per broker default of 1
- Fix reference config and change some e2e defaults
- update reference config
- update reference config
- Clarify what validateManagementTopic() does
- Use key from generated kmsg instead of comparing key name
- Update franz-go to v0.8.0
- Also mention the increase in CPU usage when using scrapemode=offsetsTopic
- Document the difference between scrapemodes
- Fix formatting of e2e monitoring metrics
- Fix some typos and reword a few things
- Update franz-go to v0.7.9
- add e2e feature documentation, updated readme with link
- fix issues when with logging string pointers
- multiple changes: - remove rebalancingProtocol config, since there will never be any rebalancing in kminions consumer groups (since every kminion instance has exactly one, unique, consumer group that it uses) - change type of 'requiredAcks' from int to string (now takes 'all' or 'leader') - lots of functions have been refactored to use "early return" and/or split into logical steps so there aren't any huge functions - 'createEndToEndRecord' doesn't return an error anymore and instead panics. if serialization fails, there must be an issue that prevents kminion from running anyway - actually set 'ProduceRequestTimeout' to 'ackSla' config property - topic.go: complete rewrite: properly validate partition count, partition assignments, replication factor; considering potentially changing broker/partition count and replicationFactor; also now error checking for all potential errors in kafka responses (including nested errors, that are for example local to only one partition)
- docs: Fix link in Helm chart readme
- message tracker, better comments, use time.Now() everywhere (no point in dealing with millis)
- custom partitioner to send messages to predetermined partitions
- rename metric 'messages_commited_total' to 'commits_total' (since we're not comitting messages, but our "read offsets" per partition)
- use hooks to track which broker sent a response to our offset commit
- use new error reporting pattern in Produce after franz-go update, report broker_id instead of address in metrics
- update packages, update to latest franz-go version, fix breaking changes
- rename "image-on-push" to "image-on-push-to-master", and create a new workflow that only builds images for pushes to any other (non-master) branch and tagging the image as "branchName-gitSha"
- put deleting old consumer groups into its own file (group_tracker.go)
- each kminion instance uses its own consumer group for end-to-end now so the instances don't "steal" messages from each other
- remove bytesSent/Received metrics from end to end
- more refactoring, seperate client hooks for each package
- move end-to-end into its own package called e2e
- - remove SLA gauge metrics, they can be inferred from the 'inifinite' bucket in the latency histograms - methods to handle metric events (onAck, onRoundtrip, onOffsetCommit); will also soon be used to extract e2e into its own package - add _total and _seconds suffixes to metrics for best practices
- update e2e topic config
- remove old methods; extract 'processMessage' for a small cleanup
- many changes: - new metrics (in 3 groups): low level, SLA indicators, latency histograms - don't put metrics results in a cache, instead directly increment/observe/set on promauto objects - only generate minionID once, don't create a new one for every message - actually check minionID to filter messages from other kminion instances - check timestamp to discard old messages and establish roundtrip latency - keep track of last received message timestamp, so we can detect/skip cases where we receive older messages for whatever reason - don't call storage.markRecordConsumed since that's only for offset_consumer
- log which partitions are lagging
- update franz-go to v0.6.14
- gitignore __debug_bin
- typo in ReconciliationInterval
- Config adjustment
- Add namespace metadata to all k8s resource definitions
- Message Loss Rate and config validations
- More robust checking on end to end topic, config validation, manual consumer commit, better label and help on metrics, and key on produce
- Better commit latency metrics
- EnToEnd Consumer Availability
- Validate topic and commit metrics
- EnToEnd Producer Availability
- EndToEnd Latencies
- Adding skeleton for endtoend feature

## [v2.1.0](https://github.com/redpanda-data/kminion/releases/tag/v2.1.0) - 2021-04-21
### Changes
- Update franz-go to latest version
- Don't use var for initializations
- Add coordinator id to group info
- Remove wrapper around sharded request response
- Add consumer group coordinator label to consumer_group_info metric
- Align reference config with actually available config structs
- Patch service monitor
- Only trigger on push to Chart.yaml
- Add annotations to service on helm chart
- Release chart v0.2.2
- Fix helm default values
- Use dashes as separator for the date

## [v2.0.0](https://github.com/redpanda-data/kminion/releases/tag/v2.0.0) - 2021-03-07
### Changes
- Fix name template syntax
- Rename workflow
- Fix semver template
- Adapt name template to only print the date
- Trigger docker build on tag as well
- Adapt name template for releases
- Use tag-semver to tag docker images
- Add hint about YAML config filepath
- Fixes issue #73
- Embed Grafana dashboard screenshots
- Add dashboard screenshots
- Document exported metrics
- Add metric that exposes the group's offset sum
- Remove expires_at label to fix metric series leak
- Add topic_info metric
- Use franz-go@0.6.9
- Use right timestamp for low/high water mark request
- Update to franz-go master
- Fix service monitor conditions
- Bump chart version
- Change default pod security context
- Add option to add custom labels
- Add service monitor
- Fix mountpath typo
- Mount YAML config
- Update license
- Release patch with fixed default docker image repository
- Fix image repository default
- Update secretKeyRefs documentation
- Add hint about Grafana Dashboards
- Add CodeQL analysis
- Add some emojis
- Fix typo
- Add go releaser with workflow for releases
- Update to Go v1.16
- Link helm chart and docker image repo
- Add documentation how to install the chart
- Ignore markdown files
- Add chart release action
- Initial commit helm chart
- Ignore pushes to helm charts
- Add sha- prefix to build arg
- Fixes issue #70
- Add support for comma separate env variables (WIP)
- Try using the github.sha instead of reading from env variables
- Try different syntax to inject env variable
- Try different syntax to inject env variable
- Add build image on push workflow
- Add image on push workflow
- Fix env variable name
- Document logger level option
- Remove TODOs from Readme
- Add metric for number of consumed offset records
- Add logger with metrics
- Add metrics for number of offset commits and expiry time
- Initial Commit README
- Make HTTP server socket configurable
- Initial commit readme
- Add reference config
- Use right environment variable for exposing the version
- Add Dockerfile and docker compose config
- Remove TODO and add some short comments describing each block
- Add version to config struct
- Use Admin API by default
- Finalize offset consume
- Use max concurrent fetches to prevent excessive memory usage
- Throw error if YAML config uses unused variables
- Add consumer group lags
- Initial commit v2
- feat(kafka-version): add docker-compose-kafka-2.6.yml to test kafka 2.6 / CP 6.0 compatibility

## [v1.0.2](https://github.com/redpanda-data/kminion/releases/tag/v1.0.2) - 2020-09-28
- See the [GitHub release](https://github.com/redpanda-data/kminion/releases/tag/v1.0.2).

## [v1.0.1](https://github.com/redpanda-data/kminion/releases/tag/v1.0.1) - 2020-07-01
- See the [GitHub release](https://github.com/redpanda-data/kminion/releases/tag/v1.0.1).

## [v1.0.0](https://github.com/redpanda-data/kminion/releases/tag/v1.0.0) - 2019-06-30
- See the [GitHub release](https://github.com/redpanda-data/kminion/releases/tag/v1.0.0).

## [v0.1.3](https://github.com/redpanda-data/kminion/releases/tag/v0.1.3) - 2019-06-16
- See the [GitHub release](https://github.com/redpanda-data/kminion/releases/tag/v0.1.3).
