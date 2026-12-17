package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestNewConfig_EnvValues(t *testing.T) {
	tests := []struct {
		name         string
		brokers      string
		password     string
		wantBrokers  []string
		wantPassword string
	}{
		{
			name:         "single broker",
			brokers:      "a:9092",
			password:     "secret",
			wantBrokers:  []string{"a:9092"},
			wantPassword: "secret",
		},
		{
			name:         "comma-separated brokers and comma in password",
			brokers:      "a:9092,b:9092",
			password:     "dummyA,dummyB",
			wantBrokers:  []string{"a:9092", "b:9092"},
			wantPassword: "dummyA,dummyB",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("CONFIG_FILEPATH", "")
			t.Setenv("KAFKA_BROKERS", tt.brokers)
			t.Setenv("KAFKA_SASL_ENABLED", "true")
			t.Setenv("KAFKA_SASL_USERNAME", "user")
			t.Setenv("KAFKA_SASL_PASSWORD", tt.password)

			cfg, err := newConfig(zap.NewNop())
			require.NoError(t, err)
			require.Equal(t, tt.wantBrokers, cfg.Kafka.Brokers)
			require.Equal(t, tt.wantPassword, cfg.Kafka.SASL.Password)
		})
	}
}

func TestNewConfig_IgnoresServiceLinkEnvVars(t *testing.T) {
	// Each name is a Service in the pod's namespace that maps onto a config key.
	services := []string{"EXPORTER", "KAFKA_BROKERS", "LOGGER_LEVEL", "EXPORTER_HOST", "KAFKA_CLIENTID", "KAFKA_TLS_ENABLED", "MINION_ENDTOEND_ENABLED"}
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(configPath, []byte("kafka:\n  brokers: [\"a:9092\"]\n"), 0o600))
	for _, svc := range services {
		t.Run(svc, func(t *testing.T) {
			t.Setenv("CONFIG_FILEPATH", configPath)
			// The env vars that the kubelet injects for a Service with a port named "metrics" on 8080.
			t.Setenv(svc+"_SERVICE_HOST", "10.0.0.1")
			t.Setenv(svc+"_SERVICE_PORT", "8080")
			t.Setenv(svc+"_SERVICE_PORT_METRICS", "8080")
			t.Setenv(svc+"_PORT", "tcp://10.0.0.1:8080")
			t.Setenv(svc+"_PORT_8080_TCP", "tcp://10.0.0.1:8080")
			t.Setenv(svc+"_PORT_8080_TCP_PROTO", "tcp")
			t.Setenv(svc+"_PORT_8080_TCP_PORT", "8080")
			t.Setenv(svc+"_PORT_8080_TCP_ADDR", "10.0.0.1")

			cfg, err := newConfig(zap.NewNop())
			require.NoError(t, err)
			require.Equal(t, []string{"a:9092"}, cfg.Kafka.Brokers)
			require.Equal(t, 8080, cfg.Exporter.Port)
		})
	}
}

func TestNewConfig_ExporterPortEnvVar(t *testing.T) {
	t.Setenv("CONFIG_FILEPATH", "")
	t.Setenv("KAFKA_BROKERS", "a:9092")
	t.Setenv("EXPORTER_PORT", "9000")

	cfg, err := newConfig(zap.NewNop())
	require.NoError(t, err)
	require.Equal(t, 9000, cfg.Exporter.Port)
}

func TestIsServiceLinkEnvVar(t *testing.T) {
	tests := []struct {
		name  string
		value string
		want  bool
	}{
		{name: "KAFKA_BROKERS_SERVICE_HOST", value: "10.0.0.1", want: true},
		{name: "KAFKA_BROKERS_SERVICE_PORT", value: "9092", want: true},
		{name: "KAFKA_BROKERS_SERVICE_PORT_KAFKA_TLS", value: "9093", want: true},
		{name: "EXPORTER_PORT", value: "tcp://10.0.0.1:8080", want: true},
		{name: "EXPORTER_PORT", value: "udp://10.0.0.1:8080", want: true},
		{name: "EXPORTER_PORT_8080_TCP", value: "tcp://10.0.0.1:8080", want: true},
		{name: "EXPORTER_PORT_8080_SCTP_ADDR", value: "10.0.0.1", want: true},
		{name: "EXPORTER_PORT", value: "8080", want: false},
		{name: "KAFKA_BROKERS", value: "a:9092", want: false},
		{name: "KAFKA_SASL_GSSAPI_SERVICENAME", value: "kafka", want: false},
		{name: "EXPORTER_WEBCONFIGFILEPATH", value: "/etc/kminion/web.yml", want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name+"="+tt.value, func(t *testing.T) {
			require.Equal(t, tt.want, isServiceLinkEnvVar(tt.name, tt.value))
		})
	}
}

// Env var keys are lowercase, while YAML keys are camelCase. An env var must also override a camelCase key that the
// YAML file sets. See https://github.com/redpanda-data/kminion/issues/179
func TestNewConfig_EnvVarOverridesCamelCaseYAMLKey(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	yamlConfig := `kafka:
  brokers: ["a:9092"]
  clientId: "from-yaml"
minion:
  consumerGroups:
    granularity: partition
    allowedGroups: ["from-yaml"]
  endToEnd:
    enabled: false
    topicManagement:
      replicationFactor: 3
`
	require.NoError(t, os.WriteFile(configPath, []byte(yamlConfig), 0o600))
	t.Setenv("CONFIG_FILEPATH", configPath)
	t.Setenv("KAFKA_CLIENTID", "from-env")
	t.Setenv("MINION_CONSUMERGROUPS_GRANULARITY", "topic")
	t.Setenv("MINION_ENDTOEND_ENABLED", "true")

	cfg, err := newConfig(zap.NewNop())
	require.NoError(t, err)

	// Set by env vars
	require.Equal(t, "from-env", cfg.Kafka.ClientID)
	require.Equal(t, "topic", cfg.Minion.ConsumerGroups.Granularity)
	require.True(t, cfg.Minion.EndToEnd.Enabled)

	// Set only in the YAML file
	require.Equal(t, []string{"a:9092"}, cfg.Kafka.Brokers)
	require.Equal(t, []string{"from-yaml"}, cfg.Minion.ConsumerGroups.AllowedGroupIDs)
	require.Equal(t, 3, cfg.Minion.EndToEnd.TopicManagement.ReplicationFactor)
}

// A comma-separated string in the YAML file must still decode into a list.
func TestNewConfig_YAMLCommaSeparatedList(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	yamlConfig := `kafka:
  brokers: a:9092,b:9092
`
	require.NoError(t, os.WriteFile(configPath, []byte(yamlConfig), 0o600))
	t.Setenv("CONFIG_FILEPATH", configPath)

	cfg, err := newConfig(zap.NewNop())
	require.NoError(t, err)
	require.Equal(t, []string{"a:9092", "b:9092"}, cfg.Kafka.Brokers)
}

// A list from an env var must replace the list from the YAML file, also when the env list is shorter.
func TestNewConfig_EnvListReplacesYAMLList(t *testing.T) {
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	yamlConfig := `kafka:
  brokers: ["a:9092"]
minion:
  topics:
    ignoredTopics: ["/^_.*/", "/^__redpanda.*/", "audit"]
`
	require.NoError(t, os.WriteFile(configPath, []byte(yamlConfig), 0o600))
	t.Setenv("CONFIG_FILEPATH", configPath)
	t.Setenv("MINION_TOPICS_IGNOREDTOPICS", "audit")

	cfg, err := newConfig(zap.NewNop())
	require.NoError(t, err)
	require.Equal(t, []string{"audit"}, cfg.Minion.Topics.IgnoredTopics)
	require.Equal(t, []string{"a:9092"}, cfg.Kafka.Brokers)
}

func TestNewConfig_WebConfigFilepath(t *testing.T) {
	dir := t.TempDir()
	newTestCA(t).writeServerCert(t, dir, 2)
	valid := copyWebConfig(t, dir, "tls.yml")
	unknownKey := filepath.Join(dir, "unknown-key.yml")
	require.NoError(t, os.WriteFile(unknownKey, []byte("tls_server_config:\n  cert_file: tls.crt\n  key_file: tls.key\n  unknown: true\n"), 0o600))
	missingCert := filepath.Join(dir, "missing-cert.yml")
	require.NoError(t, os.WriteFile(missingCert, []byte("tls_server_config:\n  cert_file: missing.crt\n  key_file: tls.key\n"), 0o600))

	tests := []struct {
		name    string
		path    string
		wantErr bool
	}{
		{name: "empty path", path: ""},
		{name: "valid file", path: valid},
		{name: "missing file", path: filepath.Join(dir, "missing.yml"), wantErr: true},
		{name: "unknown key", path: unknownKey, wantErr: true},
		{name: "missing certificate", path: missingCert, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("CONFIG_FILEPATH", "")
			t.Setenv("KAFKA_BROKERS", "a:9092")
			t.Setenv("EXPORTER_WEBCONFIGFILEPATH", tt.path)

			cfg, err := newConfig(zap.NewNop())
			if tt.wantErr {
				require.ErrorContains(t, err, "failed to validate exporter web config")
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.path, cfg.Exporter.WebConfigFilepath)
		})
	}
}
