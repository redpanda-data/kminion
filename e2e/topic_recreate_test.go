package e2e

import (
	"context"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"github.com/redpanda-data/kminion/v2/kafka"
)

// TestEndToEndRecoversAfterTopicRecreation deletes the e2e topic while the
// service runs and creates it again, with a new topic ID. The client refuses a
// topic with a new ID, so the service must purge the topic from the client and
// add it back. The test checks that the service then receives its own
// messages again.
//
// After that, the test sends one stale metadata response with the old topic
// ID, and checks that the service recovers again.
//
// The reconciliation interval stays at its default of 10 minutes, so the
// ticker does not fire during the test. The recovery must come from the failed
// produce requests.
func TestEndToEndRecoversAfterTopicRecreation(t *testing.T) {
	for _, tc := range []struct {
		name              string
		topicManagementOn bool
	}{
		{name: "topic management enabled", topicManagementOn: true},
		{name: "topic management disabled", topicManagementOn: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cluster, err := kfake.NewCluster(kfake.NumBrokers(1))
			require.NoError(t, err)
			t.Cleanup(cluster.Close)

			// The service goroutines can log after the test ends, and zaptest
			// panics in that case. Thus keep the logs in memory and print them
			// on failure.
			core, logs := observer.New(zap.InfoLevel)
			logger := zap.New(core)
			t.Cleanup(func() {
				if t.Failed() {
					for _, e := range logs.All() {
						t.Logf("%s %s: %s %v", e.Level, e.LoggerName, e.Message, e.ContextMap())
					}
				}
			})

			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)

			admCl, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...))
			require.NoError(t, err)
			t.Cleanup(admCl.Close)
			adm := kadm.NewClient(admCl)

			var kafkaCfg kafka.Config
			kafkaCfg.SetDefaults()
			kafkaCfg.Brokers = cluster.ListenAddrs()

			var cfg Config
			cfg.SetDefaults()
			cfg.Enabled = true
			cfg.TopicManagement.Enabled = tc.topicManagementOn
			topic := cfg.TopicManagement.Name

			// Without topic management, the service needs a topic that exists.
			if !tc.topicManagementOn {
				_, err := adm.CreateTopic(ctx, 1, 1, nil, topic)
				require.NoError(t, err)
			}

			reg := prometheus.NewRegistry()
			svc, err := NewService(ctx, cfg, logger, kafka.NewService(kafkaCfg, logger), reg)
			require.NoError(t, err)
			t.Cleanup(svc.client.Close)
			require.NoError(t, svc.Start(ctx))

			received := func() float64 {
				mfs, err := reg.Gather()
				require.NoError(t, err)
				var sum float64
				for _, mf := range mfs {
					if mf.GetName() != "end_to_end_messages_received_total" {
						continue
					}
					for _, m := range mf.GetMetric() {
						sum += m.GetCounter().GetValue()
					}
				}
				return sum
			}

			require.Eventually(t, func() bool { return received() >= 1 }, 30*time.Second, 50*time.Millisecond,
				"the service received no e2e messages before the topic deletion")

			// Keep the metadata of the old topic for the stale metadata step below.
			oldMeta, err := svc.getTopicMetadata(ctx)
			require.NoError(t, err)

			_, err = adm.DeleteTopic(ctx, topic)
			require.NoError(t, err)
			_, err = adm.CreateTopic(ctx, 1, 1, nil, topic)
			require.NoError(t, err)

			// The service produces a message every 100ms (ProbeInterval). Wait
			// for several new messages, so that one late message from the old
			// topic cannot pass the test.
			countAfterRecreate := received()
			require.Eventually(t, func() bool { return received() >= countAfterRecreate+5 }, 30*time.Second, 50*time.Millisecond,
				"the service received no e2e messages after the topic was created again")
			require.Equal(t, 1, logs.FilterMessageSnippet("has a new topic ID").Len(),
				"the service must purge the topic exactly once")

			// A broker with stale metadata can still send the old topic ID after
			// the purge. The client then refuses the topic again, while the ID
			// that the service sees does not change. Send one metadata response
			// with the old topic ID, and check that the service purges the topic
			// again and recovers.
			unchangedIDPurges := func() int { return logs.FilterMessageSnippet("but its topic ID did not change").Len() }
			require.Equal(t, 0, unchangedIDPurges())
			injected := make(chan struct{})
			cluster.ControlKey(int16(kmsg.Metadata), func(req kmsg.Request) (kmsg.Response, error, bool) {
				mr := req.(*kmsg.MetadataRequest)
				if len(mr.Topics) != 1 || mr.Topics[0].Topic == nil || *mr.Topics[0].Topic != topic {
					return nil, nil, false
				}
				resp := mr.ResponseKind().(*kmsg.MetadataResponse)
				resp.Brokers = oldMeta.Brokers
				resp.ClusterID = oldMeta.ClusterID
				resp.ControllerID = oldMeta.ControllerID
				resp.Topics = oldMeta.Topics
				close(injected)
				return resp, nil, true
			})
			svc.client.ForceMetadataRefresh()
			select {
			case <-injected:
			case <-time.After(10 * time.Second):
				t.Fatal("no metadata request for the e2e topic, so the stale metadata response was not sent")
			}

			require.Eventually(t, func() bool { return unchangedIDPurges() >= 1 }, 30*time.Second, 50*time.Millisecond,
				"the service did not purge the topic again after the stale metadata response")
			countAfterSecondPurge := received()
			require.Eventually(t, func() bool { return received() >= countAfterSecondPurge+5 }, 30*time.Second, 50*time.Millisecond,
				"the service received no e2e messages after the stale metadata response")
			require.Equal(t, 1, unchangedIDPurges(), "the service must purge the topic for the unchanged ID exactly once")
			require.Equal(t, 1, logs.FilterMessageSnippet("has a new topic ID").Len(),
				"the stale metadata response must not count as a new topic ID")
		})
	}
}

func TestFailsAfterPurgeCooldown(t *testing.T) {
	purge := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name        string
		lastFailure time.Time
		lastPurge   time.Time
		want        bool
	}{
		{name: "no purge yet", lastFailure: purge, lastPurge: time.Time{}, want: true},
		{name: "failure before the purge", lastFailure: purge.Add(-time.Second), lastPurge: purge, want: false},
		{name: "failure just after the purge", lastFailure: purge.Add(time.Second), lastPurge: purge, want: false},
		{name: "failure just before the cooldown ends", lastFailure: purge.Add(topicPurgeCooldown - time.Nanosecond), lastPurge: purge, want: false},
		{name: "failure when the cooldown ends", lastFailure: purge.Add(topicPurgeCooldown), lastPurge: purge, want: true},
		{name: "failure after the cooldown", lastFailure: purge.Add(2 * topicPurgeCooldown), lastPurge: purge, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, failsAfterPurgeCooldown(tc.lastFailure, tc.lastPurge))
		})
	}
}
