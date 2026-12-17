package prometheus

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/kminion/v2/minion"
)

func TestCollectPartitionLag(t *testing.T) {
	tt := []struct {
		name        string
		granularity string
		export      bool
		want        map[string]float64
	}{
		{
			name:        "offset off by default",
			granularity: minion.ConsumerGroupGranularityPartition,
			want:        map[string]float64{"test_lag": 5},
		},
		{
			name:        "offset on",
			granularity: minion.ConsumerGroupGranularityPartition,
			export:      true,
			want:        map[string]float64{"test_lag": 5, "test_offset": 42},
		},
		{
			name:        "topic granularity exports nothing",
			granularity: minion.ConsumerGroupGranularityTopic,
			export:      true,
			want:        map[string]float64{},
		},
	}

	labels := []string{"group_id", "topic_name", "partition_id"}
	for _, tc := range tt {
		t.Run(tc.name, func(t *testing.T) {
			svc := &minion.Service{}
			svc.Cfg.ConsumerGroups.SetDefaults()
			svc.Cfg.ConsumerGroups.Granularity = tc.granularity
			svc.Cfg.ConsumerGroups.ExportPartitionOffsets = tc.export
			e := &Exporter{
				minionSvc:                         svc,
				consumerGroupTopicPartitionLag:    prometheus.NewDesc("test_lag", "test", labels, nil),
				consumerGroupTopicPartitionOffset: prometheus.NewDesc("test_offset", "test", labels, nil),
			}

			ch := make(chan prometheus.Metric, 10)
			e.collectPartitionLag(ch, "group", "orders", 3, 42, 5)
			close(ch)

			got := make(map[string]float64)
			for m := range ch {
				var out dto.Metric
				require.NoError(t, m.Write(&out))
				for _, l := range out.GetLabel() {
					want := map[string]string{"group_id": "group", "topic_name": "orders", "partition_id": "3"}
					require.Equal(t, want[l.GetName()], l.GetValue())
				}
				// The metric name is only in the description.
				name := "test_lag"
				if m.Desc() == e.consumerGroupTopicPartitionOffset {
					name = "test_offset"
				}
				got[name] = out.GetGauge().GetValue()
			}
			require.Equal(t, tc.want, got)
		})
	}
}
