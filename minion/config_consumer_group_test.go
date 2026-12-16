package minion

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestConsumerGroupConfig_ExportPartitionAssignments(t *testing.T) {
	tt := []struct {
		name        string
		granularity string
		export      bool
		wantErr     bool
	}{
		{name: "disabled by default with partition granularity", granularity: ConsumerGroupGranularityPartition},
		{name: "disabled with topic granularity", granularity: ConsumerGroupGranularityTopic},
		{name: "enabled with partition granularity", granularity: ConsumerGroupGranularityPartition, export: true},
		{name: "enabled with topic granularity", granularity: ConsumerGroupGranularityTopic, export: true, wantErr: true},
	}

	for _, tc := range tt {
		t.Run(tc.name, func(t *testing.T) {
			c := ConsumerGroupConfig{}
			c.SetDefaults()
			assert.False(t, c.ExportPartitionAssignments)

			c.Granularity = tc.granularity
			c.ExportPartitionAssignments = tc.export
			err := c.Validate()
			if tc.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestConsumerGroupConfig_ExportPartitionOffsets(t *testing.T) {
	tt := []struct {
		name        string
		granularity string
		export      bool
		wantErr     bool
	}{
		{name: "disabled by default with partition granularity", granularity: ConsumerGroupGranularityPartition},
		{name: "disabled with topic granularity", granularity: ConsumerGroupGranularityTopic},
		{name: "enabled with partition granularity", granularity: ConsumerGroupGranularityPartition, export: true},
		{name: "enabled with topic granularity", granularity: ConsumerGroupGranularityTopic, export: true, wantErr: true},
	}

	for _, tc := range tt {
		t.Run(tc.name, func(t *testing.T) {
			c := ConsumerGroupConfig{}
			c.SetDefaults()
			assert.False(t, c.ExportPartitionOffsets)

			c.Granularity = tc.granularity
			c.ExportPartitionOffsets = tc.export
			err := c.Validate()
			if tc.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}
