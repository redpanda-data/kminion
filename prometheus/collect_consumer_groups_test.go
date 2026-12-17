package prometheus

import (
	"testing"
	"unicode/utf8"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func TestDecodeMemberAssignments_InvalidUTF8TopicName(t *testing.T) {
	assignment := kmsg.NewConsumerMemberAssignment()
	topic := kmsg.NewConsumerMemberAssignmentTopic()
	topic.Topic = "\xff"
	topic.Partitions = []int32{0}
	assignment.Topics = append(assignment.Topics, topic)

	member := kmsg.NewDescribeGroupsResponseGroupMember()
	member.MemberAssignment = assignment.AppendTo(nil)

	decoded, err := decodeMemberAssignments("consumer", member)
	require.NoError(t, err)
	require.Len(t, decoded.Topics, 1)

	topicName := decoded.Topics[0].Topic
	require.True(t, utf8.ValidString(topicName))

	desc := prometheus.NewDesc("test_metric", "test", []string{"group_id", "topic_name"}, nil)
	require.NotPanics(t, func() {
		prometheus.MustNewConstMetric(desc, prometheus.GaugeValue, 1, "group", topicName)
	})
}

func TestCollectPartitionAssignments(t *testing.T) {
	e := &Exporter{
		consumerGroupPartitionAssignment: prometheus.NewDesc("test_assignment", "test",
			[]string{"group_id", "topic_name", "partition_id", "member_id", "client_id", "client_host"}, nil),
	}

	assignment := kmsg.NewConsumerMemberAssignment()
	topic := kmsg.NewConsumerMemberAssignmentTopic()
	topic.Topic = "orders"
	topic.Partitions = []int32{0, 1, 1}
	// The same topic again, with a duplicate partition
	topic2 := kmsg.NewConsumerMemberAssignmentTopic()
	topic2.Topic = "orders"
	topic2.Partitions = []int32{0, 2, 9}
	// A topic and a partition (9) that do not exist in the cluster
	unknown := kmsg.NewConsumerMemberAssignmentTopic()
	unknown.Topic = "does-not-exist"
	unknown.Partitions = []int32{0}
	assignment.Topics = append(assignment.Topics, topic, topic2, unknown)

	knownPartitions := kadm.ListedOffsets{"orders": {
		0: {Topic: "orders", Partition: 0},
		1: {Topic: "orders", Partition: 1},
		2: {Topic: "orders", Partition: 2},
	}}

	member := kmsg.NewDescribeGroupsResponseGroupMember()
	member.MemberID = "member-\xff"
	member.ClientID = "client-1"
	member.ClientHost = "/10.0.0.1"

	ch := make(chan prometheus.Metric, 10)
	require.NotPanics(t, func() {
		e.collectPartitionAssignments(ch, "group", member, &assignment, knownPartitions)
	})
	close(ch)

	var partitions []string
	for m := range ch {
		var out dto.Metric
		require.NoError(t, m.Write(&out))
		labels := make(map[string]string)
		for _, l := range out.GetLabel() {
			labels[l.GetName()] = l.GetValue()
		}
		require.True(t, utf8.ValidString(labels["member_id"]))
		require.Equal(t, "client-1", labels["client_id"])
		require.Equal(t, "/10.0.0.1", labels["client_host"])
		require.Equal(t, float64(1), out.GetGauge().GetValue())
		partitions = append(partitions, labels["partition_id"])
	}
	require.ElementsMatch(t, []string{"0", "1", "2"}, partitions)
}
