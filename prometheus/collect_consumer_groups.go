package prometheus

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
	"go.uber.org/zap"
)

func (e *Exporter) collectConsumerGroups(ctx context.Context, ch chan<- prometheus.Metric) bool {
	if !e.minionSvc.Cfg.ConsumerGroups.Enabled {
		return true
	}
	groups, err := e.minionSvc.DescribeConsumerGroups(ctx)
	if err != nil {
		e.logger.Error("failed to collect consumer groups, because Kafka request failed", zap.Error(err))
		return false
	}

	isOk := true

	// The group leader chooses the assignment bytes freely. Only partitions that exist in the cluster are exported,
	// so that the leader cannot create any number of metric series.
	exportAssignments := e.minionSvc.Cfg.ConsumerGroups.ExportPartitionAssignments
	var knownPartitions kadm.ListedOffsets
	if exportAssignments {
		knownPartitions, err = e.minionSvc.ListEndOffsetsCached(ctx)
		if err != nil {
			e.logger.Error("failed to list partitions for the consumer group partition assignments", zap.Error(err))
			isOk = false
			exportAssignments = false
		}
	}

	for _, grp := range groups {
		if grp.Groups == nil {
			// The group coordinator failed to respond, the error has already been logged.
			isOk = false
			continue
		}
		coordinator := grp.BrokerMetadata.NodeID
		for _, group := range grp.Groups.Groups {
			if !e.minionSvc.IsGroupAllowed(group.Group) {
				continue
			}
			err := kerr.ErrorForCode(group.ErrorCode)
			if err != nil {
				e.logger.Warn("failed to describe consumer group, internal kafka error",
					zap.Error(err),
					zap.String("group_id", group.Group),
				)
				// ConsumerGroupDescribe reports a group that was deleted after it was listed as GROUP_ID_NOT_FOUND.
				// This is not a failure.
				if !errors.Is(err, kerr.GroupIDNotFound) {
					isOk = false
				}
				continue
			}
			state := 0
			if group.State == "Stable" {
				state = 1
			}
			ch <- prometheus.MustNewConstMetric(
				e.consumerGroupInfo,
				prometheus.GaugeValue,
				float64(state),
				group.Group,
				group.Protocol,
				group.ProtocolType,
				group.State,
				strconv.FormatInt(int64(coordinator), 10),
			)

			// total number of members in consumer groups
			ch <- prometheus.MustNewConstMetric(
				e.consumerGroupMembers,
				prometheus.GaugeValue,
				float64(len(group.Members)),
				group.Group,
			)

			// iterate all members and build two maps:
			// - {topic -> number-of-consumers}
			// - {topic -> number-of-partitions-assigned}
			topicConsumers := make(map[string]int)
			topicPartitionsAssigned := make(map[string]int)
			membersWithEmptyAssignment := 0
			failedAssignmentsDecode := 0
			for _, member := range group.Members {
				if len(member.MemberAssignment) == 0 {
					membersWithEmptyAssignment++
					continue
				}

				kassignment, err := decodeMemberAssignments(group.ProtocolType, member)
				if err != nil {
					e.logger.Debug("failed to decode consumer group member assignment, internal kafka error",
						zap.Error(err),
						zap.String("group_id", group.Group),
						zap.String("client_id", member.ClientID),
						zap.String("member_id", member.MemberID),
						zap.String("client_host", member.ClientHost),
					)
					failedAssignmentsDecode++
					continue
				}
				if kassignment == nil {
					// This is expected in the case of protocolTypes that don't provide valuable information
					continue
				}

				if len(kassignment.Topics) == 0 {
					membersWithEmptyAssignment++
				}
				for _, topic := range kassignment.Topics {
					topicConsumers[topic.Topic]++
					topicPartitionsAssigned[topic.Topic] += len(topic.Partitions)
				}
				if exportAssignments {
					e.collectPartitionAssignments(ch, group.Group, member, kassignment, knownPartitions)
				}
			}

			if failedAssignmentsDecode > 0 {
				e.logger.Error("failed to decode consumer group member assignment, internal kafka error",
					zap.Error(err),
					zap.String("group_id", group.Group),
					zap.Int("assignment_decode_failures", failedAssignmentsDecode),
				)
			}

			// number of members with no assignment in a stable consumer group
			if membersWithEmptyAssignment > 0 {
				ch <- prometheus.MustNewConstMetric(
					e.consumerGroupMembersEmpty,
					prometheus.GaugeValue,
					float64(membersWithEmptyAssignment),
					group.Group,
				)
			}
			// number of members in consumer groups for each topic
			for topicName, consumers := range topicConsumers {
				ch <- prometheus.MustNewConstMetric(
					e.consumerGroupTopicMembers,
					prometheus.GaugeValue,
					float64(consumers),
					group.Group,
					topicName,
				)
			}
			// number of partitions assigned in consumer groups for each topic
			for topicName, partitions := range topicPartitionsAssigned {
				ch <- prometheus.MustNewConstMetric(
					e.consumerGroupAssignedTopicPartitions,
					prometheus.GaugeValue,
					float64(partitions),
					group.Group,
					topicName,
				)
			}
		}
	}
	return isOk
}

// collectPartitionAssignments reports each partition that is assigned to the member. The group leader chooses the
// assignment bytes freely. Thus only partitions in knownPartitions are reported. A duplicate partition would fail the
// whole scrape, so each partition is reported only once.
func (e *Exporter) collectPartitionAssignments(ch chan<- prometheus.Metric, groupID string, member kmsg.DescribeGroupsResponseGroupMember, assignment *kmsg.ConsumerMemberAssignment, knownPartitions kadm.ListedOffsets) {
	// Invalid UTF-8 label values panic in MustNewConstMetric.
	memberID := strings.ToValidUTF8(member.MemberID, "�")
	clientID := strings.ToValidUTF8(member.ClientID, "�")
	clientHost := strings.ToValidUTF8(member.ClientHost, "�")

	type topicPartition struct {
		topic     string
		partition int32
	}
	seen := make(map[topicPartition]struct{})
	for _, topic := range assignment.Topics {
		for _, partition := range topic.Partitions {
			if _, exists := knownPartitions.Lookup(topic.Topic, partition); !exists {
				continue
			}
			key := topicPartition{topic: topic.Topic, partition: partition}
			if _, exists := seen[key]; exists {
				continue
			}
			seen[key] = struct{}{}
			ch <- prometheus.MustNewConstMetric(
				e.consumerGroupPartitionAssignment,
				prometheus.GaugeValue,
				1,
				groupID,
				topic.Topic,
				strconv.Itoa(int(partition)),
				memberID,
				clientID,
				clientHost,
			)
		}
	}
}

func decodeMemberAssignments(protocolType string, member kmsg.DescribeGroupsResponseGroupMember) (*kmsg.ConsumerMemberAssignment, error) {
	switch protocolType {
	case "consumer":
		a := kmsg.NewConsumerMemberAssignment()
		if err := a.ReadFrom(member.MemberAssignment); err != nil {
			return nil, fmt.Errorf("failed to decode member assignment: %w", err)
		}
		// Group leaders choose these bytes freely, and invalid UTF-8 label values panic in MustNewConstMetric.
		for i := range a.Topics {
			a.Topics[i].Topic = strings.ToValidUTF8(a.Topics[i].Topic, "�")
		}
		return &a, nil
	case "connect":
		return nil, nil
	default:
		return nil, nil
	}
}
