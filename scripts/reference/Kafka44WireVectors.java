import java.util.HexFormat;
import java.util.List;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.message.DescribeTopicPartitionsResponseData;
import org.apache.kafka.common.message.FetchResponseData;
import org.apache.kafka.common.message.FetchRequestData;
import org.apache.kafka.common.message.JoinGroupRequestData;
import org.apache.kafka.common.message.MetadataRequestData;
import org.apache.kafka.common.message.OffsetCommitRequestData;
import org.apache.kafka.common.message.ProduceRequestData;
import org.apache.kafka.common.protocol.Message;
import org.apache.kafka.common.protocol.MessageUtil;

public final class Kafka44WireVectors {
    private static void print(String name, short version, Message message) {
        byte[] bytes = MessageUtil.toVersionPrefixedBytes(version, message);
        System.out.println(name + "=" + HexFormat.of().formatHex(bytes, 2, bytes.length));
    }

    public static void main(String[] args) {
        Uuid topicId = Uuid.fromString("AQEBAQEBAQEBAQEBAQEBAQ");
        Uuid directoryId = Uuid.fromString("AgICAgICAgICAgICAgICAg");

        ProduceRequestData produce = new ProduceRequestData()
            .setTransactionalId("tx-1")
            .setAcks((short) -1)
            .setTimeoutMs(30_000);
        produce.topicData().add(new ProduceRequestData.TopicProduceData()
            .setTopicId(topicId)
            .setPartitionData(List.of(new ProduceRequestData.PartitionProduceData()
                .setIndex(0)
                .setRecords(null))));
        print("produce-v13", (short) 13, produce);

        FetchRequestData fetch = new FetchRequestData()
            .setReplicaId(-1)
            .setReplicaState(new FetchRequestData.ReplicaState().setReplicaId(-1).setReplicaEpoch(-1))
            .setMaxWaitMs(250)
            .setMinBytes(1)
            .setMaxBytes(1_000_000)
            .setIsolationLevel((byte) 1)
            .setSessionId(7)
            .setSessionEpoch(3)
            .setRackId("rack-a")
            .setTopics(List.of(new FetchRequestData.FetchTopic()
                .setTopicId(topicId)
                .setPartitions(List.of(new FetchRequestData.FetchPartition()
                    .setPartition(0)
                    .setCurrentLeaderEpoch(4)
                    .setFetchOffset(123)
                    .setLastFetchedEpoch(3)
                    .setLogStartOffset(90)
                    .setPartitionMaxBytes(65_536)
                    .setReplicaDirectoryId(directoryId)
                    .setHighWatermark(120)))))
            .setForgottenTopicsData(List.of());
        print("fetch-v18", (short) 18, fetch);

        MetadataRequestData metadata = new MetadataRequestData()
            .setTopics(List.of(new MetadataRequestData.MetadataRequestTopic()
                .setTopicId(topicId)
                .setName(null)))
            .setAllowAutoTopicCreation(false)
            .setIncludeTopicAuthorizedOperations(true);
        print("metadata-v13", (short) 13, metadata);

        JoinGroupRequestData joinGroup = new JoinGroupRequestData()
            .setGroupId("orders-consumers")
            .setSessionTimeoutMs(45_000)
            .setRebalanceTimeoutMs(90_000)
            .setMemberId("member-1")
            .setGroupInstanceId("instance-1")
            .setProtocolType("consumer")
            .setProtocols(new JoinGroupRequestData.JoinGroupRequestProtocolCollection(List.of(
                new JoinGroupRequestData.JoinGroupRequestProtocol()
                    .setName("range")
                    .setMetadata(new byte[] { 1, 2, 3, 4 })
            )))
            .setReason("member joined");
        print("join-group-v9", (short) 9, joinGroup);

        OffsetCommitRequestData offsetCommit = new OffsetCommitRequestData()
            .setGroupId("orders-consumers")
            .setGenerationIdOrMemberEpoch(12)
            .setMemberId("member-1")
            .setGroupInstanceId("instance-1")
            .setTopics(List.of(new OffsetCommitRequestData.OffsetCommitRequestTopic()
                .setTopicId(topicId)
                .setPartitions(List.of(new OffsetCommitRequestData.OffsetCommitRequestPartition()
                    .setPartitionIndex(2)
                    .setCommittedOffset(1_234)
                    .setCommittedLeaderEpoch(8)
                    .setCommittedMetadata("processed")))));
        print("offset-commit-v10", (short) 10, offsetCommit);

        FetchResponseData fetchResponse = new FetchResponseData()
            .setThrottleTimeMs(7)
            .setErrorCode((short) 0)
            .setSessionId(9)
            .setResponses(List.of(new FetchResponseData.FetchableTopicResponse()
                .setTopicId(topicId)
                .setPartitions(List.of(new FetchResponseData.PartitionData()
                    .setPartitionIndex(2)
                    .setErrorCode((short) 0)
                    .setHighWatermark(123)
                    .setLastStableOffset(120)
                    .setLogStartOffset(90)
                    .setAbortedTransactions(List.of())
                    .setPreferredReadReplica(-1)
                    .setRecords(null)))));
        print("fetch-response-v18", (short) 18, fetchResponse);

        DescribeTopicPartitionsResponseData.DescribeTopicPartitionsResponsePartition partition =
            new DescribeTopicPartitionsResponseData.DescribeTopicPartitionsResponsePartition()
                .setErrorCode((short) 0)
                .setPartitionIndex(2)
                .setLeaderId(1)
                .setLeaderEpoch(8)
                .setReplicaNodes(List.of(1, 2))
                .setIsrNodes(List.of(1))
                .setEligibleLeaderReplicas(List.of())
                .setLastKnownElr(List.of())
                .setOfflineReplicas(List.of());
        DescribeTopicPartitionsResponseData response = new DescribeTopicPartitionsResponseData()
            .setThrottleTimeMs(5)
            .setNextCursor(null);
        response.topics().add(new DescribeTopicPartitionsResponseData.DescribeTopicPartitionsResponseTopic()
            .setErrorCode((short) 0)
            .setName("orders")
            .setTopicId(topicId)
            .setIsInternal(false)
            .setPartitions(List.of(partition))
            .setTopicAuthorizedOperations(Integer.MIN_VALUE));
        print("describe-topic-partitions-response-v0", (short) 0, response);
    }
}
