export const brokerNotAvailable = 8;
export const brokerIdNotRegistered = 102;
export const corruptMessage = 2;
export const clusterAuthorizationFailed = 31;
export const concurrentTransactions = 51;
export const coordinatorLoadInProgress = 14;
export const controllerIdNotRegistered = 136;
export const coordinatorNotAvailable = 15;
export const delegationTokenAuthDisabled = 61;
export const delegationTokenAuthorizationFailed = 65;
export const delegationTokenExpired = 66;
export const delegationTokenNotFound = 62;
export const delegationTokenOwnerMismatch = 63;
export const delegationTokenRequestNotAllowed = 64;
export const duplicateBrokerRegistration = 101;
export const duplicateResource = 92;
export const duplicateSequenceNumber = 46;
export const duplicateVoter = 126;
export const electionNotNeeded = 84;
export const eligibleLeadersNotAvailable = 83;
export const featureUpdateFailed = 96;
export const fencedInstanceId = 82;
export const fencedLeaderEpoch = 74;
export const fencedMemberEpoch = 110;
export const fencedStateEpoch = 124;
export const fetchSessionIdNotFound = 70;
export const groupAuthorizationFailed = 30;
export const groupDeletionFailed = 134;
export const groupIdNotFound = 69;
export const groupMaxSizeReached = 81;
export const groupSubscribedToTopic = 86;
export const illegalGeneration = 22;
export const illegalSaslState = 34;
export const ineligibleReplica = 107;
export const inconsistentClusterId = 104;
export const inconsistentGroupProtocol = 23;
export const invalidCommitOffsetSize = 28;
export const invalidConfig = 40;
export const invalidGroupId = 24;
export const invalidPartitions = 37;
export const invalidPrincipalType = 67;
export const invalidProducerEpoch = 47;
export const invalidProducerIdMapping = 49;
export const invalidRecord = 87;
export const invalidRecordState = 121;
export const invalidRegistration = 119;
export const invalidRegularExpression = 128;
export const invalidReplicaAssignment = 39;
export const invalidReplicationFactor = 38;
export const invalidRequest = 42;
export const invalidSessionTimeout = 26;
export const invalidShareSessionEpoch = 123;
export const invalidTopic = 17;
export const invalidTransactionState = 48;
export const invalidTransactionTimeout = 50;
export const invalidUpdateVersion = 95;
export const invalidVoterKey = 125;
export const kafkaStorageError = 56;
export const leaderNotAvailable = 5;
export const memberIdRequired = 79;
export const messageTooLarge = 10;
export const mismatchedEndpointType = 114;
export const networkException = 13;
export const unknownServerError = -1;
export const newLeaderElected = 108;
export const noReassignmentInProgress = 85;
export const notController = 41;
export const notCoordinator = 16;
export const notEnoughReplicas = 19;
export const notEnoughReplicasAfterAppend = 20;
export const notLeaderOrFollower = 6;
export const nonEmptyGroup = 68;
export const offsetMetadataTooLarge = 12;
export const offsetMovedToTieredStorage = 109;
export const offsetNotAvailable = 78;
export const offsetOutOfRange = 1;
export const operationNotAttempted = 55;
export const outOfOrderSequenceNumber = 45;
export const policyViolation = 44;
export const preferredLeaderNotAvailable = 80;
export const producerFenced = 90;
export const rebalanceInProgress = 27;
export const rebootstrapRequired = 129;
export const replicaNotAvailable = 9;
export const requestTimedOut = 7;
export const resourceNotFound = 91;
export const saslAuthenticationFailed = 58;
export const shareSessionLimitReached = 133;
export const shareSessionNotFound = 122;
export const staleBrokerEpoch = 77;
export const streamsTopologyDescriptionUpdateFailed = 135;
export const telemetryTooLarge = 118;
export const throttlingQuotaExceeded = 89;
export const topicAlreadyExists = 36;
export const topicAuthorizationFailed = 29;
export const transactionalIdAuthorizationFailed = 53;
export const transactionalIdNotFound = 105;
export const transactionCoordinatorFenced = 52;
export const unknownLeaderEpoch = 75;
export const unknownMemberId = 25;
export const unknownSubscriptionId = 117;
export const unknownTopicId = 100;
export const unknownTopicOrPartition = 3;
export const unacceptableCredential = 93;
export const unsupportedAssignor = 112;
export const unsupportedCompressionType = 76;
export const unsupportedEndpointType = 115;
export const unsupportedForMessageFormat = 43;
export const unsupportedSaslMechanism = 33;
export const unsupportedVersion = 35;
export const unreleasedInstanceId = 111;
export const unstableOffsetCommit = 88;
export const voterNotFound = 127;

export const reassignmentInProgress = 60;
export const staleMemberEpoch = 113;
export const transactionAbortable = 120;

export const kafkaErrorNames: ReadonlyMap<number, string> = new Map([
  [unknownServerError, 'UNKNOWN_SERVER_ERROR'],
  [offsetOutOfRange, 'OFFSET_OUT_OF_RANGE'],
  [corruptMessage, 'CORRUPT_MESSAGE'],
  [unknownTopicOrPartition, 'UNKNOWN_TOPIC_OR_PARTITION'],
  [leaderNotAvailable, 'LEADER_NOT_AVAILABLE'],
  [notLeaderOrFollower, 'NOT_LEADER_OR_FOLLOWER'],
  [requestTimedOut, 'REQUEST_TIMED_OUT'],
  [brokerNotAvailable, 'BROKER_NOT_AVAILABLE'],
  [replicaNotAvailable, 'REPLICA_NOT_AVAILABLE'],
  [messageTooLarge, 'MESSAGE_TOO_LARGE'],
  [offsetMetadataTooLarge, 'OFFSET_METADATA_TOO_LARGE'],
  [operationNotAttempted, 'OPERATION_NOT_ATTEMPTED'],
  [networkException, 'NETWORK_EXCEPTION'],
  [coordinatorLoadInProgress, 'COORDINATOR_LOAD_IN_PROGRESS'],
  [coordinatorNotAvailable, 'COORDINATOR_NOT_AVAILABLE'],
  [notCoordinator, 'NOT_COORDINATOR'],
  [invalidTopic, 'INVALID_TOPIC_EXCEPTION'],
  [notEnoughReplicas, 'NOT_ENOUGH_REPLICAS'],
  [notEnoughReplicasAfterAppend, 'NOT_ENOUGH_REPLICAS_AFTER_APPEND'],
  [illegalGeneration, 'ILLEGAL_GENERATION'],
  [invalidGroupId, 'INVALID_GROUP_ID'],
  [topicAuthorizationFailed, 'TOPIC_AUTHORIZATION_FAILED'],
  [clusterAuthorizationFailed, 'CLUSTER_AUTHORIZATION_FAILED'],
  [invalidReplicationFactor, 'INVALID_REPLICATION_FACTOR'],
  [invalidReplicaAssignment, 'INVALID_REPLICA_ASSIGNMENT'],
  [notController, 'NOT_CONTROLLER'],
  [invalidRequest, 'INVALID_REQUEST'],
  [reassignmentInProgress, 'REASSIGNMENT_IN_PROGRESS'],
  [preferredLeaderNotAvailable, 'PREFERRED_LEADER_NOT_AVAILABLE'],
  [eligibleLeadersNotAvailable, 'ELIGIBLE_LEADERS_NOT_AVAILABLE'],
  [electionNotNeeded, 'ELECTION_NOT_NEEDED'],
  [noReassignmentInProgress, 'NO_REASSIGNMENT_IN_PROGRESS'],
  [newLeaderElected, 'NEW_LEADER_ELECTED'],
  [brokerIdNotRegistered, 'BROKER_ID_NOT_REGISTERED'],
  [nonEmptyGroup, 'NON_EMPTY_GROUP'],
  [groupIdNotFound, 'GROUP_ID_NOT_FOUND'],
  [groupSubscribedToTopic, 'GROUP_SUBSCRIBED_TO_TOPIC'],
  [policyViolation, 'POLICY_VIOLATION'],
  [outOfOrderSequenceNumber, 'OUT_OF_ORDER_SEQUENCE_NUMBER'],
  [duplicateSequenceNumber, 'DUPLICATE_SEQUENCE_NUMBER'],
  [invalidProducerEpoch, 'INVALID_PRODUCER_EPOCH'],
  [invalidTransactionState, 'INVALID_TXN_STATE'],
  [transactionalIdAuthorizationFailed, 'TRANSACTIONAL_ID_AUTHORIZATION_FAILED'],
  [invalidTransactionTimeout, 'INVALID_TRANSACTION_TIMEOUT'],
  [concurrentTransactions, 'CONCURRENT_TRANSACTIONS'],
  [kafkaStorageError, 'KAFKA_STORAGE_ERROR'],
  [unsupportedSaslMechanism, 'UNSUPPORTED_SASL_MECHANISM'],
  [illegalSaslState, 'ILLEGAL_SASL_STATE'],
  [unsupportedVersion, 'UNSUPPORTED_VERSION'],
  [saslAuthenticationFailed, 'SASL_AUTHENTICATION_FAILED'],
  [delegationTokenAuthDisabled, 'DELEGATION_TOKEN_AUTH_DISABLED'],
  [delegationTokenNotFound, 'DELEGATION_TOKEN_NOT_FOUND'],
  [delegationTokenOwnerMismatch, 'DELEGATION_TOKEN_OWNER_MISMATCH'],
  [delegationTokenRequestNotAllowed, 'DELEGATION_TOKEN_REQUEST_NOT_ALLOWED'],
  [delegationTokenAuthorizationFailed, 'DELEGATION_TOKEN_AUTHORIZATION_FAILED'],
  [delegationTokenExpired, 'DELEGATION_TOKEN_EXPIRED'],
  [invalidPrincipalType, 'INVALID_PRINCIPAL_TYPE'],
  [resourceNotFound, 'RESOURCE_NOT_FOUND'],
  [transactionalIdNotFound, 'TRANSACTIONAL_ID_NOT_FOUND'],
  [duplicateResource, 'DUPLICATE_RESOURCE'],
  [unacceptableCredential, 'UNACCEPTABLE_CREDENTIAL'],
  [invalidUpdateVersion, 'INVALID_UPDATE_VERSION'],
  [featureUpdateFailed, 'FEATURE_UPDATE_FAILED'],
  [producerFenced, 'PRODUCER_FENCED'],
  [transactionAbortable, 'TRANSACTION_ABORTABLE'],
  [unknownTopicId, 'UNKNOWN_TOPIC_ID'],
  [fencedMemberEpoch, 'FENCED_MEMBER_EPOCH'],
  [unreleasedInstanceId, 'UNRELEASED_INSTANCE_ID'],
  [unsupportedAssignor, 'UNSUPPORTED_ASSIGNOR'],
  [staleMemberEpoch, 'STALE_MEMBER_EPOCH'],
  [mismatchedEndpointType, 'MISMATCHED_ENDPOINT_TYPE'],
  [unsupportedEndpointType, 'UNSUPPORTED_ENDPOINT_TYPE'],
  [invalidRegularExpression, 'INVALID_REGULAR_EXPRESSION'],
  [offsetMovedToTieredStorage, 'OFFSET_MOVED_TO_TIERED_STORAGE'],
  [duplicateVoter, 'DUPLICATE_VOTER'],
  [voterNotFound, 'VOTER_NOT_FOUND'],
  [controllerIdNotRegistered, 'CONTROLLER_ID_NOT_REGISTERED'],
]);

export function kafkaErrorMessage(errorCode: number): string {
  switch (errorCode) {
    case unknownServerError:
      return 'The server experienced an unexpected error when processing the request.';
    case offsetOutOfRange:
      return 'The requested offset is not within the range of offsets maintained by the server.';
    case unknownTopicOrPartition:
      return 'This server does not host this topic-partition.';
    case leaderNotAvailable:
      return 'There is no leader for this topic-partition as we are in the middle of a leadership election.';
    case notLeaderOrFollower:
      return 'For requests intended only for the leader, this error indicates that the broker is not the current leader. ' +
        'For requests intended for any replica, this error indicates that the broker is not a replica of the topic partition.';
    case requestTimedOut:
      return 'The request timed out.';
    case brokerNotAvailable:
      return 'The broker is not available.';
    case replicaNotAvailable:
      return 'The replica is not available for the requested topic-partition. Produce/Fetch requests and other requests ' +
        'intended only for the leader or follower return NOT_LEADER_OR_FOLLOWER if the broker is not a replica of the topic-partition.';
    case networkException:
      return 'The server disconnected before a response was received.';
    case coordinatorNotAvailable:
      return 'The coordinator is not available.';
    case invalidGroupId:
      return 'The group id is invalid.';
    case topicAuthorizationFailed:
      return 'Topic authorization failed.';
    case groupAuthorizationFailed:
      return 'Group authorization failed.';
    case invalidRequest:
      return 'This most likely occurs because of the request being malformed by the client library or the message was sent to an incompatible broker. See the broker logs for more details.';
    case clusterAuthorizationFailed:
      return 'Cluster authorization failed.';
    case unsupportedForMessageFormat:
      return 'The message format version on the broker does not support the request.';
    case kafkaStorageError:
      return 'Disk error when trying to access log file on the disk.';
    case nonEmptyGroup:
      return 'The group is not empty.';
    case groupIdNotFound:
      return 'The group id does not exist.';
    case fencedLeaderEpoch:
      return 'The leader epoch in the request is older than the epoch on the broker.';
    case unknownLeaderEpoch:
      return 'The leader epoch in the request is newer than the epoch on the broker.';
    case offsetNotAvailable:
      return 'The leader high watermark has not caught up from a recent leader election so the offsets cannot be guaranteed to be monotonically increasing.';
    case offsetMovedToTieredStorage:
      return 'The requested offset is moved to tiered storage.';
    default:
      return 'The server experienced an unexpected error when processing the request.';
  }
}
