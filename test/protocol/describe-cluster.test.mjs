import assert from 'node:assert/strict';
import test from 'node:test';
import {
  decodeDescribeClusterRequest,
  decodeDescribeClusterResponse,
  describeClusterApiKey,
  describeClusterBrokerEndpoint,
  describeClusterControllerEndpoint,
  describeClusterMaxVersion,
  describeClusterMinVersion,
  describeClusterAuthorizedOperationsOmitted,
  encodeDescribeClusterRequest,
  encodeDescribeClusterResponse,
} from '../../dist/protocol/describe-cluster.js';

test('DescribeCluster requests and responses cover versions 0 through 2', () => {
  assert.deepEqual([
    describeClusterApiKey, describeClusterMinVersion, describeClusterMaxVersion,
    describeClusterBrokerEndpoint, describeClusterControllerEndpoint, describeClusterAuthorizedOperationsOmitted,
  ], [60, 0, 2, 1, 2, -0x8000_0000]);

  for (const version of [0, 1, 2]) {
    const request = {
      includeClusterAuthorizedOperations: true,
      endpointType: describeClusterControllerEndpoint,
      includeFencedBrokers: true,
    };
    assert.deepEqual(decodeDescribeClusterRequest(version, encodeDescribeClusterRequest(version, request)), {
      includeClusterAuthorizedOperations: true,
      endpointType: version >= 1 ? describeClusterControllerEndpoint : describeClusterBrokerEndpoint,
      includeFencedBrokers: version >= 2,
    });

    const response = {
      throttleTimeMs: 4, errorCode: 0, errorMessage: null,
      endpointType: describeClusterControllerEndpoint,
      clusterId: 'cluster-a', controllerId: 2,
      brokers: [
        { brokerId: 1, host: 'broker-a', port: 9092, rack: 'rack-a', isFenced: false },
        { brokerId: 2, host: 'broker-b', port: 9093, rack: null, isFenced: true },
      ],
      clusterAuthorizedOperations: 17,
    };
    const decoded = decodeDescribeClusterResponse(version, encodeDescribeClusterResponse(version, response));
    assert.equal(decoded.errorMessage, null);
    assert.equal(decoded.endpointType, version >= 1 ? describeClusterControllerEndpoint : undefined);
    assert.equal(decoded.clusterId, 'cluster-a');
    assert.equal(decoded.brokers[0]?.rack, 'rack-a');
    assert.equal(decoded.brokers[0]?.isFenced, version >= 2 ? false : undefined);
    assert.equal(decoded.brokers[1]?.isFenced, version >= 2 ? true : undefined);
  }
  assert.deepEqual(decodeDescribeClusterRequest(0, encodeDescribeClusterRequest(0)), {
    includeClusterAuthorizedOperations: false,
    endpointType: describeClusterBrokerEndpoint,
    includeFencedBrokers: false,
  });
});

test('DescribeCluster codecs validate versions and endpoint INT8 values', () => {
  assert.throws(() => encodeDescribeClusterRequest(-1), /not supported/);
  assert.throws(() => encodeDescribeClusterRequest(3), /not supported/);
  assert.throws(() => decodeDescribeClusterRequest(3, new Uint8Array()), /not supported/);
  assert.throws(() => encodeDescribeClusterResponse(3, {
    throttleTimeMs: 0, errorCode: 0, errorMessage: null, clusterId: '', controllerId: -1,
    brokers: [], clusterAuthorizedOperations: -1,
  }), /not supported/);
  assert.throws(() => encodeDescribeClusterRequest(1, { endpointType: -129 }), /INT8/);
  assert.throws(() => encodeDescribeClusterRequest(1, { endpointType: 128 }), /INT8/);
  assert.throws(() => encodeDescribeClusterRequest(1, { endpointType: 1.5 }), /INT8/);
  assert.throws(() => encodeDescribeClusterResponse(1, {
    throttleTimeMs: 0, errorCode: 0, errorMessage: null, endpointType: 128,
    clusterId: '', controllerId: -1, brokers: [], clusterAuthorizedOperations: -1,
  }), /INT8/);
});
