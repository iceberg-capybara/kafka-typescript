import assert from 'node:assert/strict';
import test from 'node:test';
import {
  decodeAlterConfigsRequest, decodeAlterConfigsResponse,
  decodeDescribeConfigsRequest, decodeDescribeConfigsResponse,
  decodeIncrementalAlterConfigsRequest, decodeIncrementalAlterConfigsResponse,
  encodeAlterConfigsRequest, encodeAlterConfigsResponse,
  encodeDescribeConfigsRequest, encodeDescribeConfigsResponse,
  encodeIncrementalAlterConfigsRequest, encodeIncrementalAlterConfigsResponse,
} from '../../dist/protocol/configs.js';

test('AlterConfigs codecs round trip classic and flexible request/response schemas', () => {
  const request = {
    resources: [{ resourceType: 2, resourceName: 'orders', configs: [
      { name: 'cleanup.policy', value: 'compact' }, { name: 'retention.ms', value: null },
    ] }],
    validateOnly: true,
  };
  const response = {
    throttleTimeMs: 4,
    responses: [{ errorCode: 0, errorMessage: null, resourceType: 2, resourceName: 'orders' }],
  };
  for (const version of [0, 1, 2]) {
    assert.deepEqual(decodeAlterConfigsRequest(version, encodeAlterConfigsRequest(version, request)), request);
    assert.deepEqual(decodeAlterConfigsResponse(version, encodeAlterConfigsResponse(version, response)), response);
  }
});

test('DescribeConfigs codecs handle nullable keys, synonyms, and documentation by version', () => {
  for (const version of [1, 2, 3, 4]) {
    const request = {
      resources: [{ resourceType: 2, resourceName: 'orders', configurationKeys: version % 2 ? null : ['cleanup.policy'] }],
      includeSynonyms: true, includeDocumentation: true,
    };
    const expectedRequest = {
      ...request,
      includeDocumentation: version >= 3,
    };
    assert.deepEqual(decodeDescribeConfigsRequest(version, encodeDescribeConfigsRequest(version, request)), expectedRequest);
    const config = {
      name: 'cleanup.policy', value: 'compact', readOnly: false, configSource: 1, isSensitive: false,
      synonyms: [{ name: 'cleanup.policy', value: 'delete', source: 0 }],
      configType: version >= 3 ? 1 : 0,
      documentation: version >= 3 ? 'Compaction mode' : null,
    };
    const response = {
      throttleTimeMs: 3,
      results: [{ errorCode: 0, errorMessage: null, resourceType: 2, resourceName: 'orders', configs: [config] }],
    };
    assert.deepEqual(decodeDescribeConfigsResponse(version, encodeDescribeConfigsResponse(version, response)), response);
  }
  assert.throws(() => encodeDescribeConfigsRequest(0, { resources: [], includeSynonyms: false, includeDocumentation: false }), /not supported/);
});

test('IncrementalAlterConfigs codecs round trip classic and flexible values', () => {
  const request = {
    resources: [{ resourceType: 4, resourceName: '1', configs: [
      { name: 'log.retention.hours', operation: 0, value: '24' },
      { name: 'log.cleaner.enable', operation: 1, value: null },
    ] }],
    validateOnly: false,
  };
  const response = {
    throttleTimeMs: 5,
    responses: [{ errorCode: 0, errorMessage: null, resourceType: 4, resourceName: '1' }],
  };
  for (const version of [0, 1]) {
    assert.deepEqual(
      decodeIncrementalAlterConfigsRequest(version, encodeIncrementalAlterConfigsRequest(version, request)), request,
    );
    assert.deepEqual(
      decodeIncrementalAlterConfigsResponse(version, encodeIncrementalAlterConfigsResponse(version, response)), response,
    );
  }
  assert.throws(() => encodeIncrementalAlterConfigsRequest(2, request), /not supported/);
});
