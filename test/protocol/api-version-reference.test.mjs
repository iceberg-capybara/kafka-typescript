import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import { brokerApiVersions, controllerApiVersions } from '../../dist/broker/protocol.js';
import { produceApiKey, produceApiVersion } from '../../dist/protocol/produce.js';

const reference = JSON.parse(await readFile(
  new URL('../fixtures/kafka-4.4.0-api-schemas.json', import.meta.url),
  'utf8',
));

function parseVersionRanges(specification) {
  return specification.split(',').map((part) => {
    const match = /^(\d+)(?:-(\d+)|\+)?$/u.exec(part.trim());
    assert.ok(match, 'Kafka schema contains an unsupported version range: ' + specification);
    let maximum = Number(match[1]);
    if (match[2]) {
      maximum = Number(match[2]);
    } else if (match[0].endsWith('+')) {
      maximum = Number.MAX_SAFE_INTEGER;
    }
    return [Number(match[1]), maximum];
  });
}

function isVersionSupported(ranges, version) {
  return ranges.some(([minimum, maximum]) => version >= minimum && version <= maximum);
}

function assertAdvertisedRangesMatchSchema(listener, advertisements, schemasByKey) {
  const seen = new Set();

  for (const advertisement of advertisements) {
    assert.ok(!seen.has(advertisement.apiKey), listener + ' listener repeats API key ' + advertisement.apiKey);
    seen.add(advertisement.apiKey);
    const schema = schemasByKey.get(advertisement.apiKey);
    assert.ok(schema, listener + ' listener advertises API key absent from Apache Kafka 4.4.0');
    if (schema.listeners) {
      assert.ok(schema.listeners.includes(listener), schema.name + ' is not available on the ' + listener + ' listener');
    }

    const requestRanges = parseVersionRanges(schema.requestValidVersions);
    const responseRanges = parseVersionRanges(schema.responseValidVersions);
    const minimumToCheck = listener === 'broker' && advertisement.apiKey === produceApiKey
      ? produceApiVersion
      : advertisement.minVersion;
    if (listener === 'broker' && advertisement.apiKey === produceApiKey) {
      assert.equal(advertisement.minVersion, 0);
    }
    for (let version = minimumToCheck; version <= advertisement.maxVersion; version += 1) {
      assert.ok(
        isVersionSupported(requestRanges, version) && isVersionSupported(responseRanges, version),
        schema.name + ' advertises protocol version ' + version + ' outside Apache Kafka ' +
          reference.release + ' request/response validVersions ' + schema.requestValidVersions +
          '/' + schema.responseValidVersions,
      );
    }
  }
}

test('broker API version ranges are within Apache Kafka 4.4.0 schemas', () => {
  assert.equal(reference.source, 'Apache Kafka');
  assert.equal(reference.release, '4.4.0');
  assert.equal(reference.revision, '1156b2752aaa28eafc0b4c4d387e63356793268d');
  const schemasByKey = new Map(reference.apiSchemas.map((schema) => [schema.apiKey, schema]));
  assert.equal(schemasByKey.size, reference.apiSchemas.length);

  assertAdvertisedRangesMatchSchema('broker', brokerApiVersions, schemasByKey);
  assertAdvertisedRangesMatchSchema('controller', controllerApiVersions, schemasByKey);
});
