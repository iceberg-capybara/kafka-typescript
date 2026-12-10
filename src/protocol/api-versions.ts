import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';
import { decodeResponseBody, encodeRequestFrame } from './frame.js';

export const apiVersionsKey = 18;

export interface KafkaApiVersion {
  readonly apiKey: number;
  readonly minVersion: number;
  readonly maxVersion: number;
}

export interface ApiVersionRange {
  readonly minimum: number;
  readonly maximum: number;
}

export interface KafkaSupportedFeature {
  readonly name: string;
  readonly minVersion: number;
  readonly maxVersion: number;
}

export interface KafkaFinalizedFeature {
  readonly name: string;
  readonly maxVersionLevel: number;
  readonly minVersionLevel: number;
}

export interface KafkaApiVersionsResponse {
  readonly errorCode: number;
  readonly versions: readonly KafkaApiVersion[];
  readonly supportedFeatures: readonly KafkaSupportedFeature[];
  readonly finalizedFeaturesEpoch: bigint;
  readonly finalizedFeatures: readonly KafkaFinalizedFeature[];
  readonly zkMigrationReady: boolean;
}

export function encodeApiVersionsRequest(
  correlationId: number,
  clientId: string | null = 'kafka-typescript',
): Uint8Array {
  return encodeRequestFrame({
    apiKey: apiVersionsKey,
    apiVersion: 0,
    correlationId,
    clientId,
    headerVersion: 1,
  }, new Uint8Array(0));
}

export function decodeApiVersionsResponse(
  frame: Uint8Array,
  expectedCorrelationId: number,
): readonly KafkaApiVersion[] {
  const body = decodeResponseBody(frame, expectedCorrelationId, 0);
  return decodeApiVersionsBody(body);
}

export function decodeApiVersionsBody(body: Uint8Array): readonly KafkaApiVersion[] {
  const decoder = new KafkaDecoder(body);
  const errorCode = decoder.readInt16();
  const versions = decoder.readArray((input) => ({
    apiKey: input.readInt16(),
    minVersion: input.readInt16(),
    maxVersion: input.readInt16(),
  }));
  decoder.expectEnd('ApiVersions response');
  if (errorCode !== 0) {
    throw new KafkaProtocolError(`Kafka ApiVersions request failed with error code ${errorCode}`);
  }
  if (!versions) {
    throw new KafkaProtocolError('ApiVersions response has a null API version list');
  }
  const seen = new Set<number>();
  for (const version of versions) {
    if (version.apiKey < 0 || version.minVersion < 0 || version.maxVersion < version.minVersion) {
      throw new KafkaProtocolError('ApiVersions response contains an invalid API version range');
    }
    if (seen.has(version.apiKey)) {
      throw new KafkaProtocolError(`ApiVersions response repeats API key ${version.apiKey}`);
    }
    seen.add(version.apiKey);
  }
  return versions;
}

export function encodeApiVersionsRequestBodyV3(): Uint8Array {
  return new KafkaEncoder()
    .writeCompactString('kafka-typescript')
    .writeCompactString('0.1.0')
    .writeTaggedFields()
    .toUint8Array();
}

export function decodeApiVersionsResponseBody(
  apiVersion: number,
  body: Uint8Array,
): KafkaApiVersionsResponse {
  if (!Number.isInteger(apiVersion) || apiVersion < 0 || apiVersion > 5) {
    throw new KafkaProtocolError(`ApiVersions response version ${apiVersion} is not supported`);
  }
  const decoder = new KafkaDecoder(body);
  const errorCode = decoder.readInt16();
  const readVersion = (input: KafkaDecoder): KafkaApiVersion => {
    const version = {
      apiKey: input.readInt16(),
      minVersion: input.readInt16(),
      maxVersion: input.readInt16(),
    };
    if (apiVersion >= 3) {
      input.readTaggedFields();
    }
    return version;
  };
  const versions = apiVersion >= 3
    ? decoder.readCompactArray(readVersion)
    : decoder.readArray(readVersion);
  if (versions === null) {
    throw new KafkaProtocolError('ApiVersions response has a null API version list');
  }
  if (apiVersion >= 1) {
    decoder.readInt32();
  }
  const supportedFeatures: KafkaSupportedFeature[] = [];
  let finalizedFeaturesEpoch = -1n;
  const finalizedFeatures: KafkaFinalizedFeature[] = [];
  let zkMigrationReady = false;
  if (apiVersion >= 3) {
    const taggedFields = decoder.readTaggedFields();
    const featureBytes = taggedFields.get(0);
    if (featureBytes) {
      const featureDecoder = new KafkaDecoder(featureBytes);
      const features = featureDecoder.readCompactArray((input) => {
        const feature = {
          name: input.readCompactString(),
          minVersion: input.readInt16(),
          maxVersion: input.readInt16(),
        };
        input.readTaggedFields();
        return feature;
      });
      featureDecoder.expectEnd('ApiVersions supported features');
      if (features === null) {
        throw new KafkaProtocolError('ApiVersions response has a null supported feature list');
      }
      for (const feature of features) {
        supportedFeatures.push(feature);
      }
    }
    const finalizedFeaturesEpochBytes = taggedFields.get(1);
    if (finalizedFeaturesEpochBytes) {
      const epochDecoder = new KafkaDecoder(finalizedFeaturesEpochBytes);
      finalizedFeaturesEpoch = epochDecoder.readInt64();
      epochDecoder.expectEnd('ApiVersions finalized features epoch');
    }
    const finalizedFeatureBytes = taggedFields.get(2);
    if (finalizedFeatureBytes) {
      const featureDecoder = new KafkaDecoder(finalizedFeatureBytes);
      const features = featureDecoder.readCompactArray((input) => {
        const feature = {
          name: input.readCompactString(),
          maxVersionLevel: input.readInt16(),
          minVersionLevel: input.readInt16(),
        };
        input.readTaggedFields();
        return feature;
      });
      featureDecoder.expectEnd('ApiVersions finalized features');
      if (features === null) {
        throw new KafkaProtocolError('ApiVersions response has a null finalized feature list');
      }
      for (const feature of features) {
        finalizedFeatures.push(feature);
      }
    }
    const migrationReadyBytes = taggedFields.get(3);
    if (migrationReadyBytes) {
      const migrationDecoder = new KafkaDecoder(migrationReadyBytes);
      zkMigrationReady = migrationDecoder.readBoolean();
      migrationDecoder.expectEnd('ApiVersions ZooKeeper migration readiness');
    }
  }
  decoder.expectEnd(`ApiVersions v${apiVersion} response`);
  if (errorCode !== 0) {
    throw new KafkaProtocolError(`Kafka ApiVersions request failed with error code ${errorCode}`);
  }
  for (const version of versions) {
    if (version.apiKey < 0 || version.minVersion < 0 || version.maxVersion < version.minVersion) {
      throw new KafkaProtocolError('ApiVersions response contains an invalid API version range');
    }
  }
  for (const feature of supportedFeatures) {
    if (!feature.name || feature.minVersion < 0 || feature.maxVersion < feature.minVersion) {
      throw new KafkaProtocolError('ApiVersions response contains an invalid supported feature range');
    }
  }
  if (finalizedFeaturesEpoch < -1n) {
    throw new KafkaProtocolError('ApiVersions response contains an invalid finalized features epoch');
  }
  for (const feature of finalizedFeatures) {
    if (!feature.name || feature.minVersionLevel < 0 || feature.maxVersionLevel < feature.minVersionLevel) {
      throw new KafkaProtocolError('ApiVersions response contains an invalid finalized feature range');
    }
  }
  return { errorCode, versions, supportedFeatures, finalizedFeaturesEpoch, finalizedFeatures, zkMigrationReady };
}

export function negotiateApiVersion(
  brokerVersions: readonly KafkaApiVersion[],
  apiKey: number,
  clientRange: ApiVersionRange,
): number {
  if (clientRange.minimum < 0 || clientRange.maximum < clientRange.minimum) {
    throw new KafkaProtocolError('Client API version range is invalid');
  }
  const brokerRange = brokerVersions.find((version) => version.apiKey === apiKey);
  if (!brokerRange) {
    throw new KafkaProtocolError(`Kafka broker does not support API key ${apiKey}`);
  }
  const minimum = Math.max(clientRange.minimum, brokerRange.minVersion);
  const maximum = Math.min(clientRange.maximum, brokerRange.maxVersion);
  if (maximum < minimum) {
    throw new KafkaProtocolError(`Kafka API key ${apiKey} has no mutually supported version`);
  }
  return maximum;
}
