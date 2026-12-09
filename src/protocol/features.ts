export interface KafkaFeatureCapability {
  readonly name: string;
  readonly minSupportedVersion: number;
  readonly maxSupportedVersion: number;
  readonly finalizedVersion: number;
}

export interface KafkaApiVersionsFeatureState {
  readonly supportedFeatures: readonly {
    readonly name: string;
    readonly minVersion: number;
    readonly maxVersion: number;
  }[];
  readonly finalizedFeatures: readonly {
    readonly name: string;
    readonly minVersionLevel: number;
    readonly maxVersionLevel: number;
  }[];
  readonly finalizedFeaturesEpoch: bigint;
  readonly zkMigrationReady: boolean;
}

export const kafka44FeatureCapabilities = [
  { name: 'metadata.version', minSupportedVersion: 1, maxSupportedVersion: 33, finalizedVersion: 33 },
  { name: 'kraft.version', minSupportedVersion: 1, maxSupportedVersion: 1, finalizedVersion: 1 },
  { name: 'eligible.leader.replicas.version', minSupportedVersion: 0, maxSupportedVersion: 1, finalizedVersion: 1 },
  { name: 'group.version', minSupportedVersion: 0, maxSupportedVersion: 1, finalizedVersion: 1 },
  { name: 'share.version', minSupportedVersion: 0, maxSupportedVersion: 2, finalizedVersion: 2 },
  { name: 'streams.version', minSupportedVersion: 0, maxSupportedVersion: 1, finalizedVersion: 1 },
  { name: 'transaction.version', minSupportedVersion: 0, maxSupportedVersion: 2, finalizedVersion: 2 },
] as const satisfies readonly KafkaFeatureCapability[];

export const kafka44FinalizedFeatureLevels = kafka44FeatureCapabilities.map(({ name, finalizedVersion }) =>
  [name, finalizedVersion] as const);

export const kafka44SnapshotFeatureLevels = kafka44FinalizedFeatureLevels.filter(([name]) => name !== 'kraft.version');

export const kafka44BootstrapFeatureLevels = kafka44SnapshotFeatureLevels.filter(([name]) =>
  name !== 'metadata.version');

export const kafka44FeatureCapabilityMap: ReadonlyMap<string, number> = new Map(kafka44FinalizedFeatureLevels);

export const kafka44ApiVersionsFeatureState: KafkaApiVersionsFeatureState = {
  supportedFeatures: kafka44FeatureCapabilities.map(({ name, minSupportedVersion, maxSupportedVersion }) => ({
    name,
    minVersion: minSupportedVersion,
    maxVersion: maxSupportedVersion,
  })),
  finalizedFeatures: kafka44FinalizedFeatureLevels.map(([name, versionLevel]) => ({
    name,
    minVersionLevel: versionLevel,
    maxVersionLevel: versionLevel,
  })),
  finalizedFeaturesEpoch: 0n,
  zkMigrationReady: false,
};
