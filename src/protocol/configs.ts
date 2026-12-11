import { KafkaProtocolError } from '../errors.js';
import { KafkaDecoder, KafkaEncoder } from './codec.js';

export const describeConfigsApiKey = 32;
export const describeConfigsMinVersion = 1;
export const describeConfigsMaxVersion = 4;
export const alterConfigsApiKey = 33;
export const alterConfigsMinVersion = 0;
export const alterConfigsMaxVersion = 2;
export const incrementalAlterConfigsApiKey = 44;
export const incrementalAlterConfigsMinVersion = 0;
export const incrementalAlterConfigsMaxVersion = 1;

function readConfigNullableString(decoder: KafkaDecoder, flexible: boolean): string | null {
  if (flexible) {
    return decoder.readCompactNullableString();
  }
  return decoder.readNullableString();
}

export interface KafkaDescribeConfigsRequest {
  readonly resources: readonly {
    readonly resourceType: number;
    readonly resourceName: string;
    readonly configurationKeys: readonly string[] | null;
  }[];
  readonly includeSynonyms: boolean;
  readonly includeDocumentation: boolean;
}

export interface KafkaDescribeConfigsResponseConfig {
  readonly name: string;
  readonly value: string | null;
  readonly readOnly: boolean;
  readonly configSource: number;
  readonly isSensitive: boolean;
  readonly synonyms: readonly {
    readonly name: string;
    readonly value: string | null;
    readonly source: number;
  }[];
  readonly configType: number;
  readonly documentation: string | null;
}

export interface KafkaDescribeConfigsResponse {
  readonly throttleTimeMs: number;
  readonly results: readonly {
    readonly errorCode: number;
    readonly errorMessage: string | null;
    readonly resourceType: number;
    readonly resourceName: string;
    readonly configs: readonly KafkaDescribeConfigsResponseConfig[];
  }[];
}

export interface KafkaIncrementalAlterConfigsRequest {
  readonly resources: readonly {
    readonly resourceType: number;
    readonly resourceName: string;
    readonly configs: readonly {
      readonly name: string;
      readonly operation: number;
      readonly value: string | null;
    }[];
  }[];
  readonly validateOnly: boolean;
}

export interface KafkaIncrementalAlterConfigsResponse {
  readonly throttleTimeMs: number;
  readonly responses: readonly {
    readonly errorCode: number;
    readonly errorMessage: string | null;
    readonly resourceType: number;
    readonly resourceName: string;
  }[];
}

export interface KafkaAlterConfigsRequest {
  readonly resources: readonly {
    readonly resourceType: number;
    readonly resourceName: string;
    readonly configs: readonly { readonly name: string; readonly value: string | null }[];
  }[];
  readonly validateOnly: boolean;
}

export interface KafkaAlterConfigsResponse {
  readonly throttleTimeMs: number;
  readonly responses: readonly {
    readonly errorCode: number;
    readonly errorMessage: string | null;
    readonly resourceType: number;
    readonly resourceName: string;
  }[];
}

function assertVersion(version: number, minimum: number, maximum: number, api: string): void {
  if (!Number.isInteger(version) || version < minimum || version > maximum) {
    throw new KafkaProtocolError(`${api} API version ${version} is not supported`);
  }
}

function readRequiredArray<Value>(
  input: KafkaDecoder,
  flexible: boolean,
  readValue: (input: KafkaDecoder) => Value,
): Value[] {
  return flexible ? input.readCompactArray(readValue) : input.readArray(readValue);
}

function readNullableArray<Value>(
  input: KafkaDecoder,
  flexible: boolean,
  readValue: (input: KafkaDecoder) => Value,
): Value[] | null {
  return flexible
    ? input.readCompactArray(readValue, true)
    : input.readArray(readValue, true);
}

export function decodeAlterConfigsRequest(version: number, body: Uint8Array): KafkaAlterConfigsRequest {
  assertVersion(version, alterConfigsMinVersion, alterConfigsMaxVersion, 'AlterConfigs');
  const flexible = version >= 2;
  const decoder = new KafkaDecoder(body);
  const resources = readRequiredArray(decoder, flexible, (input) => {
    const resourceType = input.readInt8();
    const resourceName = flexible ? input.readCompactString() : input.readString();
    const configs = readRequiredArray(input, flexible, (configInput) => {
      const name = flexible ? configInput.readCompactString() : configInput.readString();
      const value = flexible ? configInput.readCompactNullableString() : configInput.readNullableString();
      if (flexible) {
        configInput.readTaggedFields();
      }
      return { name, value };
    });
    if (flexible) {
      input.readTaggedFields();
    }
    return { resourceType, resourceName, configs };
  });
  const validateOnly = decoder.readBoolean();
  if (flexible) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`AlterConfigs v${version} request`);
  return { resources, validateOnly };
}

export function encodeAlterConfigsRequest(version: number, request: KafkaAlterConfigsRequest): Uint8Array {
  assertVersion(version, alterConfigsMinVersion, alterConfigsMaxVersion, 'AlterConfigs');
  const flexible = version >= 2;
  const encoder = new KafkaEncoder();
  const writeResource = (resource: KafkaAlterConfigsRequest['resources'][number], output: KafkaEncoder): void => {
    output.writeInt8(resource.resourceType);
    if (flexible) {
      output.writeCompactString(resource.resourceName);
    } else {
      output.writeString(resource.resourceName);
    }
    const writeConfig = (config: KafkaAlterConfigsRequest['resources'][number]['configs'][number],
      configOutput: KafkaEncoder): void => {
      if (flexible) {
        configOutput.writeCompactString(config.name);
        configOutput.writeCompactNullableString(config.value);
        configOutput.writeTaggedFields();
      } else {
        configOutput.writeString(config.name);
        configOutput.writeNullableString(config.value);
      }
    };
    if (flexible) {
      output.writeCompactArray(resource.configs, writeConfig);
      output.writeTaggedFields();
    } else {
      output.writeArray(resource.configs, writeConfig);
    }
  };
  if (flexible) {
    encoder.writeCompactArray(request.resources, writeResource);
  } else {
    encoder.writeArray(request.resources, writeResource);
  }
  encoder.writeBoolean(request.validateOnly);
  if (flexible) {
    encoder.writeTaggedFields();
  }
  return encoder.toUint8Array();
}

export function decodeAlterConfigsResponse(version: number, body: Uint8Array): KafkaAlterConfigsResponse {
  assertVersion(version, alterConfigsMinVersion, alterConfigsMaxVersion, 'AlterConfigs');
  const flexible = version >= 2;
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const responses = readRequiredArray(decoder, flexible, (input) => {
    const errorCode = input.readInt16();
    const errorMessage = flexible ? input.readCompactNullableString() : input.readNullableString();
    const resourceType = input.readInt8();
    const resourceName = flexible ? input.readCompactString() : input.readString();
    if (flexible) {
      input.readTaggedFields();
    }
    return { errorCode, errorMessage, resourceType, resourceName };
  });
  if (flexible) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`AlterConfigs v${version} response`);
  return { throttleTimeMs, responses };
}

export function encodeAlterConfigsResponse(version: number, response: KafkaAlterConfigsResponse): Uint8Array {
  assertVersion(version, alterConfigsMinVersion, alterConfigsMaxVersion, 'AlterConfigs');
  const flexible = version >= 2;
  const encoder = new KafkaEncoder().writeInt32(response.throttleTimeMs);
  const writeResource = (resource: KafkaAlterConfigsResponse['responses'][number], output: KafkaEncoder): void => {
    output.writeInt16(resource.errorCode);
    if (flexible) {
      output.writeCompactNullableString(resource.errorMessage);
      output.writeInt8(resource.resourceType);
      output.writeCompactString(resource.resourceName);
      output.writeTaggedFields();
    } else {
      output.writeNullableString(resource.errorMessage);
      output.writeInt8(resource.resourceType);
      output.writeString(resource.resourceName);
    }
  };
  if (flexible) {
    encoder.writeCompactArray(response.responses, writeResource);
    encoder.writeTaggedFields();
  } else {
    encoder.writeArray(response.responses, writeResource);
  }
  return encoder.toUint8Array();
}

export function decodeDescribeConfigsRequest(version: number, body: Uint8Array): KafkaDescribeConfigsRequest {
  assertVersion(version, describeConfigsMinVersion, describeConfigsMaxVersion, 'DescribeConfigs');
  const flexible = version >= 4;
  const decoder = new KafkaDecoder(body);
  const resources = readRequiredArray(decoder, flexible, (input) => {
    const resourceType = input.readInt8();
    const resourceName = flexible ? input.readCompactString() : input.readString();
    const configurationKeys = readNullableArray(input, flexible,
      (nested) => flexible ? nested.readCompactString() : nested.readString());
    if (flexible) {
      input.readTaggedFields();
    }
    return { resourceType, resourceName, configurationKeys };
  });
  const includeSynonyms = version >= 1 ? decoder.readBoolean() : false;
  const includeDocumentation = version >= 3 ? decoder.readBoolean() : false;
  if (flexible) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`DescribeConfigs v${version} request`);
  return { resources, includeSynonyms, includeDocumentation };
}

export function encodeDescribeConfigsRequest(version: number, request: KafkaDescribeConfigsRequest): Uint8Array {
  assertVersion(version, describeConfigsMinVersion, describeConfigsMaxVersion, 'DescribeConfigs');
  const flexible = version >= 4;
  const encoder = new KafkaEncoder();
  const writeResource = (resource: KafkaDescribeConfigsRequest['resources'][number], output: KafkaEncoder): void => {
    output.writeInt8(resource.resourceType);
    if (flexible) {
      output.writeCompactString(resource.resourceName);
    } else {
      output.writeString(resource.resourceName);
    }
    if (flexible) {
      output.writeCompactNullableArray(resource.configurationKeys,
        (key, keyOutput) => keyOutput.writeCompactString(key));
      output.writeTaggedFields();
    } else {
      output.writeNullableArray(resource.configurationKeys, (key, keyOutput) => keyOutput.writeString(key));
    }
  };
  if (flexible) {
    encoder.writeCompactArray(request.resources, writeResource);
  } else {
    encoder.writeArray(request.resources, writeResource);
  }
  if (version >= 1) {
    encoder.writeBoolean(request.includeSynonyms);
  }
  if (version >= 3) {
    encoder.writeBoolean(request.includeDocumentation);
  }
  if (flexible) {
    encoder.writeTaggedFields();
  }
  return encoder.toUint8Array();
}

export function decodeDescribeConfigsResponse(version: number, body: Uint8Array): KafkaDescribeConfigsResponse {
  assertVersion(version, describeConfigsMinVersion, describeConfigsMaxVersion, 'DescribeConfigs');
  const flexible = version >= 4;
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const results = readRequiredArray(decoder, flexible, (input) => {
    const errorCode = input.readInt16();
    const errorMessage = flexible ? input.readCompactNullableString() : input.readNullableString();
    const resourceType = input.readInt8();
    const resourceName = flexible ? input.readCompactString() : input.readString();
    const configs = readRequiredArray(input, flexible, (configInput) => {
      const name = flexible ? configInput.readCompactString() : configInput.readString();
      const value = flexible ? configInput.readCompactNullableString() : configInput.readNullableString();
      const readOnly = configInput.readBoolean();
      const configSource = configInput.readInt8();
      const isSensitive = configInput.readBoolean();
      const synonyms = readRequiredArray(configInput, flexible, (synonymInput) => {
          const synonym = {
            name: flexible ? synonymInput.readCompactString() : synonymInput.readString(),
            value: flexible ? synonymInput.readCompactNullableString() : synonymInput.readNullableString(),
            source: synonymInput.readInt8(),
          };
          if (flexible) {
            synonymInput.readTaggedFields();
          }
          return synonym;
      });
      const configType = version >= 3 ? configInput.readInt8() : 0;
      const documentation = version >= 3 ? readConfigNullableString(configInput, flexible) : null;
      if (flexible) {
        configInput.readTaggedFields();
      }
      return { name, value, readOnly, configSource, isSensitive, synonyms, configType, documentation };
    });
    if (flexible) {
      input.readTaggedFields();
    }
    return { errorCode, errorMessage, resourceType, resourceName, configs };
  });
  if (flexible) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`DescribeConfigs v${version} response`);
  return { throttleTimeMs, results };
}

export function encodeDescribeConfigsResponse(
  version: number,
  response: KafkaDescribeConfigsResponse,
): Uint8Array {
  assertVersion(version, describeConfigsMinVersion, describeConfigsMaxVersion, 'DescribeConfigs');
  const flexible = version >= 4;
  const encoder = new KafkaEncoder().writeInt32(response.throttleTimeMs);
  const writeResource = (resource: KafkaDescribeConfigsResponse['results'][number], output: KafkaEncoder): void => {
    output.writeInt16(resource.errorCode);
    if (version >= 1) {
      if (flexible) {
        output.writeCompactNullableString(resource.errorMessage);
      } else {
        output.writeNullableString(resource.errorMessage);
      }
    } else if (resource.errorMessage !== null) {
      throw new KafkaProtocolError('DescribeConfigs v1 or later is required for error messages');
    }
    output.writeInt8(resource.resourceType);
    if (flexible) {
      output.writeCompactString(resource.resourceName);
    } else {
      output.writeString(resource.resourceName);
    }
    const writeConfig = (config: KafkaDescribeConfigsResponseConfig, configOutput: KafkaEncoder): void => {
      if (flexible) {
        configOutput.writeCompactString(config.name);
        configOutput.writeCompactNullableString(config.value);
      } else {
        configOutput.writeString(config.name);
        configOutput.writeNullableString(config.value);
      }
      configOutput.writeBoolean(config.readOnly);
      if (version >= 1) {
        configOutput.writeInt8(config.configSource);
      }
      configOutput.writeBoolean(config.isSensitive);
      if (version >= 1) {
        const writeSynonym = (synonym: KafkaDescribeConfigsResponseConfig['synonyms'][number],
          synonymOutput: KafkaEncoder): void => {
          if (flexible) {
            synonymOutput.writeCompactString(synonym.name);
            synonymOutput.writeCompactNullableString(synonym.value);
          } else {
            synonymOutput.writeString(synonym.name);
            synonymOutput.writeNullableString(synonym.value);
          }
          synonymOutput.writeInt8(synonym.source);
          if (flexible) {
            synonymOutput.writeTaggedFields();
          }
        };
        if (flexible) {
          configOutput.writeCompactArray(config.synonyms, writeSynonym);
        } else {
          configOutput.writeArray(config.synonyms, writeSynonym);
        }
      }
      if (version >= 3) {
        configOutput.writeInt8(config.configType);
        if (flexible) {
          configOutput.writeCompactNullableString(config.documentation);
        } else {
          configOutput.writeNullableString(config.documentation);
        }
      }
      if (flexible) {
        configOutput.writeTaggedFields();
      }
    };
    if (flexible) {
      output.writeCompactArray(resource.configs, writeConfig);
    } else {
      output.writeArray(resource.configs, writeConfig);
    }
    if (flexible) {
      output.writeTaggedFields();
    }
  };
  if (flexible) {
    encoder.writeCompactArray(response.results, writeResource);
  } else {
    encoder.writeArray(response.results, writeResource);
  }
  if (flexible) {
    encoder.writeTaggedFields();
  }
  return encoder.toUint8Array();
}

export function decodeIncrementalAlterConfigsRequest(
  version: number,
  body: Uint8Array,
): KafkaIncrementalAlterConfigsRequest {
  assertVersion(version, incrementalAlterConfigsMinVersion, incrementalAlterConfigsMaxVersion,
    'IncrementalAlterConfigs');
  const flexible = version >= 1;
  const decoder = new KafkaDecoder(body);
  const resources = readRequiredArray(decoder, flexible, (input) => {
    const resourceType = input.readInt8();
    const resourceName = flexible ? input.readCompactString() : input.readString();
    const configs = readRequiredArray(input, flexible, (configInput) => {
      const name = flexible ? configInput.readCompactString() : configInput.readString();
      const operation = configInput.readInt8();
      const value = flexible ? configInput.readCompactNullableString() : configInput.readNullableString();
      if (flexible) {
        configInput.readTaggedFields();
      }
      return { name, operation, value };
    });
    if (flexible) {
      input.readTaggedFields();
    }
    return { resourceType, resourceName, configs };
  });
  const validateOnly = decoder.readBoolean();
  if (flexible) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`IncrementalAlterConfigs v${version} request`);
  return { resources, validateOnly };
}

export function encodeIncrementalAlterConfigsRequest(
  version: number,
  request: KafkaIncrementalAlterConfigsRequest,
): Uint8Array {
  assertVersion(version, incrementalAlterConfigsMinVersion, incrementalAlterConfigsMaxVersion,
    'IncrementalAlterConfigs');
  const flexible = version >= 1;
  const encoder = new KafkaEncoder();
  const writeResource = (resource: KafkaIncrementalAlterConfigsRequest['resources'][number],
    output: KafkaEncoder): void => {
    output.writeInt8(resource.resourceType);
    if (flexible) {
      output.writeCompactString(resource.resourceName);
    } else {
      output.writeString(resource.resourceName);
    }
    const writeConfig = (config: KafkaIncrementalAlterConfigsRequest['resources'][number]['configs'][number],
      configOutput: KafkaEncoder): void => {
      if (flexible) {
        configOutput.writeCompactString(config.name);
      } else {
        configOutput.writeString(config.name);
      }
      configOutput.writeInt8(config.operation);
      if (flexible) {
        configOutput.writeCompactNullableString(config.value);
      } else {
        configOutput.writeNullableString(config.value);
      }
      if (flexible) {
        configOutput.writeTaggedFields();
      }
    };
    if (flexible) {
      output.writeCompactArray(resource.configs, writeConfig);
    } else {
      output.writeArray(resource.configs, writeConfig);
    }
    if (flexible) {
      output.writeTaggedFields();
    }
  };
  if (flexible) {
    encoder.writeCompactArray(request.resources, writeResource);
  } else {
    encoder.writeArray(request.resources, writeResource);
  }
  encoder.writeBoolean(request.validateOnly);
  if (flexible) {
    encoder.writeTaggedFields();
  }
  return encoder.toUint8Array();
}

export function decodeIncrementalAlterConfigsResponse(
  version: number,
  body: Uint8Array,
): KafkaIncrementalAlterConfigsResponse {
  assertVersion(version, incrementalAlterConfigsMinVersion, incrementalAlterConfigsMaxVersion,
    'IncrementalAlterConfigs');
  const flexible = version >= 1;
  const decoder = new KafkaDecoder(body);
  const throttleTimeMs = decoder.readInt32();
  const responses = readRequiredArray(decoder, flexible, (input) => {
    const errorCode = input.readInt16();
    const errorMessage = flexible ? input.readCompactNullableString() : input.readNullableString();
    const resourceType = input.readInt8();
    const resourceName = flexible ? input.readCompactString() : input.readString();
    if (flexible) {
      input.readTaggedFields();
    }
    return { errorCode, errorMessage, resourceType, resourceName };
  });
  if (flexible) {
    decoder.readTaggedFields();
  }
  decoder.expectEnd(`IncrementalAlterConfigs v${version} response`);
  return { throttleTimeMs, responses };
}

export function encodeIncrementalAlterConfigsResponse(
  version: number,
  response: KafkaIncrementalAlterConfigsResponse,
): Uint8Array {
  assertVersion(version, incrementalAlterConfigsMinVersion, incrementalAlterConfigsMaxVersion,
    'IncrementalAlterConfigs');
  const flexible = version >= 1;
  const encoder = new KafkaEncoder().writeInt32(response.throttleTimeMs);
  const writeResource = (resource: KafkaIncrementalAlterConfigsResponse['responses'][number],
    output: KafkaEncoder): void => {
    output.writeInt16(resource.errorCode);
    if (flexible) {
      output.writeCompactNullableString(resource.errorMessage);
    } else {
      output.writeNullableString(resource.errorMessage);
    }
    output.writeInt8(resource.resourceType);
    if (flexible) {
      output.writeCompactString(resource.resourceName);
    } else {
      output.writeString(resource.resourceName);
    }
    if (flexible) {
      output.writeTaggedFields();
    }
  };
  if (flexible) {
    encoder.writeCompactArray(response.responses, writeResource);
  } else {
    encoder.writeArray(response.responses, writeResource);
  }
  if (flexible) {
    encoder.writeTaggedFields();
  }
  return encoder.toUint8Array();
}
