import { execFileSync } from 'node:child_process';
import { readFile, readdir, writeFile } from 'node:fs/promises';
import { resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

function stripJsonComments(text) {
  let output = '';
  let inString = false;
  let escaped = false;

  for (let index = 0; index < text.length; index += 1) {
    const character = text[index];
    const next = text[index + 1];

    if (inString) {
      output += character;
      if (escaped) {
        escaped = false;
      } else if (character === '\\') {
        escaped = true;
      } else if (character === '"') {
        inString = false;
      }
    } else if (character === '"') {
      inString = true;
      output += character;
    } else if (character === '/' && next === '/') {
      while (index < text.length && text[index] !== '\n') {
        index += 1;
      }
      output += '\n';
    } else if (character === '/' && next === '*') {
      index += 2;
      while (index < text.length && !(text[index] === '*' && text[index + 1] === '/')) {
        index += 1;
      }
      index += 1;
    } else {
      output += character;
    }
  }

  return output;
}

const sourcePath = process.argv[2];
if (!sourcePath) {
  throw new Error('Usage: node scripts/update-kafka-api-reference.mjs <apache-kafka-checkout>');
}

const sourceRoot = resolve(sourcePath);
const messageDirectory = resolve(sourceRoot, 'clients/src/main/resources/common/message');
const properties = await readFile(resolve(sourceRoot, 'gradle.properties'), 'utf8');
const release = /^version=(.+)$/mu.exec(properties)?.[1];
if (!release) {
  throw new Error('Kafka source checkout does not declare its release in gradle.properties');
}

const revision = execFileSync('git', ['-C', sourceRoot, 'rev-parse', 'HEAD'], { encoding: 'utf8' }).trim();
const schemasByKey = new Map();
for (const fileName of (await readdir(messageDirectory)).filter((name) =>
  name.endsWith('Request.json') || name.endsWith('Response.json'))) {
  const content = await readFile(resolve(messageDirectory, fileName), 'utf8');
  const schema = JSON.parse(stripJsonComments(content));
  if (!Number.isInteger(schema.apiKey) || typeof schema.name !== 'string' ||
      typeof schema.validVersions !== 'string' ||
      (schema.type !== 'request' && schema.type !== 'response')) {
    throw new Error('Invalid Kafka request schema: ' + fileName);
  }
  const entry = schemasByKey.get(schema.apiKey) ?? {
    apiKey: schema.apiKey,
    name: schema.name.replace(/(?:Request|Response)$/u, ''),
  };
  const versionsKey = schema.type + 'ValidVersions';
  if (entry[versionsKey] !== undefined) {
    throw new Error('Kafka message schemas repeat API key ' + schema.apiKey + ' for ' + schema.type);
  }
  if (entry.name !== schema.name.replace(/(?:Request|Response)$/u, '')) {
    throw new Error('Kafka request and response schemas disagree on API name for key ' + schema.apiKey);
  }
  entry[versionsKey] = schema.validVersions;
  if (schema.type === 'request' && schema.listeners) {
    entry.listeners = schema.listeners;
  }
  schemasByKey.set(schema.apiKey, entry);
}

const schemas = [...schemasByKey.values()];
schemas.sort((left, right) => left.apiKey - right.apiKey);
for (const schema of schemas) {
  if (schema.requestValidVersions === undefined || schema.responseValidVersions === undefined) {
    throw new Error('Kafka API ' + schema.apiKey + ' is missing its request or response schema');
  }
}

const repositoryRoot = fileURLToPath(new URL('..', import.meta.url));
const outputPath = resolve(process.argv[3] ?? resolve(
  repositoryRoot,
  'test/fixtures/kafka-' + release + '-api-schemas.json',
));
const reference = {
  source: 'Apache Kafka',
  release,
  revision,
  schemaPath: 'clients/src/main/resources/common/message/*Request.json and *Response.json',
  apiSchemas: schemas,
};
await writeFile(outputPath, JSON.stringify(reference, null, 2) + '\n');
process.stdout.write('Wrote ' + schemas.length + ' API schemas to ' + outputPath + '\n');
