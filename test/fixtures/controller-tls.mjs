import { readFileSync } from 'node:fs';

const certificate = readFileSync(new URL('./controller-ca.crt', import.meta.url));

export const controllerTestTls = {
  key: readFileSync(new URL('./controller-client.key', import.meta.url)),
  cert: certificate,
  ca: certificate,
  requestCert: true,
  rejectUnauthorized: true,
};
