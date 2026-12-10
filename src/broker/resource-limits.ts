export const maxPartitionsPerRequest = 10_000;

export const bufferedRequestFrameOverheadBytes = 2_048;
const perIpBufferShare = 0.25;

export function defaultPerIpRequestBufferBytes(aggregateBytes: number, maxRequestBytes: number): number {
  const maximumFrameReservation = (maxRequestBytes + 4) * 2 + bufferedRequestFrameOverheadBytes;
  return Math.min(aggregateBytes, Math.max(Math.ceil(aggregateBytes * perIpBufferShare), maximumFrameReservation));
}

export function defaultPerIpResponseBufferBytes(
  aggregateBytes: number,
  minimumReservationBytes: number,
): number {
  return Math.min(aggregateBytes, Math.max(Math.ceil(aggregateBytes * perIpBufferShare), minimumReservationBytes));
}
