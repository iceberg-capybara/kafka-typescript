export function compareOrderedScalars<T extends bigint | number | string>(
  left: T,
  right: T,
): number {
  if (left < right) {
    return -1;
  }
  if (left > right) {
    return 1;
  }
  return 0;
}
