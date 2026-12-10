const tables = createTables();

function createTables(): Uint32Array[] {
  const values = Array.from({ length: 8 }, () => new Uint32Array(256));
  for (let value = 0; value < 256; value += 1) {
    let crc = value;
    for (let bit = 0; bit < 8; bit += 1) {
      crc = (crc & 1) === 1 ? (crc >>> 1) ^ 0x82f6_3b78 : crc >>> 1;
    }
    values[0]![value] = crc >>> 0;
  }
  for (let tableIndex = 1; tableIndex < values.length; tableIndex += 1) {
    const previous = values[tableIndex - 1]!;
    const current = values[tableIndex]!;
    const first = values[0]!;
    for (let value = 0; value < 256; value += 1) {
      const crc = previous[value]!;
      current[value] = (first[crc & 0xff]! ^ (crc >>> 8)) >>> 0;
    }
  }
  return values;
}

export function crc32c(bytes: Uint8Array, previousChecksum = 0): number {
  let crc = (previousChecksum ^ 0xffff_ffff) >>> 0;
  let offset = 0;
  const [table0, table1, table2, table3, table4, table5, table6, table7] = tables;
  while (offset + 8 <= bytes.length) {
    const firstWord =
      ((bytes[offset]! | (bytes[offset + 1]! << 8) | (bytes[offset + 2]! << 16) | (bytes[offset + 3]! << 24)) ^
        crc) >>>
      0;
    crc =
      (table7![firstWord & 0xff]! ^
        table6![(firstWord >>> 8) & 0xff]! ^
        table5![(firstWord >>> 16) & 0xff]! ^
        table4![firstWord >>> 24]! ^
        table3![bytes[offset + 4]!]! ^
        table2![bytes[offset + 5]!]! ^
        table1![bytes[offset + 6]!]! ^
        table0![bytes[offset + 7]!]!) >>>
      0;
    offset += 8;
  }
  while (offset < bytes.length) {
    crc = (crc >>> 8) ^ (table0![(crc ^ bytes[offset]!) & 0xff] ?? 0);
    offset += 1;
  }
  return (crc ^ 0xffff_ffff) >>> 0;
}
