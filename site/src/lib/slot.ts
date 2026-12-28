/** The slot of a key in a cluster: CRC16 (XMODEM) of the key, or of its part between the first braces, modulo 16,384. */
export function slot(key: string): number {
  let bytes = new TextEncoder().encode(key)
  const open = bytes.indexOf(123)
  const close = open < 0 ? -1 : bytes.indexOf(125, open + 1)
  if (close > open + 1) bytes = bytes.slice(open + 1, close)
  let crc = 0
  for (const byte of bytes) {
    crc ^= byte << 8
    for (let i = 0; i < 8; i++) crc = (crc & 0x8000 ? (crc << 1) ^ 0x1021 : crc << 1) & 0xffff
  }
  return crc % 16384
}
