/** The order of messages.
 *
 * Several can share a millisecond, so sent_at isn't enough. A message id is a time-based UUID and contains its
 * time in steps of 100 nanoseconds. The server orders by the same number.
 */
export function position(messageId: string): bigint {
  const [low, mid, high] = messageId.split("-") as [string, string, string];
  return BigInt(`0x${high.slice(1)}${mid}${low}`); // the first digit of high is the version, not time
}

export function compare(a: string, b: string): number {
  const [x, y] = [position(a), position(b)];
  return x < y ? -1 : x > y ? 1 : a < b ? -1 : a > b ? 1 : 0;
}
