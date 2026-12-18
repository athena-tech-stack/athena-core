import { timestampDate, type Timestamp } from '@bufbuild/protobuf/wkt'

/** Preserve Athena's canonical PostgreSQL/Proto microsecond precision. */
export function protoTimestampIso(timestamp: Timestamp): string {
  const wholeSecond = {
    ...timestamp,
    nanos: 0,
  }
  const prefix = timestampDate(wholeSecond).toISOString().slice(0, 19)
  const micros = Math.trunc(timestamp.nanos / 1_000)
    .toString()
    .padStart(6, '0')
  return `${prefix}.${micros}Z`
}
