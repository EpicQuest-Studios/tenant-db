export type UtcTimestamp = string & { readonly __tenantDbBrand: "UtcTimestamp" };

export const UTC_TIMESTAMP_PATTERN = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/;

export class TimestampValidationError extends Error {
  readonly kind = "invalid-timestamp";

  constructor(message: string) {
    super(message);
    this.name = "TimestampValidationError";
  }
}

export function isUtcTimestamp(value: unknown): value is UtcTimestamp {
  if (typeof value !== "string" || !UTC_TIMESTAMP_PATTERN.test(value)) {
    return false;
  }
  const epochMilliseconds = Date.parse(value);
  return Number.isFinite(epochMilliseconds) && new Date(epochMilliseconds).toISOString() === value;
}

export function parseUtcTimestamp(value: unknown): UtcTimestamp {
  if (!isUtcTimestamp(value)) {
    throw new TimestampValidationError(
      "timestamps must be UTC calendar-valid values in exactly YYYY-MM-DDTHH:MM:SS.sssZ form",
    );
  }
  return value;
}

export function formatUtcTimestamp(input: Date | number): UtcTimestamp {
  const date = typeof input === "number" ? new Date(input) : input;
  const milliseconds = date.getTime();
  if (!Number.isFinite(milliseconds)) {
    throw new TimestampValidationError("cannot format an invalid Date as a canonical UTC timestamp");
  }
  return parseUtcTimestamp(date.toISOString());
}

export function timestampToEpochMilliseconds(value: UtcTimestamp): number {
  return Date.parse(value);
}

export function epochMillisecondsToTimestamp(value: number): UtcTimestamp {
  if (!Number.isSafeInteger(value)) {
    throw new TimestampValidationError("epoch milliseconds must be a safe integer");
  }
  return formatUtcTimestamp(new Date(value));
}
