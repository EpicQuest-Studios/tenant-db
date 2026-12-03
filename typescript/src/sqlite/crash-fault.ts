export class SqliteCrashFault extends Error {
  readonly point: string;

  constructor(point: string) {
    super(`deterministic crash fault injected at ${point}`);
    this.name = "SqliteCrashFault";
    this.point = point;
  }
}

export function isSqliteCrashFault(error: unknown): error is SqliteCrashFault {
  return error instanceof SqliteCrashFault;
}
