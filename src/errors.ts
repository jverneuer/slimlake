/**
 * Errors raised by slimlake. Every exported error carries a stable `name` so
 * callers can branch on it without string matching.
 */

export class SchemaError extends Error {
  readonly errors: string[];

  constructor(message: string, errors: readonly string[] = []) {
    super(message);
    this.name = 'SchemaError';
    this.errors = [...errors];
  }
}

export class AssertionError extends Error {
  readonly checkId: string;
  readonly detail: string | undefined;

  constructor(checkId: string, detail?: string) {
    super(
      detail === undefined
        ? `data quality check failed: ${checkId}`
        : `data quality check failed: ${checkId}: ${detail}`,
    );
    this.name = 'AssertionError';
    this.checkId = checkId;
    this.detail = detail;
  }
}

export class LineageError extends Error {
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = 'LineageError';
  }
}
