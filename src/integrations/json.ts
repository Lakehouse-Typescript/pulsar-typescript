import { check } from "../common.js";

const decoder = new TextDecoder("utf-8", { fatal: true });

export function object(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

export function parse(input: string | Uint8Array): unknown {
  const text = typeof input === "string" ? input : decoder.decode(input);
  return JSON.parse(
    text,
    (_key: string, value: unknown, context?: { source?: string }) => {
      if (typeof value === "number" && !Number.isSafeInteger(value)) {
        if (context?.source && /^-?\d+$/.test(context.source)) {
          return BigInt(context.source);
        }
        check(Number.isFinite(value), "Expected a finite JSON number");
      }
      return value;
    },
  );
}

export function stringify(input: unknown): string {
  return JSON.stringify(
    input,
    function (this: Record<string, unknown>, key, value: unknown) {
      if (typeof value === "bigint") {
        return (JSON as JSON & { rawJSON(text: string): unknown }).rawJSON(
          String(value),
        );
      }
      check(
        value !== undefined &&
          typeof value !== "symbol" &&
          typeof value !== "function",
        "Expected a JSON value",
      );
      if (typeof value === "number") {
        check(
          Number.isFinite(value) &&
            (!Number.isInteger(value) || Number.isSafeInteger(value)),
          "Use a finite number or an exact bigint",
        );
      }
      const original = this[key];
      check(
        !(
          original instanceof Uint8Array ||
          original instanceof Map ||
          original instanceof Set
        ),
        "Encode binary or collection values explicitly",
      );
      return value;
    },
  );
}
