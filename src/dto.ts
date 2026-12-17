/**
 * Activity input and output types.
 *
 * The `*Input` / `*Output` shapes are ours: activity payloads are persisted
 * verbatim into workflow history, so they are a compatibility contract for every
 * workflow that has ever run, and owning them lets a result field be added or
 * renamed upstream without breaking replay. What we send through untransformed —
 * mutations, read modes, scopes — is the client's own type.
 */

// The client's own types, used directly: a mutation is sent to the server
// untransformed, and a result is what the client hands back.
import type {
  AsyncWriteResult,
  ReadMode,
  ReadResult,
  ReadScope,
  WriteMutation,
  WriteResult,
  WriteStatusResult,
} from 'xmemory';

// Re-exported so a caller writing a mutation or a scope needs one import, not two.
export type {
  ObjectMutationBody,
  ReadMode,
  ReadScope,
  RelationEndpoint,
  RelationMutationBody,
  RelationsScope,
  ScopeObject,
  WriteMutation,
} from 'xmemory';

export interface ReadInput {
  query: string;
  readMode?: ReadMode;
  scope?: ReadScope;
  // NOTE: no `readId`. The npm `xmemory` client's ReadOptions has no such field
  // (only `traceId`), so exposing it here would silently drop it and bloat
  // history. Add it back only alongside a client field it maps to.
}

export interface SubAnswer {
  subQuery: string;
  readerResult: unknown;
  error: string | null;
}

export interface ReadOutput {
  readerResult: unknown;
  subAnswers: SubAnswer[];
  traceId: string | null;
}

/**
 * When and where a write was said: the `writeContext` of a text write and a
 * structured one alike. Each is sent only when set and not empty: a write with
 * no `writeContext` sends what it sent before, whatever else its options hold.
 * The locale and the zone read only the values this write gives to a field that
 * declares a matching `format`, never a stored one; the zone also dates a text
 * write that names no `referenceDate`.
 */
export interface WriteContext {
  /**
   * The day the text was written, `YYYY-MM-DD`; dates counted from it resolve
   * from it. It reads a text write only: structured mutations give their dates
   * in full. Left unset, a text write is dated by the day it arrives in
   * `timezone`, else in UTC.
   */
  referenceDate?: string;
  /**
   * The locale the text was written in, a language and region tag the API
   * accepts, such as `de-DE` or `en-GB`. A bare language such as `en`, or a tag
   * outside the API's set, is refused before anything is written, and the
   * write fails without a retry.
   */
  locale?: string;
  /**
   * The time zone the text's times are in, an IANA name such as `Europe/Berlin`.
   * It also dates a text write that names no `referenceDate`.
   */
  timezone?: string;
}

/**
 * Either free `text` for the extractor, or explicit `structuredMutations`.
 * `writeContext` came in 1.3.0 and is optional, so inputs already in workflow
 * history still decode.
 */
export interface WriteInput {
  text: string;
  /**
   * @deprecated Accepted and ignored, so inputs already in workflow history keep
   * working: no extraction mode is sent.
   */
  extractionLogic?: string;
  diffEngine?: boolean;
  structuredMutations?: readonly WriteMutation[];
  /** When and where the write was said; see {@link WriteContext}. */
  writeContext?: WriteContext;
}

export interface WriteOutput {
  writeId: string;
  traceId: string | null;
  changes: unknown;
}

export interface WriteStartOutput {
  writeId: string;
}

export interface WriteStatusInput {
  writeId: string;
}

export interface WriteStatusOutput {
  writeId: string;
  writeStatus: string;
  // Deliberately no `errorDetail`. The server's detail is not promised
  // user-safe, and an Activity's return value is persisted to cleartext
  // workflow history; the write_status Activity logs it worker-side instead.
  completedAt: string | null;
  // What the write applied. `null` until the client surfaces it on write_status;
  // kept for symmetry with WriteOutput.changes (an upstream client follow-up).
  changes: unknown;
}

// --- Projections from the client's result shapes ---------------------------
//
// Required fields are checked rather than defaulted, so a malformed response fails
// as a transport error instead of reading as an empty answer or an unknown status.

function ownField(result: unknown, field: string): unknown {
  return typeof result === 'object' && result !== null && Object.hasOwn(result, field)
    ? (result as Record<string, unknown>)[field]
    : undefined;
}

function requiredString(result: unknown, field: string): string {
  const value = ownField(result, field);
  // Non-empty: an empty id passes every type check and names no write.
  if (typeof value !== 'string' || value === '') {
    throw new Error(`xmemory response has no usable ${field}`);
  }
  return value;
}

function optionalString(result: unknown, field: string): string | null {
  const value = ownField(result, field);
  return typeof value === 'string' ? value : null;
}

/** Present, whatever its type. `reader_result` may legitimately be null. */
function requiredField(result: unknown, field: string): unknown {
  if (typeof result !== 'object' || result === null || !Object.hasOwn(result, field)) {
    throw new Error(`xmemory response has no ${field}`);
  }
  return (result as Record<string, unknown>)[field];
}

export function projectRead(result: ReadResult): ReadOutput {
  // Required, not defaulted: turning a missing answer into `undefined` hands the
  // workflow a confident empty one. The client normalizes `reader_results` to an
  // array, so a non-array here did not come from a client that did.
  const readerResult = requiredField(result, 'reader_result');
  const subAnswers = requiredField(result, 'reader_results');
  if (!Array.isArray(subAnswers)) {
    throw new Error('xmemory response has a malformed reader_results');
  }
  return {
    readerResult,
    subAnswers: subAnswers.map((r) => ({
      subQuery: requiredString(r, 'sub_query'),
      readerResult: requiredField(r, 'reader_result'),
      error: optionalString(r, 'error'),
    })),
    traceId: optionalString(result, 'trace_id'),
  };
}

export function projectWrite(result: WriteResult): WriteOutput {
  return {
    writeId: requiredString(result, 'write_id'),
    traceId: optionalString(result, 'trace_id'),
    changes: ownField(result, 'changes') ?? null,
  };
}

export function projectWriteStart(result: AsyncWriteResult): WriteStartOutput {
  return { writeId: requiredString(result, 'write_id') };
}

export function projectWriteStatus(result: WriteStatusResult): WriteStatusOutput {
  return {
    writeId: requiredString(result, 'write_id'),
    // Required: the durable loop decides a write is done by this value.
    writeStatus: requiredString(result, 'write_status'),
    completedAt: optionalString(result, 'completed_at'),
    // Not surfaced by the client yet; populates itself if a later release adds it.
    // `null`, never absent: an omitted field vanishes in JSON.
    changes: ownField(result, 'changes') ?? ownField(result, 'result') ?? null,
  };
}
