import { Context, Effect, Exit, Layer, Predicate, Schema, Semaphore } from "effect";
import type { AcquiredTxClient, DbClient, QueryResultRow, SqlDatabase, SqlValue } from "../db.js";
import { DatabaseError, PermissionDeniedError, ValidationFailedError } from "./errors.js";

const toSanitizedDbCause = (cause: unknown): { readonly code?: string; readonly message: string } => {
  const message = cause instanceof Error ? cause.message : String(cause);

  const code =
    Predicate.isObject(cause) && "code" in cause && Predicate.isString(cause.code)
      ? cause.code
      : undefined;

  return code === undefined ? { message } : { code, message };
};

const UNSTORABLE_TEXT = "text contains a character that can't be stored, such as U+0000";

/**
 * Postgres's codes for a character that the database's encoding or jsonb doesn't have. For UTF-8 that
 * is U+0000. Such a text always came with the request.
 */
const UNSTORABLE_TEXT_CODES: ReadonlySet<string | undefined> = new Set(["22021", "22P05"]);

/** A query fails with `ValidationFailedError` when one of its texts can't be stored. */
type QueryError = DatabaseError | ValidationFailedError;

export type SqlTransaction = {
  readonly query: (
    sql: string,
    params?: readonly SqlValue[],
  ) => Effect.Effect<readonly QueryResultRow[], QueryError>;
  readonly queryOne: (
    sql: string,
    params?: readonly SqlValue[],
  ) => Effect.Effect<QueryResultRow | null, QueryError>;
  readonly queryRows: <A, I>(
    sql: string,
    params: readonly SqlValue[],
    schema: Schema.Codec<A, I>,
  ) => Effect.Effect<readonly A[], QueryError>;
  readonly queryRowOne: <A, I>(
    sql: string,
    params: readonly SqlValue[],
    schema: Schema.Codec<A, I>,
  ) => Effect.Effect<A | null, QueryError>;
  readonly rawClient: DbClient;
};

/** The reads that behave the same on the pool and inside a transaction. */
export type SqlReader = Omit<SqlTransaction, "rawClient">;

const decodeResult = <A, I>(
  row: QueryResultRow | readonly QueryResultRow[],
  schema: Schema.Codec<A, I>,
  operation: string,
): Effect.Effect<A, DatabaseError> =>
  Schema.decodeUnknownEffect(schema)(row).pipe(
    Effect.mapError((cause) =>
      DatabaseError.make({
        operation,
        message: `database row decode failed: ${String(cause)}`,
        cause,
      }),
    ),
  );

const makeQuery =
  (client: DbClient) =>
  (
    sql: string,
    params: readonly SqlValue[] = [],
  ): Effect.Effect<readonly QueryResultRow[], QueryError> =>
    Effect.tryPromise({
      try: async () => {
        const res = await client.query(sql, [...params]);

        return res.rows;
      },
      catch: (cause) => {
        const sanitized = toSanitizedDbCause(cause);

        return UNSTORABLE_TEXT_CODES.has(sanitized.code)
          ? ValidationFailedError.make({ message: UNSTORABLE_TEXT, cause: sanitized })
          : DatabaseError.make({
              operation: "db.query",
              message: sanitized.message,
              cause: sanitized,
            });
      },
    }).pipe(Effect.withSpan("db.query"));

const wrapDbClient = (client: DbClient): SqlTransaction => {
  const query = makeQuery(client);

  const queryOne = (
    sql: string,
    params: readonly SqlValue[] = [],
  ): Effect.Effect<QueryResultRow | null, QueryError> =>
    query(sql, params).pipe(
      Effect.map((rows) => rows.at(0) ?? null),
      Effect.withSpan("db.query_one"),
    );

  return {
    rawClient: client,
    query,
    queryOne,
    queryRows: <A, I>(
      sql: string,
      params: readonly SqlValue[],
      schema: Schema.Codec<A, I>,
    ) =>
      query(sql, params).pipe(
        Effect.flatMap((rows) =>
          decodeResult(rows, Schema.Array(schema), "db.queryRows"),
        ),
        Effect.withSpan("db.query_rows"),
      ),
    queryRowOne: <A, I>(
      sql: string,
      params: readonly SqlValue[],
      schema: Schema.Codec<A, I>,
    ) =>
      queryOne(sql, params).pipe(
        Effect.flatMap((row) =>
          row === null
            ? Effect.succeed<A | null>(null)
            : decodeResult(row, schema, "db.queryRowOne"),
        ),
        Effect.withSpan("db.query_row_one"),
      ),
  };
};

const acquireConnection = (db: SqlDatabase): Effect.Effect<AcquiredTxClient, DatabaseError> =>
  Effect.tryPromise({
    try: async () => db.acquireTxClient(),
    catch: (cause) => {
      const sanitized = toSanitizedDbCause(cause);

      return DatabaseError.make({
        operation: "db.tx.acquire",
        message: sanitized.message,
        cause: sanitized,
      });
    },
  });

/** A connection whose transaction couldn't be rolled back is closed, which ends it on the server. */
const rollbackAndRelease = (acquired: AcquiredTxClient): Effect.Effect<void> =>
  wrapDbClient(acquired.client)
    .query("ROLLBACK")
    .pipe(
      Effect.matchEffect({
        onFailure: (error) =>
          Effect.promise(async () => acquired.release(true)).pipe(
            Effect.andThen(Effect.logWarning("db.tx rollback failed", error.message)),
          ),
        onSuccess: () => Effect.promise(async () => acquired.release()),
      }),
    );

// Under a stricter server default, a transaction that waited for the org would go on reading the
// state from before its wait.
const WRITE = "BEGIN ISOLATION LEVEL READ COMMITTED";
const READ_SNAPSHOT = "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY";

const runTransaction = <A, E>(
  db: SqlDatabase,
  begin: typeof READ_SNAPSHOT | typeof WRITE,
  fn: (tx: SqlTransaction) => Effect.Effect<A, E>,
): Effect.Effect<A, E | QueryError> =>
  Effect.acquireUseRelease(
    acquireConnection(db),
    (acquired) => {
      const tx = wrapDbClient(acquired.client);

      return tx.query(begin).pipe(
        Effect.andThen(fn(tx)),
        Effect.tap(() => tx.query("COMMIT")),
      );
    },
    (acquired, exit) =>
      Exit.isSuccess(exit)
        ? Effect.promise(async () => acquired.release())
        : rollbackAndRelease(acquired),
  ).pipe(Effect.withSpan("db.tx"));

// NO KEY UPDATE conflicts with itself but not with the KEY SHARE lock that a foreign key to the org
// takes, so plugin tables that reference organizations don't wait for core writes.
const lockOrg = (tx: SqlTransaction, orgId: string) =>
  tx.queryOne("SELECT 1 FROM organizations WHERE id=? FOR NO KEY UPDATE", [orgId]).pipe(
    Effect.flatMap((org) =>
      org === null
        ? PermissionDeniedError.make({ message: "actor is not in org" })
        : Effect.void,
    ),
  );

/**
 * Lets one write per org past at a time. A write that waits for the org's row holds a connection,
 * so without this a few writes to one org could take the whole pool from every other org.
 */
const makeOrgQueue = () => {
  const queues = new Map<string, { readonly semaphore: Semaphore.Semaphore; writes: number }>();

  return <A, E>(orgId: string, write: Effect.Effect<A, E>): Effect.Effect<A, E> =>
    Effect.acquireUseRelease(
      Effect.sync(() => {
        const queue = queues.get(orgId) ?? { semaphore: Semaphore.makeUnsafe(1), writes: 0 };

        queue.writes += 1;
        queues.set(orgId, queue);

        return queue;
      }),
      (queue) => queue.semaphore.withPermit(write),
      (queue) =>
        Effect.sync(() => {
          queue.writes -= 1;

          if (queue.writes === 0) {
            queues.delete(orgId);
          }
        }),
    );
};

export type DatabaseApi = {
  readonly raw: SqlDatabase;
  /**
   * Calls `listener` after every transaction that can write, also when the caller was interrupted
   * during its commit and nobody knows whether it was saved. Returns how to stop that.
   */
  readonly onWrite: (listener: () => void) => () => void;
  readonly query: (
    sql: string,
    params?: readonly SqlValue[],
  ) => Effect.Effect<readonly QueryResultRow[], QueryError>;
  readonly queryOne: (
    sql: string,
    params?: readonly SqlValue[],
  ) => Effect.Effect<QueryResultRow | null, QueryError>;
  readonly queryRows: <A, I>(
    sql: string,
    params: readonly SqlValue[],
    schema: Schema.Codec<A, I>,
  ) => Effect.Effect<readonly A[], QueryError>;
  readonly queryRowOne: <A, I>(
    sql: string,
    params: readonly SqlValue[],
    schema: Schema.Codec<A, I>,
  ) => Effect.Effect<A | null, QueryError>;
  readonly tx: <A, E>(
    fn: (tx: SqlTransaction) => Effect.Effect<A, E>,
  ) => Effect.Effect<A, E | QueryError>;
  /** Runs `fn` on one state of the database. It can only read, and doesn't take an org. */
  readonly snapshot: <A, E>(
    fn: (tx: SqlTransaction) => Effect.Effect<A, E>,
  ) => Effect.Effect<A, E | QueryError>;
  /**
   * Runs `fn` while no other `orgTx` of the same org runs. Every event extends the org's audit
   * hash chain, so two writes of one org can never commit side by side. What `fn` reads through
   * `tx` stays true until it commits; a check made before `orgTx` can be stale by then.
   */
  readonly orgTx: <A, E>(
    orgId: string,
    fn: (tx: SqlTransaction) => Effect.Effect<A, E>,
  ) => Effect.Effect<A, E | QueryError | PermissionDeniedError>;
  /**
   * An `orgTx` that runs `prepare` before it takes the org's lock, so what `prepare` waits for
   * doesn't stop the org's other writes.
   */
  readonly preparedOrgTx: <P, A, E1, E2>(
    orgId: string,
    prepare: (tx: SqlTransaction) => Effect.Effect<P, E1>,
    fn: (tx: SqlTransaction, prepared: P) => Effect.Effect<A, E2>,
  ) => Effect.Effect<A, E1 | E2 | QueryError | PermissionDeniedError>;
};

export class DatabaseService extends Context.Service<DatabaseService, DatabaseApi>()(
  "message-layer/core/db/DatabaseService",
) {
  static readonly make = (db: SqlDatabase) =>
    Effect.sync(() => {
      const base = wrapDbClient(db);
      const inOrgQueue = makeOrgQueue();
      const inPreparedQueue = makeOrgQueue();
      const listeners = new Set<() => void>();

      const write = <A, E>(fn: (tx: SqlTransaction) => Effect.Effect<A, E>) =>
        runTransaction(db, WRITE, fn).pipe(
          Effect.ensuring(
            Effect.sync(() => {
              for (const listener of listeners) {
                listener();
              }
            }),
          ),
        );

      return {
        raw: db,
        onWrite: (listener: () => void) => {
          listeners.add(listener);

          return () => {
            listeners.delete(listener);
          };
        },
        query: base.query,
        queryOne: base.queryOne,
        queryRows: base.queryRows,
        queryRowOne: base.queryRowOne,
        tx: write,
        snapshot: <A, E>(fn: (tx: SqlTransaction) => Effect.Effect<A, E>) =>
          runTransaction(db, READ_SNAPSHOT, fn),
        orgTx: <A, E>(orgId: string, fn: (tx: SqlTransaction) => Effect.Effect<A, E>) =>
          inOrgQueue(
            orgId,
            write((tx) => lockOrg(tx, orgId).pipe(Effect.andThen(fn(tx)))),
          ).pipe(Effect.withSpan("db.org_tx")),
        // These have a connection while they wait for the org, so in the queue of the other writes
        // they could keep the first of those from getting one.
        preparedOrgTx: <P, A, E1, E2>(
          orgId: string,
          prepare: (tx: SqlTransaction) => Effect.Effect<P, E1>,
          fn: (tx: SqlTransaction, prepared: P) => Effect.Effect<A, E2>,
        ) =>
          inPreparedQueue(
            orgId,
            write((tx) =>
              prepare(tx).pipe(
                Effect.tap(() => lockOrg(tx, orgId)),
                Effect.flatMap((prepared) => fn(tx, prepared)),
              ),
            ),
          ).pipe(Effect.withSpan("db.prepared_org_tx")),
      };
    });

  static readonly layer = (db: SqlDatabase): Layer.Layer<DatabaseService> =>
    Layer.effect(this, this.make(db));
}
