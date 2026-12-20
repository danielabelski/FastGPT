import { CompiledQuery, sql } from 'kysely';
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import type { Model } from 'mongoose';
import { DbConfigurationError } from '../../../../db/errors';
import { getOceanBaseExecutor } from '../../../../db/oceanbase/base';
import {
  createContractBackends,
  getCurrentMongoServerTime,
  type ContractBackendContext
} from '@fastgpt/dal/testing';
import { createEntityId } from '@fastgpt/global/common/string/entityId';
import { createManagedDbSession, runInTransaction } from '../../../../db/transaction';
import { getDbRuntime } from '../../../../db/runtime';
import { injectRepo } from '../../../../db/container';
import { VectorTaskRepoToken } from '../../../../db/repos/vectorTask/repo';
import {
  VectorTaskSchema,
  type VectorTaskRepository
} from '../../../../db/repos/vectorTask/repo.type';
import {
  vectorTaskMongoCollection,
  type VectorTaskMongoDoc
} from '../../../../db/repos/vectorTask/mongo/schema';
import {
  VECTOR_TASK_OCEANBASE_DDL,
  VectorTaskTableName,
  type VectorTaskDatabase
} from '../../../../db/repos/vectorTask/oceanbase/table';

const scope = {
  storeKey: 'pg:test',
  teamId: createEntityId(),
  datasetId: createEntityId(),
  collectionId: createEntityId()
};
const claimDue = (repo: VectorTaskRepository, storeKey = scope.storeKey) =>
  runInTransaction((tx) => repo.claim({ storeKey, tx }), { repos: [VectorTaskRepoToken] });
const writing = { ...scope, _id: createEntityId(), expiredTime: new Date(), type: 'writing' };

it('accepts IDs only on strict nonempty deletion batches', () => {
  expect(VectorTaskSchema.parse(writing)).toEqual(writing);
  expect(VectorTaskSchema.parse({ ...writing, type: 'deleting', vectorIds: ['1'] })).toMatchObject({
    vectorIds: ['1']
  });
  for (const vectorIds of [[], undefined, null, ['1'], ['2', '3']]) {
    expect(VectorTaskSchema.safeParse({ ...writing, vectorIds }).success).toBe(false);
  }
  for (const vectorIds of [
    [],
    undefined,
    null,
    [''],
    [' 1'],
    [1],
    ['1', '1'],
    Array.from({ length: 501 }, (_, i) => String(i + 1))
  ]) {
    expect(VectorTaskSchema.safeParse({ ...writing, type: 'deleting', vectorIds }).success).toBe(
      false
    );
  }
  expect(VectorTaskSchema.safeParse({ ...writing, vectorId: '12' }).success).toBe(false);
});

describe.each(
  createContractBackends({
    mongoCollections: [vectorTaskMongoCollection],
    oceanBaseTables: [VectorTaskTableName],
    oceanBaseDdls: [VECTOR_TASK_OCEANBASE_DDL]
  })
)('Vector task repository ($name)', (backend) => {
  let ctx: ContractBackendContext;
  let repo: VectorTaskRepository;
  beforeAll(async () => {
    ctx = await backend.setup();
    repo = injectRepo(VectorTaskRepoToken);
  }, 120_000);
  afterAll(async () => {
    await backend.teardown();
  }, 120_000);
  beforeEach(async () => {
    await ctx.clearAll();
  });

  const mongoModel = () =>
    getDbRuntime('mongo').bindMongoModel<VectorTaskMongoDoc, Model<VectorTaskMongoDoc>>(
      vectorTaskMongoCollection
    );
  const obDb = () => getOceanBaseExecutor<VectorTaskDatabase>({ datasource: 'main' });

  const serverTimeMs = async () => {
    if (ctx.dialect === 'oceanbase') {
      const res = await sql<{ now_utc: Date | string }>`SELECT UTC_TIMESTAMP(3) AS now_utc`.execute(
        obDb()
      );
      const raw = res.rows[0]?.now_utc;
      return raw instanceof Date ? raw.getTime() : new Date(`${raw}Z`).getTime();
    }
    return (await getCurrentMongoServerTime(vectorTaskMongoCollection)).getTime();
  };

  const countAll = async () => {
    if (ctx.dialect === 'oceanbase') {
      const row = await obDb()
        .selectFrom(VectorTaskTableName)
        .select((eb) => eb.fn.countAll<string | number>().as('cnt'))
        .executeTakeFirst();
      return Number(row?.cnt ?? 0);
    }
    return mongoModel().countDocuments();
  };

  const countUnclaimed = async () => {
    if (ctx.dialect === 'oceanbase') {
      const row = await obDb()
        .selectFrom(VectorTaskTableName)
        .select((eb) => eb.fn.countAll<string | number>().as('cnt'))
        .where('lease_token', 'is', null)
        .executeTakeFirst();
      return Number(row?.cnt ?? 0);
    }
    return mongoModel().countDocuments({ leaseToken: { $exists: false } });
  };

  const readRawById = async (id: string) => {
    if (ctx.dialect === 'oceanbase') {
      const row = await obDb()
        .selectFrom(VectorTaskTableName)
        .select(['_id', 'expired_time', 'lease_token', 'vector_ids'])
        .where('_id', '=', id)
        .executeTakeFirst();
      if (!row) return null;
      return {
        _id: row._id,
        expiredTime: row.expired_time,
        ...(row.lease_token !== null ? { leaseToken: row.lease_token } : {}),
        ...(row.vector_ids !== null
          ? {
              vectorIds:
                typeof row.vector_ids === 'string' ? JSON.parse(row.vector_ids) : row.vector_ids
            }
          : {})
      };
    }
    return mongoModel().findById(id).lean();
  };

  const expire = async (targetTime = new Date(0)) => {
    if (ctx.dialect === 'oceanbase') {
      await obDb().updateTable(VectorTaskTableName).set({ expired_time: targetTime }).execute();
      return;
    }
    await mongoModel().updateMany({}, { $set: { expiredTime: targetTime } });
  };

  const setExpiredTimeById = async (id: string, targetTime: Date) => {
    if (ctx.dialect === 'oceanbase') {
      await obDb()
        .updateTable(VectorTaskTableName)
        .set({ expired_time: targetTime })
        .where('_id', '=', id)
        .execute();
      return;
    }
    await mongoModel().updateOne({ _id: id }, { $set: { expiredTime: targetTime } });
  };

  it('allows publication for 30 minutes and rechecks unknown writes after two hours', async () => {
    const start = await serverTimeMs();
    const id = await repo.register(scope);
    const deadline = async () => (await readRawById(id))!.expiredTime.getTime();
    const registeredAt = (await deadline()) - 30 * 60_000;
    expect(registeredAt).toBeGreaterThanOrEqual(start);
    expect(registeredAt).toBeLessThanOrEqual(await serverTimeMs());

    await expire();
    const tasks = await repo.claim({ ...scope, id });
    expect(tasks).toHaveLength(1);
    const beforeRenew = await serverTimeMs();
    await repo.renew(tasks, true);
    const renewedAt = (await deadline()) - 2 * 60 * 60_000;
    expect(renewedAt).toBeGreaterThanOrEqual(beforeRenew);
    expect(renewedAt).toBeLessThanOrEqual(await serverTimeMs());
  });

  it('atomically converts a registration to bounded batches and rolls back a failed publication', async () => {
    const writingId = await repo.register(scope);
    await repo.confirmWrite(writingId);
    const vectorIds = Array.from({ length: 501 }, (_, i) => String(i + 1));
    await expect(
      runInTransaction(async (tx) => {
        await repo.publish({ writingId, scope, vectorIds, tx });
        throw new Error('abort publication');
      })
    ).rejects.toThrow('abort publication');
    expect(await countAll()).toBe(1);
    expect(await readRawById(writingId)).not.toHaveProperty('vectorIds');
    expect(await repo.hasPublisher(scope)).toBe(true);
    const ids = await runInTransaction((tx) => repo.publish({ writingId, scope, vectorIds, tx }));
    expect(ids).toHaveLength(2);
    expect(ids[0]).toBe(writingId);
    expect(await repo.hasPublisher(scope)).toBe(false);
    expect((await readRawById(writingId))?.vectorIds).toEqual(vectorIds.slice(0, 500));
    expect((await readRawById(ids[1]!))?.vectorIds).toEqual(['501']);
  });

  it('rejects a plain session and foreign dialect tx before validation or leasing', async () => {
    const id = await repo.register(scope);
    await expire();

    if (ctx.dialect === 'mongo') {
      const session = await mongoModel().db.startSession();
      const tx = createManagedDbSession({
        dialect: 'mongo',
        datasource: 'main',
        nativeTx: session
      });
      try {
        await expect(repo.claim({ storeKey: scope.storeKey, tx: tx.session })).rejects.toThrow(
          DbConfigurationError
        );
      } finally {
        tx.dispose();
        await session.endSession();
      }
    }

    const foreignDialect = ctx.dialect === 'mongo' ? 'oceanbase' : 'mongo';
    const foreignManaged = createManagedDbSession({
      dialect: foreignDialect,
      datasource: 'main',
      nativeTx: {}
    });
    try {
      await expect(
        repo.publish({
          scope: { ...scope, storeKey: '' },
          vectorIds: [],
          tx: foreignManaged.session
        })
      ).rejects.toThrow(DbConfigurationError);
      await expect(
        repo.registerDeletions({
          groups: ctx.dialect === 'mongo' ? [{ scope, vectorIds: ['v-bad-tx'] }] : [],
          tx: foreignManaged.session
        })
      ).rejects.toThrow(DbConfigurationError);
      await expect(
        repo.claim({ storeKey: scope.storeKey, tx: foreignManaged.session })
      ).rejects.toThrow(DbConfigurationError);
      const assertOpenSpy = vi.spyOn(getDbRuntime(), 'assertOpen').mockImplementationOnce(() => {
        throw new DbConfigurationError('DbRuntime is closed');
      });
      try {
        await expect(repo.claim({ storeKey: scope.storeKey, id: 'not-an-id' })).rejects.toThrow(
          DbConfigurationError
        );
        expect(assertOpenSpy).toHaveBeenCalledTimes(1);
      } finally {
        assertOpenSpy.mockRestore();
      }
    } finally {
      foreignManaged.dispose();
    }

    expect(await readRawById(id)).not.toHaveProperty('leaseToken');
  });

  it('only groups expired writes from the same store, team, dataset and collection', async () => {
    const first = await repo.register(scope);
    const second = await repo.register(scope);
    await repo.register({ ...scope, storeKey: 'pg:other' });
    await repo.register({ ...scope, storeKey: `${scope.storeKey} ` });
    await repo.register({ ...scope, teamId: createEntityId() });
    await repo.register({ ...scope, datasetId: createEntityId() });
    await repo.register({ ...scope, collectionId: createEntityId() });
    await expire();
    await setExpiredTimeById(first, new Date(0 - 1000));
    await repo.register(scope);

    const group = await claimDue(repo);
    expect(group.map((task) => task._id)).toEqual([first, second]);
    expect(await repo.hasPublisher(scope)).toBe(true);
    await repo.complete(group);
    expect(await countUnclaimed()).toBe(6);
  });

  it('isolates scopes and permanently fences late publication and superseded leases', async () => {
    const writingId = await repo.register(scope);
    await repo.confirmWrite(writingId);
    const publish = (collectionId = scope.collectionId) =>
      runInTransaction((tx) =>
        repo.publish({ scope: { ...scope, collectionId }, writingId, tx, vectorIds: [] })
      );
    await expect(publish(createEntityId())).rejects.toThrow('expired or claimed');
    expect(await claimDue(repo)).toHaveLength(0);
    await expire();
    await expect(publish()).rejects.toThrow('expired or claimed');
    expect(await claimDue(repo, 'pg:other')).toHaveLength(0);
    expect(await claimDue(repo, `${scope.storeKey} `)).toHaveLength(0);
    const first = await claimDue(repo);
    expect(first[0]!._id).toBe(writingId);
    await expect(publish()).rejects.toThrow('expired or claimed');
    expect(await claimDue(repo)).toHaveLength(0);
    await expire();
    const next = await claimDue(repo);
    expect(next[0]!.leaseToken).not.toBe(first[0]!.leaseToken);
    await expect(repo.complete(first)).rejects.toThrow('lease lost');
    await expect(repo.renew(first)).rejects.toThrow('lease lost');
    await repo.complete(next);
    expect(await countAll()).toBe(0);
  });

  it('claims concurrent deletion tasks without duplicates and rolls back partial complete on lease loss', async () => {
    if (ctx.dialect !== 'oceanbase') {
      return;
    }
    const taskCount = 6;
    const groups = Array.from({ length: taskCount }, (_, i) => ({
      scope: {
        storeKey: scope.storeKey,
        teamId: createEntityId(),
        datasetId: createEntityId(),
        collectionId: createEntityId()
      },
      vectorIds: [`cvec-${i}`]
    }));
    await repo.registerDeletions({ groups });

    const claimedBatches = await Promise.all(
      Array.from({ length: taskCount }, () => claimDue(repo))
    );
    const claimedTasks = claimedBatches.flat();
    expect(claimedTasks).toHaveLength(taskCount);
    expect(new Set(claimedTasks.map((t) => t._id)).size).toBe(taskCount);

    // 同一租约批（2 条过期 writing 任务）：篡改第 2 条数据库租约模拟并发失锁，确认 renew 与 complete 事务均整体回滚
    const pairScope = {
      storeKey: 'pg:rollback-pair',
      teamId: createEntityId(),
      datasetId: createEntityId(),
      collectionId: createEntityId()
    };
    const pairId1 = await repo.register(pairScope);
    const pairId2 = await repo.register(pairScope);
    await obDb()
      .updateTable(VectorTaskTableName)
      .set({ expired_time: new Date(0) })
      .where('_id', 'in', [pairId1, pairId2])
      .execute();
    const pairBatch = await runInTransaction(
      (tx) => repo.claim({ storeKey: pairScope.storeKey, tx }),
      { repos: [VectorTaskRepoToken] }
    );
    expect(pairBatch).toHaveLength(2);
    const firstBefore = await readRawById(pairBatch[0]!._id);
    await obDb()
      .updateTable(VectorTaskTableName)
      .set({ lease_token: createEntityId() })
      .where('_id', '=', pairBatch[1]!._id)
      .execute();

    await expect(repo.renew(pairBatch, true)).rejects.toThrow('Vector task lease lost');
    const firstAfterRenew = await readRawById(pairBatch[0]!._id);
    expect(firstAfterRenew?.expiredTime.getTime()).toBe(firstBefore?.expiredTime.getTime());

    await expect(repo.complete(pairBatch)).rejects.toThrow('Vector task lease lost');
    expect(await readRawById(pairBatch[0]!._id)).not.toBeNull();
    expect(await countAll()).toBe(taskCount + 2);
  });

  it('uses declared OceanBase indexes across vectorTask queries (EXPLAIN)', async () => {
    if (ctx.dialect !== 'oceanbase') {
      return;
    }
    const db = obDb();
    const noiseRows = Array.from({ length: 200 }, (_, i) => ({
      _id: createEntityId(),
      type: 'writing' as const,
      store_key: `pg:noise-${i % 20}`,
      team_id: createEntityId(),
      dataset_id: createEntityId(),
      collection_id: createEntityId(),
      vector_ids: null,
      expired_time: new Date(Date.now() + 30 * 60_000),
      lease_token: null,
      write_completed: null
    }));
    await db.insertInto(VectorTaskTableName).values(noiseRows).execute();
    const targetWritingId = await repo.register(scope);
    await repo.confirmWrite(targetWritingId);
    await expire();
    await sql.raw(`ANALYZE TABLE \`${VectorTaskTableName}\``).execute(db);

    const explainRun = async (run: () => Promise<unknown>, targetExecutor = db.getExecutor()) => {
      const spy = vi.spyOn(targetExecutor, 'executeQuery');
      const captured: CompiledQuery[] = [];
      try {
        await run();
        for (const call of spy.mock.calls) {
          if (call[0] !== undefined) {
            captured.push(call[0]);
          }
        }
      } finally {
        spy.mockRestore();
      }
      expect(captured.length).toBeGreaterThan(0);
      for (const query of captured) {
        const trimmed = query.sql.trim().toLowerCase();
        if (trimmed.startsWith('select ') && trimmed.includes('utc_timestamp')) {
          continue;
        }
        if (trimmed.startsWith('insert ')) {
          continue;
        }
        const explainRes = await db.executeQuery<Record<string, unknown>>(
          CompiledQuery.raw(`EXPLAIN ${query.sql}`, [...query.parameters])
        );
        expect(JSON.stringify(explainRes.rows)).not.toContain('TABLE FULL SCAN');
      }
    };

    await explainRun(() => repo.hasPublisher(scope));
    await explainRun(() => repo.confirmWrite(targetWritingId));
    await runInTransaction(
      async (tx) => {
        const txExecutor = getOceanBaseExecutor<VectorTaskDatabase>({ tx }).getExecutor();
        await explainRun(() => repo.claim({ storeKey: scope.storeKey, tx }), txExecutor);
      },
      { repos: [VectorTaskRepoToken] }
    );
    await db
      .updateTable(VectorTaskTableName)
      .set({ lease_token: null, expired_time: new Date(Date.now() + 60_000) })
      .where('_id', '=', targetWritingId)
      .execute();
    await runInTransaction(
      async (tx) => {
        const txExecutor = getOceanBaseExecutor<VectorTaskDatabase>({ tx }).getExecutor();
        await explainRun(
          () => repo.publish({ scope, writingId: targetWritingId, vectorIds: ['v1'], tx }),
          txExecutor
        );
      },
      { repos: [VectorTaskRepoToken] }
    );
    const claimed = await repo.claim({ storeKey: scope.storeKey, id: targetWritingId });
    expect(claimed).toHaveLength(1);
    await explainRun(() => repo.renew(claimed));
    await explainRun(() => repo.complete(claimed));
    expect(noiseRows.length).toBe(200);
  }, 60_000);
});
