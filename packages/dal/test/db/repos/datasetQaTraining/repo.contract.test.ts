import { sql } from 'kysely';
import { Types, type Model } from 'mongoose';
import { ZodError } from 'zod';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createEntityId } from '@fastgpt/global/common/string/entityId';
import { UNKNOWN_ENUM_VALUE } from '@fastgpt/global/common/zod/enum';
import { injectRepo } from '@fastgpt/dal/db/container';
import { DbConfigurationError, DbUniqueConflictError } from '@fastgpt/dal/db/errors';
import {
  DEFAULT_OCEANBASE_INSERT_CHUNK_SIZE,
  getOceanBaseExecutor
} from '@fastgpt/dal/db/oceanbase/base';
import { getDbRuntime } from '@fastgpt/dal/db/runtime';
import { createContractBackends, type ContractBackendContext } from '@fastgpt/dal/testing';
import { createManagedDbSession, runInTransaction } from '@fastgpt/dal/db/transaction';
import { DatasetQaTrainingRepoToken } from '@fastgpt/dal/db/repos/datasetQaTraining/repo';
import { DatasetQaTrainingDomainReadSchema } from '@fastgpt/dal/db/repos/datasetQaTraining/repo.type';
import {
  DatasetQaTrainingCollectionName,
  datasetQaTrainingMongoCollection,
  type DatasetQaTrainingMongoDoc
} from '../../../../db/repos/datasetQaTraining/mongo/schema';
import { createOceanBaseExplainCapture } from '../oceanbaseExplainTestHelpers';
import {
  DATASET_QA_TRAINING_OCEANBASE_DDL,
  DatasetQaTrainingTableName,
  type DatasetQaTrainingDatabase
} from '../../../../db/repos/datasetQaTraining/oceanbase/table';

describe('DatasetQaTrainingRepository schema & index invariants', () => {
  it('rejects non-Date persisted timestamps in read schema while normalizing legacy null to undefined (no z.coerce.date)', () => {
    const id = createEntityId();
    const nullDateParsed = DatasetQaTrainingDomainReadSchema.parse({
      _id: id,
      teamId: id,
      tmbId: id,
      datasetId: id,
      collectionId: id,
      q: 'hello',
      createTime: null,
      updateTime: null
    });
    expect(nullDateParsed.createTime).toBeUndefined();
    expect(nullDateParsed.updateTime).toBeUndefined();

    for (const invalidDate of [
      '',
      '2026-12-01T00:00:00.000Z',
      0,
      1700000000000,
      new Date(Number.NaN)
    ]) {
      expect(
        DatasetQaTrainingDomainReadSchema.safeParse({
          _id: id,
          teamId: id,
          tmbId: id,
          datasetId: id,
          collectionId: id,
          q: 'hello',
          createTime: invalidDate,
          updateTime: new Date()
        }).success
      ).toBe(false);
      expect(
        DatasetQaTrainingDomainReadSchema.safeParse({
          _id: id,
          teamId: id,
          tmbId: id,
          datasetId: id,
          collectionId: id,
          q: 'hello',
          createTime: new Date(),
          updateTime: invalidDate
        }).success
      ).toBe(false);
    }
  });

  it('declares document-stage index with chunk ordering and no TTL expiry', () => {
    expect(datasetQaTrainingMongoCollection.indexes).toEqual([
      {
        key: { teamId: 1, datasetId: 1, collectionId: 1, status: 1, chunkIndex: 1, _id: 1 },
        options: { name: 'fg_dataset_qa_training_scope_stage_order' }
      }
    ]);
  });
});

const backends = createContractBackends({
  mongoCollections: [datasetQaTrainingMongoCollection],
  oceanBaseTables: [DatasetQaTrainingTableName],
  oceanBaseDdls: [DATASET_QA_TRAINING_OCEANBASE_DDL]
});

describe.each(backends)('DatasetQaTrainingRepository contract ($name)', (backend) => {
  let ctx!: ContractBackendContext;

  const insertLegacyRow = async ({
    id,
    teamId,
    tmbId,
    datasetId,
    collectionId,
    q,
    chunkIndex,
    status,
    errorMsg,
    createTime,
    updateTime,
    includeStatus = true
  }: {
    id: string;
    teamId: string;
    tmbId: string;
    datasetId: string;
    collectionId: string;
    q: string;
    chunkIndex: number | null;
    status?: string | null;
    errorMsg?: string | null;
    createTime: Date;
    updateTime: Date;
    includeStatus?: boolean;
  }) => {
    if (ctx.dialect === 'oceanbase') {
      await ctx.insertRawRow({
        table: DatasetQaTrainingTableName,
        row: {
          _id: id,
          team_id: teamId,
          tmb_id: tmbId,
          dataset_id: datasetId,
          collection_id: collectionId,
          q,
          chunk_index: chunkIndex,
          ...(includeStatus ? { status: status ?? null } : { status: null }),
          ...(errorMsg !== undefined ? { error_msg: errorMsg } : {}),
          create_time: createTime,
          update_time: updateTime
        }
      });
      return;
    }

    await ctx.insertRawRow({
      table: DatasetQaTrainingCollectionName,
      row: {
        _id: new Types.ObjectId(id),
        teamId: new Types.ObjectId(teamId),
        tmbId: new Types.ObjectId(tmbId),
        datasetId: new Types.ObjectId(datasetId),
        collectionId: new Types.ObjectId(collectionId),
        q,
        chunkIndex,
        ...(includeStatus ? { status: status ?? null } : {}),
        ...(errorMsg !== undefined ? { errorMsg } : {}),
        createTime,
        updateTime
      }
    });
  };

  beforeAll(async () => {
    ctx = await backend.setup();
  }, 120_000);

  afterAll(async () => {
    await backend.teardown();
  }, 120_000);

  beforeEach(async () => {
    await ctx.clearAll();
  });

  it('supports createMany, ordered list, markFailed, retryMany, countByCollections, and delete operations', async () => {
    const repo = injectRepo(DatasetQaTrainingRepoToken);
    const teamId = createEntityId();
    const tmbId = createEntityId();
    const datasetId = createEntityId();
    const colA = createEntityId();
    const colB = createEntityId();

    const created = await repo.createMany({
      items: [
        { teamId, tmbId, datasetId, collectionId: colA, q: 'second', chunkIndex: 2.5 },
        { teamId, tmbId, datasetId, collectionId: colA, q: 'first', chunkIndex: 1.25 },
        {
          teamId,
          tmbId,
          datasetId,
          collectionId: colB,
          q: 'other',
          chunkIndex: 0,
          status: 'error',
          errorMsg: 'boom'
        }
      ]
    });
    expect(created).toHaveLength(3);

    const ordered = await repo.list({
      teamId,
      datasetId,
      collectionId: colA,
      status: 'active',
      sort: 'chunkOrder'
    });
    expect(ordered.map((item) => item.q)).toEqual(['first', 'second']);
    expect(ordered.map((item) => item.chunkIndex)).toEqual([1.25, 2.5]);

    const marked = await repo.markFailed({
      teamId,
      datasetId,
      collectionId: colA,
      id: ordered[0]._id,
      errorMsg: 'llm error'
    });
    expect(marked).toBe(true);

    const counts = await repo.countByCollections({
      teamId,
      datasetId,
      collectionIds: [colA, colB]
    });
    expect(counts).toEqual(
      expect.arrayContaining([
        { _id: colA, activeCount: 1, finalErrorCount: 1 },
        { _id: colB, activeCount: 0, finalErrorCount: 1 }
      ])
    );

    const editable = await repo.findOneEditable({
      teamId,
      datasetId,
      collectionId: colA,
      taskId: ordered[0]._id
    });
    expect(editable?.errorMsg).toBe('llm error');

    const retried = await repo.retryMany({
      teamId,
      datasetId,
      collectionId: colA,
      taskId: ordered[0]._id,
      edit: { q: 'updated first', chunkIndex: 3 }
    });
    expect(retried).toBe(1);

    const reloaded = await repo.findById({
      id: ordered[0]._id,
      scope: { teamId, datasetId, collectionId: colA }
    });
    expect(reloaded).toMatchObject({
      q: 'updated first',
      chunkIndex: 3,
      status: 'active'
    });
    expect(reloaded?.errorMsg).toBeUndefined();

    expect(
      await repo.deleteOne({ id: ordered[0]._id, teamId, datasetId, collectionId: colA })
    ).toBe(1);
    expect(await repo.exists({ id: ordered[0]._id })).toBe(false);
    expect(await repo.deleteMany({ datasetIds: [] })).toBe(0);
    expect(await repo.deleteMany({ teamId: 'invalid-id' })).toBe(0);
    expect(await Reflect.apply(repo.deleteMany, repo, [{}])).toBe(0);
    expect(await repo.count({ teamId, datasetId })).toBe(2);
    expect(await repo.deleteMany({ teamId, datasetId })).toBe(2);
    expect(await repo.count({ teamId, datasetId })).toBe(0);
  });

  it('commits and rolls back atomically inside runInTransaction', async () => {
    const repo = injectRepo(DatasetQaTrainingRepoToken);
    const teamId = createEntityId();
    const tmbId = createEntityId();
    const datasetId = createEntityId();
    const collectionId = createEntityId();

    await expect(
      runInTransaction(async (tx) => {
        await repo.createMany({
          items: [{ teamId, tmbId, datasetId, collectionId, q: 'rollback-me' }],
          tx
        });
        expect(await repo.exists({ teamId, datasetId, collectionId, tx })).toBe(true);
        throw new Error('force rollback');
      })
    ).rejects.toThrow('force rollback');

    expect(await repo.exists({ teamId, datasetId, collectionId })).toBe(false);

    await runInTransaction(async (tx) => {
      await repo.createMany({
        items: [{ teamId, tmbId, datasetId, collectionId, q: 'commit-me' }],
        tx
      });
    });
    expect(await repo.count({ teamId, datasetId, collectionId })).toBe(1);
  });

  it('maps duplicate _id in createMany to DbUniqueConflictError, intersects singular/plural filters, and normalizes legacy nulls', async () => {
    const repo = injectRepo(DatasetQaTrainingRepoToken);
    const teamId = createEntityId();
    const tmbId = createEntityId();
    const datasetA = createEntityId();
    const datasetB = createEntityId();
    const collectionId = createEntityId();
    const fixedId = createEntityId();

    await repo.createMany({
      items: [{ _id: fixedId, teamId, tmbId, datasetId: datasetA, collectionId, q: 'first' }]
    });
    await expect(
      repo.createMany({
        items: [{ _id: fixedId, teamId, tmbId, datasetId: datasetA, collectionId, q: 'dup' }]
      })
    ).rejects.toThrow(DbUniqueConflictError);

    expect(
      await repo.exists({
        teamId,
        datasetId: datasetA,
        collectionId,
        collectionIds: [createEntityId()]
      })
    ).toBe(false);
    expect(
      await repo.exists({
        teamId,
        datasetId: datasetA,
        collectionId,
        collectionIds: [collectionId, createEntityId()]
      })
    ).toBe(true);
    expect(
      await repo.deleteMany({
        teamId,
        datasetId: datasetA,
        datasetIds: [datasetB]
      })
    ).toBe(0);
    expect(await repo.count({ teamId, datasetId: datasetA })).toBe(1);

    const legacyId = createEntityId();
    const now = new Date();
    await insertLegacyRow({
      id: legacyId,
      teamId,
      tmbId,
      datasetId: datasetA,
      collectionId,
      q: 'legacy-q',
      chunkIndex: null,
      status: null,
      errorMsg: null,
      createTime: now,
      updateTime: now
    });
    const loaded = await repo.findById({ id: legacyId });
    expect(loaded).toMatchObject({
      _id: legacyId,
      q: 'legacy-q',
      chunkIndex: 0,
      status: 'active',
      errorMsg: undefined
    });
  });

  it('validates tx dialect and datasource before empty/invalid early exits on both backends', async () => {
    const repo = injectRepo(DatasetQaTrainingRepoToken);
    const teamId = createEntityId();
    const datasetId = createEntityId();
    const collectionId = createEntityId();
    const foreignDialect = ctx.dialect === 'mongo' ? 'oceanbase' : 'mongo';

    expect(await repo.createMany({ items: [] })).toEqual([]);

    const foreignManaged = createManagedDbSession({
      dialect: foreignDialect,
      datasource: 'main',
      nativeTx: {}
    });
    const logManaged = createManagedDbSession({
      dialect: ctx.dialect,
      datasource: 'log',
      nativeTx: {}
    });

    try {
      for (const badTx of [foreignManaged.session, logManaged.session]) {
        await expect(repo.createMany({ items: [], tx: badTx })).rejects.toThrow(
          DbConfigurationError
        );
        await expect(repo.findById({ id: 'invalid-id', tx: badTx })).rejects.toThrow(
          DbConfigurationError
        );
        await expect(
          repo.findOneEditable({
            teamId,
            datasetId,
            collectionId,
            taskId: 'invalid-id',
            includeActive: true,
            tx: badTx
          })
        ).rejects.toThrow(DbConfigurationError);
        await expect(repo.list({ teamId, limit: 0, tx: badTx })).rejects.toThrow(
          DbConfigurationError
        );
        await expect(repo.exists({ teamId: 'invalid', tx: badTx })).rejects.toThrow(
          DbConfigurationError
        );
        await expect(repo.count({ teamId: 'invalid', tx: badTx })).rejects.toThrow(
          DbConfigurationError
        );
        await expect(
          repo.countByCollections({ teamId, datasetId, collectionIds: [], tx: badTx })
        ).rejects.toThrow(DbConfigurationError);
        await expect(
          repo.markFailed({
            teamId,
            datasetId,
            collectionId,
            id: 'invalid',
            errorMsg: 'x',
            tx: badTx
          })
        ).rejects.toThrow(DbConfigurationError);
        await expect(
          repo.retryMany({
            teamId,
            datasetId,
            collectionId,
            taskId: 'invalid-id',
            includeActive: true,
            edit: { q: 'ignored' },
            tx: badTx
          })
        ).rejects.toThrow(DbConfigurationError);
        await expect(repo.deleteOne({ id: 'invalid', tx: badTx })).rejects.toThrow(
          DbConfigurationError
        );
        await expect(repo.deleteMany({ datasetIds: [], tx: badTx })).rejects.toThrow(
          DbConfigurationError
        );
      }
    } finally {
      foreignManaged.dispose();
      logManaged.dispose();
    }
  });

  it('normalizes missing/null status to active, degrades unknown persisted status to unknown, and rejects unknown status on write', async () => {
    const repo = injectRepo(DatasetQaTrainingRepoToken);
    const teamId = createEntityId();
    const tmbId = createEntityId();
    const datasetId = createEntityId();
    const collectionId = createEntityId();
    const missingStatusId = createEntityId();
    const nullStatusId = createEntityId();
    const unknownStatusId = createEntityId();
    const now = new Date();

    await Promise.all([
      insertLegacyRow({
        id: missingStatusId,
        teamId,
        tmbId,
        datasetId,
        collectionId,
        q: 'missing-status',
        chunkIndex: 0,
        includeStatus: false,
        createTime: now,
        updateTime: now
      }),
      insertLegacyRow({
        id: nullStatusId,
        teamId,
        tmbId,
        datasetId,
        collectionId,
        q: 'null-status',
        chunkIndex: 1,
        status: null,
        createTime: now,
        updateTime: now
      }),
      insertLegacyRow({
        id: unknownStatusId,
        teamId,
        tmbId,
        datasetId,
        collectionId,
        q: 'future-status',
        chunkIndex: 2,
        status: 'paused_v2',
        createTime: now,
        updateTime: now
      })
    ]);

    expect((await repo.findById({ id: missingStatusId }))?.status).toBe('active');
    expect((await repo.findById({ id: nullStatusId }))?.status).toBe('active');
    expect((await repo.findById({ id: unknownStatusId }))?.status).toBe(UNKNOWN_ENUM_VALUE);

    const allItems = await repo.list({ teamId, datasetId, collectionId });
    expect(allItems.map((item) => [item._id, item.status])).toEqual([
      [missingStatusId, 'active'],
      [nullStatusId, 'active'],
      [unknownStatusId, UNKNOWN_ENUM_VALUE]
    ]);
    expect(await repo.list({ teamId, datasetId, collectionId, status: 'active' })).toEqual([]);
    expect(
      await repo.countByCollections({ teamId, datasetId, collectionIds: [collectionId] })
    ).toEqual([{ _id: collectionId, activeCount: 0, finalErrorCount: 0 }]);

    const [activeItem, errorItem] = await repo.createMany({
      items: [
        { teamId, tmbId, datasetId, collectionId, q: 'active-q', chunkIndex: 3, status: 'active' },
        {
          teamId,
          tmbId,
          datasetId,
          collectionId,
          q: 'error-q',
          chunkIndex: 4,
          status: 'error',
          errorMsg: 'failed'
        }
      ]
    });

    expect(
      await repo.findOneEditable({
        teamId,
        datasetId,
        collectionId,
        taskId: 'invalid-id',
        includeActive: true
      })
    ).toBeNull();
    expect(
      await repo.retryMany({
        teamId,
        datasetId,
        collectionId,
        taskId: 'invalid-id',
        includeActive: true,
        edit: { q: 'ignored' }
      })
    ).toBe(0);

    expect(
      await repo.findOneEditable({
        teamId,
        datasetId,
        collectionId,
        taskId: unknownStatusId,
        includeActive: true
      })
    ).toBeNull();
    expect(
      await repo.retryMany({
        teamId,
        datasetId,
        collectionId,
        taskId: unknownStatusId,
        includeActive: true,
        edit: { q: 'should-not-overwrite' }
      })
    ).toBe(0);
    expect(await repo.findById({ id: unknownStatusId })).toMatchObject({
      q: 'future-status',
      status: UNKNOWN_ENUM_VALUE
    });
    if (ctx.dialect === 'mongo') {
      const rawUnknown = await getDbRuntime()
        .bindMongoModel<DatasetQaTrainingMongoDoc, Model<DatasetQaTrainingMongoDoc>>(
          datasetQaTrainingMongoCollection
        )
        .collection.findOne({ _id: new Types.ObjectId(unknownStatusId) });
      expect(rawUnknown).toMatchObject({
        q: 'future-status',
        status: 'paused_v2'
      });
    }

    for (const [taskId, expectedStatus, nextQ] of [
      [missingStatusId, 'active', 'edited-missing'],
      [nullStatusId, 'active', 'edited-null'],
      [activeItem._id, 'active', 'edited-active'],
      [errorItem._id, 'error', 'edited-error']
    ] as const) {
      const editable = await repo.findOneEditable({
        teamId,
        datasetId,
        collectionId,
        taskId,
        includeActive: true
      });
      expect(editable).toMatchObject({
        _id: taskId,
        status: expectedStatus
      });
      expect(
        await repo.retryMany({
          teamId,
          datasetId,
          collectionId,
          taskId,
          includeActive: true,
          edit: { q: nextQ }
        })
      ).toBe(1);
      expect(await repo.findById({ id: taskId })).toMatchObject({
        q: nextQ,
        status: 'active'
      });
    }

    for (const invalidStatus of ['paused_v2', UNKNOWN_ENUM_VALUE]) {
      const error: unknown = await Promise.resolve()
        .then(() =>
          Reflect.apply(repo.createMany, repo, [
            {
              items: [{ teamId, tmbId, datasetId, collectionId, q: 'bad', status: invalidStatus }]
            }
          ])
        )
        .catch((err: unknown) => err);
      expect(error).toBeInstanceOf(ZodError);
      if (error instanceof ZodError) {
        expect(error.issues).toEqual(
          expect.arrayContaining([
            expect.objectContaining({ code: 'invalid_value', path: ['status'] })
          ])
        );
      }
    }
  });

  it('handles CHUNK_SIZE+1 batching, 80KB UTF-8 text, fractional chunkIndex, and excludedCollectionIds scan', async () => {
    const repo = injectRepo(DatasetQaTrainingRepoToken);
    const teamId = createEntityId();
    const tmbId = createEntityId();
    const datasetId = createEntityId();
    const total = DEFAULT_OCEANBASE_INSERT_CHUNK_SIZE + 1;
    const collectionIds = Array.from({ length: total }, () => createEntityId());

    const created = await repo.createMany({
      items: collectionIds.map((collectionId, idx) => ({
        teamId,
        tmbId,
        datasetId,
        collectionId,
        q: idx === 0 ? '中'.repeat(30_000) : `qa-${idx}`,
        chunkIndex: idx + 0.5,
        status: idx % 2 === 0 ? 'active' : 'error',
        ...(idx === 1 ? { errorMsg: 'e'.repeat(80_000) } : {})
      }))
    });
    expect(created).toHaveLength(total);
    expect((await repo.findById({ id: created[0]!._id }))?.q).toBe('中'.repeat(30_000));
    expect((await repo.findById({ id: created[1]!._id }))?.errorMsg).toBe('e'.repeat(80_000));

    const counts = await repo.countByCollections({ teamId, datasetId, collectionIds });
    expect(counts).toHaveLength(total);

    expect(
      await repo.exists({
        teamId,
        datasetId,
        excludedCollectionIds: collectionIds
      })
    ).toBe(false);
    expect(
      await repo.exists({
        teamId,
        datasetId,
        excludedCollectionIds: collectionIds.slice(0, total - 1)
      })
    ).toBe(true);

    expect(await repo.deleteMany({ teamId, datasetId, collectionIds })).toBe(total);
    expect(await repo.count({ teamId, datasetId })).toBe(0);
  }, 60_000);

  it('uses declared OceanBase indexes across all datasetQaTraining queries (EXPLAIN)', async () => {
    if (ctx.dialect !== 'oceanbase') {
      return;
    }
    const repo = injectRepo(DatasetQaTrainingRepoToken);
    const obDb = getOceanBaseExecutor<DatasetQaTrainingDatabase>({ datasource: 'main' });
    const teamId = createEntityId();
    const tmbId = createEntityId();
    const datasetId = createEntityId();
    const collectionId = createEntityId();

    const noiseItems = Array.from({ length: 400 }, (_, i) => ({
      teamId: i < 380 ? createEntityId() : teamId,
      tmbId,
      datasetId: i < 380 ? createEntityId() : datasetId,
      collectionId: i < 380 ? createEntityId() : collectionId,
      q: `noise-${i}`,
      chunkIndex: i,
      status: i % 2 === 0 ? ('active' as const) : ('error' as const)
    }));
    const created = await repo.createMany({ items: noiseItems });
    const target = created[created.length - 1]!;
    await sql.raw(`ANALYZE TABLE \`${DatasetQaTrainingTableName}\``).execute(obDb);

    const explainCapture = createOceanBaseExplainCapture({
      executor: obDb,
      repoToken: DatasetQaTrainingRepoToken
    });
    const assertNoFullScan = async (run: () => Promise<unknown>) => {
      const captured = await explainCapture.captureNonTx(run);
      expect(captured.length).toBeGreaterThan(0);
      const plans = await explainCapture.explainQueries(captured);
      for (const entry of plans) {
        expect(entry.plan, entry.sql).not.toMatch(/TABLE FULL SCAN/i);
      }
      return plans;
    };

    await assertNoFullScan(() =>
      repo.findById({ id: target._id, scope: { teamId, datasetId, collectionId } })
    );
    await assertNoFullScan(() =>
      repo.findOneEditable({
        teamId,
        datasetId,
        collectionId,
        taskId: target._id,
        includeActive: true
      })
    );
    await assertNoFullScan(() =>
      repo.list({
        teamId,
        datasetId,
        collectionId,
        status: 'active',
        sort: 'chunkOrder',
        limit: 20
      })
    );
    await assertNoFullScan(() =>
      repo.exists({ teamId, datasetId, collectionId, status: 'active' })
    );
    await assertNoFullScan(() => repo.count({ teamId, datasetId, collectionId, status: 'active' }));
    await assertNoFullScan(() =>
      repo.countByCollections({ teamId, datasetId, collectionIds: [collectionId] })
    );
    await assertNoFullScan(() =>
      repo.markFailed({ teamId, datasetId, collectionId, id: target._id, errorMsg: 'x' })
    );
    await assertNoFullScan(() =>
      repo.retryMany({ teamId, datasetId, collectionId, taskId: target._id, includeActive: true })
    );
    await assertNoFullScan(() =>
      repo.deleteOne({ id: target._id, teamId, datasetId, collectionId })
    );
    const deleteManyCaptured = await explainCapture.captureRolledBackTx((tx) =>
      repo.deleteMany({ teamId, datasetId, collectionId, tx })
    );
    expect(deleteManyCaptured.length).toBeGreaterThan(0);
    for (const entry of await explainCapture.explainQueries(deleteManyCaptured)) {
      expect(entry.plan, entry.sql).not.toMatch(/TABLE FULL SCAN/i);
    }
  }, 60_000);

  it('supports NO_BACKSLASH_ESCAPES write-through JSON metadata and backslash strings in SeekDB', async () => {
    if (ctx.dialect !== 'oceanbase') {
      return;
    }
    const repo = injectRepo(DatasetQaTrainingRepoToken);
    const obDb = getOceanBaseExecutor<DatasetQaTrainingDatabase>({ datasource: 'main' });
    const teamId = createEntityId();
    const tmbId = createEntityId();
    const datasetId = createEntityId();
    const collectionId = createEntityId();
    const bsQ = 'qa\\path\\quote"here';
    const bsError = 'err\\detail"line';
    const bsMeta = { path: 'a\\b', quoted: 'hello "world"' };

    await obDb.transaction().execute(async (trx) => {
      const modeRes = await sql<{ mode: string }>`SELECT @@SESSION.sql_mode AS mode`.execute(trx);
      const originalMode = modeRes.rows[0]?.mode ?? '';
      await sql`SET SESSION sql_mode = CONCAT(@@SESSION.sql_mode, ',NO_BACKSLASH_ESCAPES')`.execute(
        trx
      );
      const managed = createManagedDbSession({
        dialect: 'oceanbase',
        datasource: 'main',
        nativeTx: trx
      });
      try {
        const [created] = await repo.createMany({
          items: [
            {
              teamId,
              tmbId,
              datasetId,
              collectionId,
              q: bsQ,
              dataMetadata: bsMeta,
              chunkIndex: 0
            }
          ],
          tx: managed.session
        });
        const reloaded = await repo.findById({
          id: created!._id,
          scope: { teamId, datasetId, collectionId },
          tx: managed.session
        });
        expect(reloaded?.q).toBe(bsQ);
        expect(reloaded?.dataMetadata).toEqual(bsMeta);
        expect(
          await repo.markFailed({
            teamId,
            datasetId,
            collectionId,
            id: created!._id,
            errorMsg: bsError,
            tx: managed.session
          })
        ).toBe(true);
        const failed = await repo.findById({
          id: created!._id,
          scope: { teamId, datasetId, collectionId },
          tx: managed.session
        });
        expect(failed?.errorMsg).toBe(bsError);
        expect(
          await repo.retryMany({
            teamId,
            datasetId,
            collectionId,
            taskId: created!._id,
            edit: { q: `${bsQ}\\v2` },
            tx: managed.session
          })
        ).toBe(1);
        const retried = await repo.findById({
          id: created!._id,
          scope: { teamId, datasetId, collectionId },
          tx: managed.session
        });
        expect(retried?.q).toBe(`${bsQ}\\v2`);
        expect(
          await repo.deleteOne({
            id: created!._id,
            teamId,
            datasetId,
            collectionId,
            tx: managed.session
          })
        ).toBe(1);
      } finally {
        managed.dispose();
        await sql`SET SESSION sql_mode = ${originalMode}`.execute(trx);
      }
    });
  });
});
