import { sql, type Kysely } from 'kysely';
import { Types, type Model } from 'mongoose';
import { ZodError } from 'zod';
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { createEntityId } from '@fastgpt/global/common/string/entityId';
import { UNKNOWN_ENUM_VALUE } from '@fastgpt/global/common/zod/enum';
import {
  DatasetDataIndexStageEnum,
  DatasetDataIndexStatusEnum,
  DatasetDataIndexTypeEnum
} from '@fastgpt/global/core/dataset/data/constants';
import { injectRepo } from '@fastgpt/dal/db/container';
import { DbConfigurationError, DbUniqueConflictError } from '@fastgpt/dal/db/errors';
import { MAX_MONGO_INSERT_CHUNK_SIZE } from '@fastgpt/dal/db/mongo/query';
import {
  DEFAULT_OCEANBASE_INSERT_CHUNK_SIZE,
  getOceanBaseExecutor
} from '@fastgpt/dal/db/oceanbase/base';
import { DatasetDataRepoToken } from '@fastgpt/dal/db/repos/datasetData/repo';
import type { DatasetDataRepository } from '@fastgpt/dal/db/repos/datasetData/repo.type';
import { getDbRuntime } from '../../../../db/runtime';
import { createManagedDbSession, runInTransaction } from '../../../../db/transaction';
import {
  assertLegacyMongoIndexUpgradeInPlace,
  captureAndExplainMongoQuery,
  createContractBackends,
  createMongoTestHarness,
  inspectMongoExplainResult,
  type ContractBackendContext
} from '@fastgpt/dal/testing';
import {
  datasetDataMongoCollection,
  type DatasetDataMongoDoc
} from '../../../../db/repos/datasetData/mongo/schema';
import { createOceanBaseExplainCapture } from '../oceanbaseExplainTestHelpers';
import {
  DATASET_DATA_INDEX_OCEANBASE_DDL,
  DATASET_DATA_INDEXES_STATE,
  DATASET_DATA_OCEANBASE_DDL,
  DatasetDataIndexTableName,
  DatasetDataTableName,
  type DatasetDataDatabase
} from '../../../../db/repos/datasetData/oceanbase/table';

const backends = createContractBackends({
  mongoCollections: [datasetDataMongoCollection],
  oceanBaseTables: [DatasetDataTableName, DatasetDataIndexTableName],
  oceanBaseDdls: [DATASET_DATA_OCEANBASE_DDL, DATASET_DATA_INDEX_OCEANBASE_DDL]
});

const getObDb = (): Kysely<DatasetDataDatabase> =>
  getOceanBaseExecutor<DatasetDataDatabase>({ datasource: 'main' });

const computeOldestHistoryTime = (history: unknown): Date | null => {
  if (!Array.isArray(history)) {
    return null;
  }
  let oldest: Date | null = null;
  for (const item of history) {
    if (item === null || typeof item !== 'object') {
      continue;
    }
    const raw = (item as Record<string, unknown>).updateTime;
    const parsed =
      raw instanceof Date ? raw : typeof raw === 'string' && raw.length > 0 ? new Date(raw) : null;
    if (parsed !== null && !Number.isNaN(parsed.getTime())) {
      if (oldest === null || parsed.getTime() < oldest.getTime()) {
        oldest = parsed;
      }
    }
  }
  return oldest;
};

describe.each(backends)('DatasetDataRepository contract ($name)', (backend) => {
  let ctx!: ContractBackendContext;
  let repo!: DatasetDataRepository;

  const seedRawDoc = async (doc: Record<string, unknown>): Promise<string> => {
    const rawId = doc._id;
    const idHex =
      rawId instanceof Types.ObjectId
        ? rawId.toHexString()
        : typeof rawId === 'string'
          ? rawId.toLowerCase()
          : createEntityId();

    if (ctx.dialect === 'mongo') {
      const toOid = (val: unknown) =>
        val instanceof Types.ObjectId
          ? val
          : typeof val === 'string' && Types.ObjectId.isValid(val)
            ? new Types.ObjectId(val)
            : val;
      const mongoRow: Record<string, unknown> = { ...doc, _id: new Types.ObjectId(idHex) };
      for (const field of ['teamId', 'tmbId', 'datasetId', 'collectionId'] as const) {
        if (Object.prototype.hasOwnProperty.call(mongoRow, field)) {
          mongoRow[field] = toOid(mongoRow[field]);
        }
      }
      await ctx.insertRawRow({
        table: datasetDataMongoCollection.name,
        row: mongoRow
      });
      return idHex;
    }

    const toHex = (val: unknown): string =>
      val instanceof Types.ObjectId
        ? val.toHexString()
        : typeof val === 'string'
          ? val.toLowerCase()
          : createEntityId();

    const teamId = toHex(doc.teamId);
    const tmbId = doc.tmbId === undefined ? createEntityId() : toHex(doc.tmbId);
    const datasetId = toHex(doc.datasetId);
    const collectionId = toHex(doc.collectionId);
    const hasUpdateTime = Object.prototype.hasOwnProperty.call(doc, 'updateTime');
    const rawUpdateTime = doc.updateTime;
    const parsedUpdateTime =
      rawUpdateTime instanceof Date
        ? rawUpdateTime
        : typeof rawUpdateTime === 'string' && rawUpdateTime.length > 0
          ? new Date(rawUpdateTime)
          : null;
    const hasIndexStatus = Object.prototype.hasOwnProperty.call(doc, 'indexStatus');
    const rawIndexStatus = doc.indexStatus;
    const rawCreateTime = doc.createTime;
    const parsedCreateTime =
      rawCreateTime instanceof Date
        ? rawCreateTime
        : typeof rawCreateTime === 'string' && rawCreateTime.length > 0
          ? new Date(rawCreateTime)
          : null;
    const obDb = getObDb();

    await obDb
      .insertInto(DatasetDataTableName)
      .values({
        _id: idHex,
        team_id: teamId,
        tmb_id: tmbId,
        dataset_id: datasetId,
        collection_id: collectionId,
        q: doc.q === undefined ? '' : typeof doc.q === 'string' ? doc.q : null,
        a: typeof doc.a === 'string' ? doc.a : null,
        image_id: typeof doc.imageId === 'string' ? doc.imageId : null,
        image_desc_map: doc.imageDescMap === undefined ? null : JSON.stringify(doc.imageDescMap),
        metadata: doc.metadata === undefined ? null : JSON.stringify(doc.metadata),
        history: doc.history === undefined ? null : JSON.stringify(doc.history),
        oldest_history_time: computeOldestHistoryTime(doc.history),
        draft_indexes: doc.draftIndexes === undefined ? null : JSON.stringify(doc.draftIndexes),
        create_time:
          parsedCreateTime !== null && !Number.isNaN(parsedCreateTime.getTime())
            ? parsedCreateTime
            : null,
        update_time:
          parsedUpdateTime !== null && !Number.isNaN(parsedUpdateTime.getTime())
            ? parsedUpdateTime
            : null,
        update_time_is_null: hasUpdateTime && rawUpdateTime === null ? 1 : 0,
        chunk_index:
          typeof doc.chunkIndex === 'number' && Number.isFinite(doc.chunkIndex)
            ? doc.chunkIndex
            : 0,
        index_status: typeof rawIndexStatus === 'string' ? rawIndexStatus : null,
        index_status_is_null: hasIndexStatus && rawIndexStatus === null ? 1 : 0,
        indexes_state:
          !Object.prototype.hasOwnProperty.call(doc, 'indexes') || doc.indexes === undefined
            ? DATASET_DATA_INDEXES_STATE.missing
            : doc.indexes === null
              ? DATASET_DATA_INDEXES_STATE.null
              : DATASET_DATA_INDEXES_STATE.array,
        index_error: typeof doc.indexError === 'boolean' ? (doc.indexError ? 1 : 0) : null,
        index_error_msg: typeof doc.indexErrorMsg === 'string' ? doc.indexErrorMsg : null,
        training_index_size:
          typeof doc.trainingIndexSize === 'number' ? doc.trainingIndexSize : null,
        synonym_version: typeof doc.synonymVersion === 'number' ? doc.synonymVersion : null,
        synonym_rebuilding_version:
          typeof doc.synonymRebuildingVersion === 'number' ? doc.synonymRebuildingVersion : null
      })
      .execute();

    if (Array.isArray(doc.indexes)) {
      const childRows: Array<{
        dataset_data_id: string;
        seq: number;
        team_id: string;
        dataset_id: string;
        collection_id: string;
        index_type: string;
        vector_id: string;
        index_text: string;
      }> = [];
      let seq = 0;
      for (const entry of doc.indexes) {
        if (entry === null || typeof entry !== 'object') {
          continue;
        }
        const rec = entry as Record<string, unknown>;
        if (typeof rec.dataId !== 'string' || typeof rec.text !== 'string') {
          continue;
        }
        childRows.push({
          dataset_data_id: idHex,
          seq: seq++,
          team_id: teamId,
          dataset_id: datasetId,
          collection_id: collectionId,
          index_type: typeof rec.type === 'string' ? rec.type : DatasetDataIndexTypeEnum.custom,
          vector_id: rec.dataId,
          index_text: rec.text
        });
      }
      if (childRows.length > 0) {
        await obDb.insertInto(DatasetDataIndexTableName).values(childRows).execute();
      }
    }

    return idHex;
  };

  beforeAll(async () => {
    ctx = await backend.setup();
    repo = injectRepo(DatasetDataRepoToken);
  }, 60_000);

  afterAll(async () => {
    await backend.teardown();
  });

  beforeEach(async () => {
    await ctx.clearAll();
  });

  it('collects usable vector IDs despite unrelated dirty fields and deletes only the scoped batch', async () => {
    const teamId = createEntityId();
    const datasetId = createEntityId();
    const collectionId = createEntityId();
    const _id = createEntityId();
    if (ctx.dialect === 'mongo') {
      await seedRawDoc({
        _id,
        teamId,
        datasetId,
        collectionId,
        imageId: 42,
        indexes: [{ dataId: 'vec' }, { dataId: 42 }, null]
      });
    } else {
      await seedRawDoc({
        _id,
        teamId,
        datasetId,
        collectionId,
        indexes: [{ type: DatasetDataIndexTypeEnum.custom, dataId: 'vec', text: 'kept' }]
      });
    }
    const scope = { teamId, datasetId };
    const ids = [_id];
    expect(await repo.deleteBatch({ ...scope, ids: [] })).toBe(0);
    expect(await repo.deleteBatch({ teamId, datasetId: createEntityId(), ids })).toBe(0);
    expect(await repo.listDeletionBatch({ ...scope, collectionIds: 'all' })).toMatchObject([
      { _id, collectionId, vectorIds: ['vec'] }
    ]);
    expect(await repo.deleteBatch({ ...scope, ids })).toBe(1);
  });

  it('creates (including chunked > MAX_MONGO_INSERT_CHUNK_SIZE), reads full/narrow DTOs, and normalizes legacy .lean() dirty rows', async () => {
    const teamId = createEntityId();
    const tmbId = createEntityId();
    const datasetId = createEntityId();
    const collectionId = createEntityId();
    const presetId = createEntityId();

    const [created] = await repo.createMany({
      items: [
        {
          _id: presetId,
          teamId: teamId.toUpperCase(),
          tmbId,
          datasetId,
          collectionId,
          q: 'Primary Question',
          a: 'Primary Answer',
          imageId: `dataset/${datasetId}/img.png`,
          imageDescMap: { 'img.png': 'Diagram' },
          metadata: { page: 1 },
          history: [{ q: 'Old Q', a: 'Old A', updateTime: new Date('2025-01-01T00:00:00Z') }],
          indexes: [
            {
              type: DatasetDataIndexTypeEnum.default,
              dataId: 'vec-1',
              text: 'Primary Question'
            },
            {
              type: DatasetDataIndexTypeEnum.custom,
              dataId: 'vec-custom',
              text: 'Custom cue'
            }
          ],
          chunkIndex: 3,
          synonymVersion: 2
        }
      ]
    });

    expect(created._id).toBe(presetId);
    expect(created.teamId).toBe(teamId);
    expect(created.indexes).toHaveLength(2);

    const found = await repo.findById({ id: presetId });
    expect(found).toMatchObject({
      _id: presetId,
      q: 'Primary Question',
      a: 'Primary Answer',
      chunkIndex: 3,
      synonymVersion: 2
    });

    const quoteDetail = await repo.findQuoteDetailById({ id: presetId });
    expect(quoteDetail).toEqual({
      _id: presetId,
      collectionId,
      q: 'Primary Question',
      a: 'Primary Answer',
      imageId: `dataset/${datasetId}/img.png`
    });

    const rebuildSnapshot = await repo.findRebuildSnapshotById({ id: presetId });
    expect(rebuildSnapshot).toMatchObject({
      _id: presetId,
      teamId,
      datasetId,
      collectionId,
      synonymVersion: 2
    });

    // 验证 chunked createMany 超过单批上限且不丢数据
    const chunkCount = MAX_MONGO_INSERT_CHUNK_SIZE + 5;
    const bulkItems = Array.from({ length: chunkCount }, (_, index) => ({
      teamId,
      tmbId,
      datasetId,
      collectionId,
      q: `Bulk chunk ${index}`,
      chunkIndex: index + 10
    }));
    const bulkCreated = await repo.createMany({ items: bulkItems });
    expect(bulkCreated).toHaveLength(chunkCount);

    // 非法 ID 只读安全返回 null/[]/false，不抛出 CastError
    expect(await repo.findById({ id: 'not-an-oid' })).toBeNull();
    expect(await repo.findQuoteDetailById({ id: 'not-an-oid' })).toBeNull();
    expect(await repo.existsExactContent({ teamId: 'bad', datasetId, collectionId, q: 'x' })).toBe(
      false
    );
    expect(
      await repo.findRecallItemsByVectorIds({
        teamId: 'bad',
        datasetIds: [datasetId],
        collectionIds: [collectionId],
        vectorIds: ['vec-1']
      })
    ).toEqual([]);

    // 写入历史脏文档：枚举值漂移、null 字段、旧时间戳 string、坏索引/历史/图片映射/元数据要素
    const dirtyId = await seedRawDoc({
      teamId,
      tmbId,
      datasetId,
      collectionId,
      q: null,
      a: null,
      imageId: 'dirty-image-key',
      imageDescMap: { ok: 'kept-caption', bad: 123 },
      metadata: 'corrupt-metadata-string',
      history: [null, { q: 'kept-h', a: null, updateTime: '2025-02-02T00:00:00.000Z' }],
      indexes: [
        { type: 'legacy_unknown_type', text: 'kept', dataId: 'vec-legacy' },
        null,
        { text: 123 }
      ],
      draftIndexes: [null, { type: 'legacy_draft', text: 'kept-draft' }],
      createTime: '',
      updateTime: '2025-02-02T00:00:00.000Z',
      chunkIndex: null,
      indexStatus: 'legacy_status_v1',
      indexError: null
    });

    const dirtyArchiveId = await seedRawDoc({
      teamId,
      tmbId,
      datasetId,
      collectionId,
      q: 'archive-dirty',
      imageId: 'archive/dirty.png',
      chunkIndex: 'not-a-number',
      updateTime: new Date('2025-02-03T00:00:00.000Z')
    });
    expect(dirtyArchiveId).toBeTruthy();

    const dirtyFull = await repo.findById({ id: dirtyId });
    expect(dirtyFull).not.toBeNull();
    expect(dirtyFull?.q).toBe('');
    expect(dirtyFull?.a).toBeUndefined();
    expect(dirtyFull?.createTime).toBeUndefined();
    expect(dirtyFull?.updateTime).toEqual(new Date('2025-02-02T00:00:00.000Z'));
    expect(dirtyFull?.imageDescMap).toEqual({ ok: 'kept-caption' });
    expect(dirtyFull?.metadata).toBeUndefined();
    expect(dirtyFull?.history).toEqual([
      { q: 'kept-h', updateTime: new Date('2025-02-02T00:00:00.000Z') }
    ]);
    expect(dirtyFull?.indexes).toHaveLength(1);
    expect(dirtyFull?.indexes[0]?.type).toBe(UNKNOWN_ENUM_VALUE);
    expect(dirtyFull?.draftIndexes).toEqual([{ type: UNKNOWN_ENUM_VALUE, text: 'kept-draft' }]);
    expect(dirtyFull?.indexStatus).toBe(UNKNOWN_ENUM_VALUE);

    // 区分历史缺省/null（分别回退 custom 与 undefined）与显式未知高版本枚举（回退 unknown）
    const legacyMissingId = await seedRawDoc({
      teamId,
      tmbId,
      datasetId,
      collectionId,
      q: 'legacy-missing',
      indexes: [
        { text: 'missing-type', dataId: 'vec-missing-type' },
        { type: null, text: 'null-type', dataId: 'vec-null-type' }
      ],
      draftIndexes: [{ text: 'missing-draft-type' }],
      indexStatus: null
    });
    const legacyMissingFull = await repo.findById({ id: legacyMissingId });
    expect(legacyMissingFull?.indexes.map((item) => item.type)).toEqual([
      DatasetDataIndexTypeEnum.custom,
      DatasetDataIndexTypeEnum.custom
    ]);
    expect(legacyMissingFull?.draftIndexes).toEqual([
      { type: DatasetDataIndexTypeEnum.custom, text: 'missing-draft-type' }
    ]);
    expect(legacyMissingFull?.indexStatus).toBeUndefined();

    // 窄读批查询（recall/quote/synonym）面对嵌套脏字段不整行崩溃丢弃，archive 游标不因脏 chunkIndex 丢行
    const dirtyRecall = await repo.findRecallItemsByVectorIds({
      teamId,
      datasetIds: [datasetId],
      collectionIds: [collectionId],
      vectorIds: ['vec-legacy']
    });
    expect(dirtyRecall).toHaveLength(1);
    expect(dirtyRecall[0]?._id).toBe(dirtyId);
    expect(dirtyRecall[0]?.imageDescMap).toEqual({ ok: 'kept-caption' });
    expect(dirtyRecall[0]?.metadata).toBeUndefined();

    const dirtyQuotes = await repo.findQuoteItemsByIds({
      ids: [dirtyId],
      collectionIds: [collectionId]
    });
    expect(dirtyQuotes).toHaveLength(1);
    expect(dirtyQuotes[0]?.history).toEqual([
      { q: 'kept-h', updateTime: new Date('2025-02-02T00:00:00.000Z') }
    ]);

    const archiveImages: Array<{ _id: string; collectionId: string; imageId: string }> = [];
    for await (const img of repo.iterateArchiveImageFilesByCollectionIds({
      teamId,
      datasetId,
      collectionIds: [collectionId]
    })) {
      archiveImages.push(img);
    }
    expect(archiveImages.map((img) => img.imageId)).toContain('archive/dirty.png');

    // 导出迭代不因脏行静默丢行，单条异常元素隔离
    const collectionRows: Array<{ q: string; a?: string }> = [];
    for await (const row of repo.iterateCollectionExportRows({
      teamId,
      datasetId,
      collectionId
    })) {
      collectionRows.push(row);
    }
    expect(collectionRows.length).toBeGreaterThanOrEqual(chunkCount + 3);

    const backupRows: Array<{ q: string; indexes: unknown[] }> = [];
    for await (const row of repo.iterateBackupExportRows({ teamId, datasetId })) {
      backupRows.push(row);
    }
    expect(backupRows.length).toBeGreaterThanOrEqual(chunkCount + 3);

    if (ctx.dialect === 'mongo') {
      // ISO 字符串格式的 updateTime 在精确 Date CAS 下不匹配（与基线 Mongoose updateOne 1:1 一致）
      expect(
        await repo.updateRebuiltIndexes({
          id: dirtyId,
          expectedUpdateTime: new Date('2025-02-02T00:00:00.000Z'),
          indexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: 'vec-miss', text: 'miss' }]
        })
      ).toBe(0);
      expect(
        await repo.updateContentAndIndexes({
          id: dirtyId,
          q: 'unchanged',
          a: '',
          indexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: 'vec-miss', text: 'miss' }],
          expectedUpdateTime: new Date('2025-02-02T00:00:00.000Z')
        })
      ).toBe(0);
    }
  });

  it('matches baseline updateTime CAS semantics across BSON Date, missing, null, and ISO string', async () => {
    const teamId = createEntityId();
    const tmbId = createEntityId();
    const datasetId = createEntityId();
    const collectionId = createEntityId();

    // 1. BSON Date：快照返回精确 Date，相同 expectedUpdateTime 命中 1，不同 Date 命中 0
    const bsonDate = new Date('2025-02-02T00:00:00.000Z');
    const [bsonDoc] = await repo.createMany({
      items: [
        {
          teamId,
          tmbId,
          datasetId,
          collectionId,
          q: 'bson date doc',
          indexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: 'vec-old', text: 'old' }],
          updateTime: bsonDate
        }
      ]
    });
    const bsonSnap = await repo.findRebuildSnapshotById({ id: bsonDoc._id });
    expect(bsonSnap?.updateTime).toEqual(bsonDate);
    expect(
      await repo.updateRebuiltIndexes({
        id: bsonDoc._id,
        expectedUpdateTime: new Date('2025-02-02T00:00:01.000Z'),
        indexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: 'vec-miss', text: 'miss' }]
      })
    ).toBe(0);
    expect(
      await repo.updateRebuiltIndexes({
        id: bsonDoc._id,
        expectedUpdateTime: bsonSnap?.updateTime ?? null,
        indexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: 'vec-new', text: 'new' }],
        updateTime: new Date('2025-02-02T01:00:00.000Z')
      })
    ).toBe(1);

    // 2. 缺失 updateTime 字段：快照 updateTime === undefined，传 null 命中 1，并发改写为 BSON Date 后传 null 命中 0
    const missingId = await seedRawDoc({
      teamId,
      tmbId,
      datasetId,
      collectionId,
      q: 'missing updateTime doc',
      indexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: 'vec-m-0', text: 'm0' }]
    });
    const missingSnap = await repo.findRebuildSnapshotById({ id: missingId });
    expect(missingSnap).not.toBeNull();
    expect(missingSnap?.updateTime).toBeUndefined();
    expect('updateTime' in missingSnap!).toBe(false);
    expect(
      await repo.updateRebuiltIndexes({
        id: missingId,
        expectedUpdateTime: missingSnap?.updateTime ?? null,
        indexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: 'vec-m-1', text: 'm1' }]
      })
    ).toBe(1);
    expect(
      await repo.updateContentAndIndexes({
        id: missingId,
        q: 'concurrent edit',
        a: '',
        indexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: 'vec-m-2', text: 'm2' }],
        updateTime: new Date('2025-02-03T00:00:00.000Z')
      })
    ).toBe(1);
    expect(
      await repo.updateRebuiltIndexes({
        id: missingId,
        expectedUpdateTime: null,
        indexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: 'vec-m-3', text: 'm3' }]
      })
    ).toBe(0);

    // 3. 显式 updateTime: null：快照 updateTime === null（保留键），传 null 命中 1，并发改写为 BSON Date 后传 null 命中 0
    const nullId = await seedRawDoc({
      teamId,
      tmbId,
      datasetId,
      collectionId,
      q: 'null updateTime doc',
      indexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: 'vec-n-0', text: 'n0' }],
      updateTime: null
    });
    const nullSnap = await repo.findRebuildSnapshotById({ id: nullId });
    expect(nullSnap).not.toBeNull();
    expect(nullSnap?.updateTime).toBeNull();
    expect('updateTime' in nullSnap!).toBe(true);
    expect(
      await repo.updateRebuiltIndexes({
        id: nullId,
        expectedUpdateTime: nullSnap?.updateTime ?? null,
        indexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: 'vec-n-1', text: 'n1' }]
      })
    ).toBe(1);
    expect(
      await repo.updateContentAndIndexes({
        id: nullId,
        q: 'concurrent edit null',
        a: '',
        indexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: 'vec-n-2', text: 'n2' }],
        updateTime: new Date('2025-02-03T00:00:00.000Z')
      })
    ).toBe(1);
    expect(
      await repo.updateRebuiltIndexes({
        id: nullId,
        expectedUpdateTime: null,
        indexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: 'vec-n-3', text: 'n3' }]
      })
    ).toBe(0);

    if (ctx.dialect === 'mongo') {
      // 4. ISO 字符串 updateTime：与基线原生 Mongoose updateOne({ _id, updateTime: Date }) 保持 1:1（不把字符串转成匹配，命中 0）
      const isoString = '2025-02-02T00:00:00.000Z';
      const isoId = await seedRawDoc({
        teamId,
        tmbId,
        datasetId,
        collectionId,
        q: 'iso string updateTime doc',
        indexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: 'vec-i-0', text: 'i0' }],
        updateTime: isoString
      });
      const isoSnap = await repo.findRebuildSnapshotById({ id: isoId });
      expect(isoSnap?.updateTime).toEqual(new Date(isoString));
      expect(
        await repo.updateRebuiltIndexes({
          id: isoId,
          expectedUpdateTime: isoSnap?.updateTime ?? null,
          indexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: 'vec-i-1', text: 'i1' }]
        })
      ).toBe(0);
    }
  });

  it('distinguishes explicit null vs missing updateTime on findById while keeping display fallbacks and CAS across all 4 write paths', async () => {
    const teamId = createEntityId();
    const tmbId = createEntityId();
    const datasetId = createEntityId();
    const collectionId = createEntityId();
    const insertDocWithUpdateTimeState = async ({
      suffix,
      indexStatus,
      explicitNull = true
    }: {
      suffix: string;
      indexStatus?: string;
      explicitNull?: boolean;
    }) =>
      seedRawDoc({
        teamId,
        tmbId,
        datasetId,
        collectionId,
        q: `legacy q ${suffix}`,
        a: `legacy a ${suffix}`,
        indexes: [
          {
            type: DatasetDataIndexTypeEnum.custom,
            dataId: `vec-${suffix}`,
            text: `legacy index ${suffix}`
          }
        ],
        ...(explicitNull ? { updateTime: null } : {}),
        ...(indexStatus ? { indexStatus, indexError: true } : {})
      });

    const readNullId = await insertDocWithUpdateTimeState({ suffix: 'display-null' });
    const fullSnap = await repo.findById({ id: readNullId });
    expect(fullSnap).not.toBeNull();
    expect(fullSnap?.updateTime).toBeNull();
    expect('updateTime' in fullSnap!).toBe(true);

    const readMissingId = await insertDocWithUpdateTimeState({
      suffix: 'display-missing',
      explicitNull: false
    });
    const missingFullSnap = await repo.findById({ id: readMissingId });
    expect(missingFullSnap).not.toBeNull();
    expect(missingFullSnap?.updateTime).toBeUndefined();
    expect('updateTime' in missingFullSnap!).toBe(false);

    const [recallItem] = await repo.findRecallItemsByVectorIds({
      teamId,
      datasetIds: [datasetId],
      collectionIds: [collectionId],
      vectorIds: ['vec-display-null']
    });
    expect(recallItem?.updateTime).toEqual(new Date(0));

    const [quoteItem] = await repo.findQuoteItemsByIds({
      ids: [readNullId, readMissingId],
      collectionIds: [collectionId]
    });
    expect(quoteItem?.updateTime).toEqual(new Date(0));

    const synonymItems = await repo.findSynonymSnapshotsByIds({
      teamId,
      datasetIds: [datasetId],
      ids: [readNullId, readMissingId]
    });
    expect(synonymItems).toHaveLength(2);
    expect(synonymItems.every((item) => item.updateTime.getTime() === 0)).toBe(true);

    // 1. updateContentAndIndexes: null CAS + history(updateTime: null) 成功，并发写成 BSON Date 后拒绝
    const contentOkId = await insertDocWithUpdateTimeState({
      suffix: 'content-ok',
      indexStatus: DatasetDataIndexStageEnum.index
    });
    const contentOkSnap = await repo.findById({ id: contentOkId });
    expect(contentOkSnap?.updateTime).toBeNull();
    expect(
      await repo.updateContentAndIndexes({
        id: contentOkId,
        q: 'updated content q',
        a: 'updated content a',
        indexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: 'vec-c-ok', text: 'updated' }],
        history: [
          {
            q: contentOkSnap!.q,
            a: contentOkSnap!.a,
            updateTime: contentOkSnap!.updateTime
          }
        ],
        expectedUpdateTime: contentOkSnap!.updateTime,
        expectedIndexStatus: contentOkSnap!.indexStatus,
        expectedIndexErrorMode: 'error',
        synonymVersion: 0,
        clearSynonymRebuildingVersion: true,
        updateTime: new Date('2025-03-01T00:00:00.000Z')
      })
    ).toBe(1);
    const contentAfter = await repo.findById({ id: contentOkId });
    expect(contentAfter?.history).toEqual([
      { q: 'legacy q content-ok', a: 'legacy a content-ok', updateTime: new Date(0) }
    ]);

    const contentRaceId = await insertDocWithUpdateTimeState({ suffix: 'content-race' });
    const contentRaceSnap = await repo.findById({ id: contentRaceId });
    expect(contentRaceSnap?.updateTime).toBeNull();
    expect(
      await repo.updateContentAndIndexes({
        id: contentRaceId,
        q: 'concurrent writer',
        a: '',
        indexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: 'vec-c-r1', text: 'r1' }],
        updateTime: new Date('2025-03-01T00:00:00.000Z')
      })
    ).toBe(1);
    expect(
      await repo.updateContentAndIndexes({
        id: contentRaceId,
        q: 'stale writer',
        a: '',
        indexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: 'vec-c-r2', text: 'r2' }],
        expectedUpdateTime: contentRaceSnap!.updateTime,
        updateTime: new Date('2025-03-01T00:01:00.000Z')
      })
    ).toBe(0);

    // 2. updateSystemIndexesAndContent: null CAS + history(updateTime: null) 成功，并发写成 BSON Date 后拒绝
    const sysOkId = await insertDocWithUpdateTimeState({
      suffix: 'sys-ok',
      indexStatus: DatasetDataIndexStageEnum.index
    });
    const sysOkSnap = await repo.findById({ id: sysOkId });
    expect(sysOkSnap?.updateTime).toBeNull();
    expect(
      await repo.updateSystemIndexesAndContent({
        id: sysOkId,
        q: 'updated sys q',
        a: 'updated sys a',
        history: [{ q: sysOkSnap!.q, a: sysOkSnap!.a, updateTime: sysOkSnap!.updateTime }],
        replaceAllIndexes: true,
        nextIndexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: 'vec-s-ok', text: 'sys' }],
        expectedUpdateTime: sysOkSnap!.updateTime,
        expectedIndexStatus: sysOkSnap!.indexStatus,
        synonymVersion: 0,
        clearSynonymRebuildingVersion: true,
        updateTime: new Date('2025-03-01T00:00:00.000Z')
      })
    ).toBe(1);

    const sysRaceId = await insertDocWithUpdateTimeState({ suffix: 'sys-race' });
    const sysRaceSnap = await repo.findById({ id: sysRaceId });
    expect(
      await repo.prependCustomIndex({
        id: sysRaceId,
        newIndex: { type: DatasetDataIndexTypeEnum.custom, dataId: 'vec-s-r0', text: 'r0' },
        updateTime: new Date('2025-03-01T00:00:00.000Z')
      })
    ).toBe(1);
    expect(
      await repo.updateSystemIndexesAndContent({
        id: sysRaceId,
        q: 'stale sys q',
        a: 'stale sys a',
        replaceAllIndexes: false,
        nextIndexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: 'vec-s-r1', text: 'r1' }],
        expectedUpdateTime: sysRaceSnap!.updateTime,
        updateTime: new Date('2025-03-01T00:01:00.000Z')
      })
    ).toBe(0);

    if (ctx.dialect === 'mongo') {
      // 2b. 历史损坏标量 indexes（非数组）下 updateSystemIndexesAndContent 与 getBackupExportSchema 均不报 Mongo 28651
      const scalarIndexesId = createEntityId();
      const scalarCollectionId = createEntityId();
      await seedRawDoc({
        _id: scalarIndexesId,
        teamId,
        tmbId,
        datasetId,
        collectionId: scalarCollectionId,
        q: 'legacy scalar indexes',
        a: '',
        indexes: 'bad_non_array',
        updateTime: new Date('2025-02-01T00:00:00.000Z')
      });
      expect(
        await repo.getBackupExportSchema({
          teamId,
          datasetId,
          collectionIds: [scalarCollectionId]
        })
      ).toEqual({
        maxIndexCount: 0,
        hasMetadata: false
      });
      expect(
        await repo.updateSystemIndexesAndContent({
          id: scalarIndexesId,
          q: 'repaired scalar q',
          a: 'repaired scalar a',
          replaceAllIndexes: false,
          expectedVectorIds: [],
          nextIndexes: [
            { type: DatasetDataIndexTypeEnum.default, dataId: 'vec-scalar-fixed', text: 'fixed' }
          ],
          updateTime: new Date('2025-03-02T00:00:00.000Z')
        })
      ).toBe(1);
      const repairedScalarDoc = await repo.findById({ id: scalarIndexesId });
      expect(repairedScalarDoc?.indexes).toEqual([
        { type: DatasetDataIndexTypeEnum.default, dataId: 'vec-scalar-fixed', text: 'fixed' }
      ]);

      // 2c. 历史损坏单对象 indexes（非数组 BSON object，可能持有手工索引）下 updateSystemIndexesAndContent 必须拒绝覆盖
      const objectIndexesId = createEntityId();
      const objectCollectionId = createEntityId();
      const legacyObjectIndex = {
        type: DatasetDataIndexTypeEnum.custom,
        dataId: 'v1',
        text: 'keep this'
      };
      await seedRawDoc({
        _id: objectIndexesId,
        teamId,
        tmbId,
        datasetId,
        collectionId: objectCollectionId,
        q: 'legacy single object indexes',
        a: '',
        indexes: legacyObjectIndex,
        updateTime: new Date('2025-02-01T00:00:00.000Z')
      });
      expect(
        await repo.updateSystemIndexesAndContent({
          id: objectIndexesId,
          q: 'updated body only',
          a: 'updated a',
          replaceAllIndexes: false,
          expectedVectorIds: [],
          nextIndexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: 'v2', text: 'sys' }],
          expectedUpdateTime: new Date('2025-02-01T00:00:00.000Z'),
          updateTime: new Date('2025-03-02T00:00:00.000Z')
        })
      ).toBe(0);
      expect(
        await repo.updateSystemIndexesAndContent({
          id: objectIndexesId,
          q: 'updated body without expectedVectorIds',
          a: 'updated a',
          replaceAllIndexes: false,
          nextIndexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: 'v2', text: 'sys' }],
          updateTime: new Date('2025-03-02T00:00:00.000Z')
        })
      ).toBe(0);
      const untouchedObjectDoc = await getDbRuntime('mongo')
        .bindMongoModel<DatasetDataMongoDoc, Model<DatasetDataMongoDoc>>(datasetDataMongoCollection)
        .collection.findOne({ _id: new Types.ObjectId(objectIndexesId) });
      expect(untouchedObjectDoc?.indexes).toEqual(legacyObjectIndex);
      expect(untouchedObjectDoc?.q).toBe('legacy single object indexes');
    }

    // 3. replaceCustomIndex: null CAS 成功，并发写成 BSON Date 后拒绝
    const replaceOkId = await insertDocWithUpdateTimeState({ suffix: 'replace-ok' });
    const replaceOkSnap = await repo.findById({ id: replaceOkId });
    expect(
      await repo.replaceCustomIndex({
        id: replaceOkId,
        oldVectorId: 'vec-replace-ok',
        newIndex: {
          type: DatasetDataIndexTypeEnum.custom,
          dataId: 'vec-replace-new',
          text: 'replaced'
        },
        expectedUpdateTime: replaceOkSnap!.updateTime,
        updateTime: new Date('2025-03-01T00:00:00.000Z')
      })
    ).toBe(1);

    const replaceRaceId = await insertDocWithUpdateTimeState({ suffix: 'replace-race' });
    const replaceRaceSnap = await repo.findById({ id: replaceRaceId });
    expect(
      await repo.prependCustomIndex({
        id: replaceRaceId,
        newIndex: { type: DatasetDataIndexTypeEnum.custom, dataId: 'vec-rr-1', text: 'concurrent' },
        updateTime: new Date('2025-03-01T00:00:00.000Z')
      })
    ).toBe(1);
    expect(
      await repo.replaceCustomIndex({
        id: replaceRaceId,
        oldVectorId: 'vec-replace-race',
        newIndex: {
          type: DatasetDataIndexTypeEnum.custom,
          dataId: 'vec-rr-2',
          text: 'stale replace'
        },
        expectedUpdateTime: replaceRaceSnap!.updateTime,
        updateTime: new Date('2025-03-01T00:01:00.000Z')
      })
    ).toBe(0);

    // 4. prependCustomIndex: null CAS 成功，并发写成 BSON Date 后拒绝
    const prependOkId = await insertDocWithUpdateTimeState({ suffix: 'prepend-ok' });
    const prependOkSnap = await repo.findById({ id: prependOkId });
    expect(
      await repo.prependCustomIndex({
        id: prependOkId,
        newIndex: {
          type: DatasetDataIndexTypeEnum.custom,
          dataId: 'vec-prepend-new',
          text: 'prepended'
        },
        expectedUpdateTime: prependOkSnap!.updateTime,
        updateTime: new Date('2025-03-01T00:00:00.000Z')
      })
    ).toBe(1);

    const prependRaceId = await insertDocWithUpdateTimeState({ suffix: 'prepend-race' });
    const prependRaceSnap = await repo.findById({ id: prependRaceId });
    expect(
      await repo.prependCustomIndex({
        id: prependRaceId,
        newIndex: { type: DatasetDataIndexTypeEnum.custom, dataId: 'vec-pr-1', text: 'concurrent' },
        updateTime: new Date('2025-03-01T00:00:00.000Z')
      })
    ).toBe(1);
    expect(
      await repo.prependCustomIndex({
        id: prependRaceId,
        newIndex: {
          type: DatasetDataIndexTypeEnum.custom,
          dataId: 'vec-pr-2',
          text: 'stale prepend'
        },
        expectedUpdateTime: prependRaceSnap!.updateTime,
        updateTime: new Date('2025-03-01T00:01:00.000Z')
      })
    ).toBe(0);

    // 5. 字段缺失时非 lean 水合为当前 Date，四条普通写入 CAS 均命中 0
    const hydratedExpectedTime =
      missingFullSnap!.updateTime === undefined ? new Date() : missingFullSnap!.updateTime;
    expect(
      await repo.updateContentAndIndexes({
        id: readMissingId,
        q: 'hydrated miss',
        a: '',
        indexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: 'vec-m-c', text: 'c' }],
        expectedUpdateTime: hydratedExpectedTime
      })
    ).toBe(0);
    expect(
      await repo.updateSystemIndexesAndContent({
        id: readMissingId,
        q: 'hydrated miss',
        a: '',
        replaceAllIndexes: false,
        nextIndexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: 'vec-m-s', text: 's' }],
        expectedUpdateTime: hydratedExpectedTime
      })
    ).toBe(0);
    expect(
      await repo.replaceCustomIndex({
        id: readMissingId,
        oldVectorId: 'vec-display-missing',
        newIndex: { type: DatasetDataIndexTypeEnum.custom, dataId: 'vec-m-r', text: 'r' },
        expectedUpdateTime: hydratedExpectedTime
      })
    ).toBe(0);
    expect(
      await repo.prependCustomIndex({
        id: readMissingId,
        newIndex: { type: DatasetDataIndexTypeEnum.custom, dataId: 'vec-m-p', text: 'p' },
        expectedUpdateTime: hydratedExpectedTime
      })
    ).toBe(0);
  });

  it('supports chunked > MAX_MONGO_INSERT_CHUNK_SIZE reads across $in query paths', async () => {
    const teamId = createEntityId();
    const tmbId = createEntityId();
    const datasetId = createEntityId();
    const total = MAX_MONGO_INSERT_CHUNK_SIZE + 5;
    const collectionIds = Array.from({ length: total }, () => createEntityId());

    const created = await repo.createMany({
      items: collectionIds.map((colId, idx) => ({
        teamId,
        tmbId,
        datasetId,
        collectionId: colId,
        q: `Chunked read ${idx}`,
        indexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: `chunk-vec-${idx}`, text: 't' }]
      }))
    });
    const ids = created.map((item) => item._id);
    const vectorIds = created.map((_, idx) => `chunk-vec-${idx}`);

    const recalled = await repo.findRecallItemsByVectorIds({
      teamId,
      datasetIds: [datasetId],
      collectionIds,
      vectorIds
    });
    expect(recalled).toHaveLength(total);

    const quotes = await repo.findQuoteItemsByIds({ ids, collectionIds });
    expect(quotes).toHaveLength(total);

    const synonyms = await repo.findSynonymSnapshotsByIds({
      teamId,
      datasetIds: [datasetId],
      ids
    });
    expect(synonyms).toHaveLength(total);
  }, 60_000);

  it('supports quote window pagination, listPage search, and AbortSignal cursor cancellation', async () => {
    const teamId = createEntityId();
    const tmbId = createEntityId();
    const datasetId = createEntityId();
    const collectionId = createEntityId();

    const t1 = new Date('2025-01-01T10:00:00Z');
    const t2 = new Date('2025-01-02T10:00:00Z');
    const t3 = new Date('2025-01-03T10:00:00Z');
    const future = new Date('2025-01-05T10:00:00Z');

    const docs = await repo.createMany({
      items: [
        {
          teamId,
          tmbId,
          datasetId,
          collectionId,
          q: 'Chunk 0 alpha',
          a: 'Answer 0',
          chunkIndex: 0,
          updateTime: t1
        },
        {
          teamId,
          tmbId,
          datasetId,
          collectionId,
          q: 'Chunk 1 beta',
          chunkIndex: 1,
          updateTime: t2
        },
        {
          teamId,
          tmbId,
          datasetId,
          collectionId,
          q: 'Chunk 2 gamma',
          chunkIndex: 2,
          updateTime: t3
        }
      ]
    });

    const center = await repo.findQuoteCenterById({
      teamId,
      datasetId,
      collectionId,
      id: docs[1]._id,
      beforeChatTime: future
    });
    expect(center?._id).toBe(docs[1]._id);

    const prev = await repo.listAdjacentQuotes({
      teamId,
      datasetId,
      collectionId,
      direction: 'prev',
      cursorId: docs[1]._id,
      cursorChunkIndex: 1,
      limit: 5
    });
    expect(prev.map((d) => d._id)).toEqual([docs[0]._id]);

    const next = await repo.listAdjacentQuotes({
      teamId,
      datasetId,
      collectionId,
      direction: 'next',
      cursorId: docs[1]._id,
      cursorChunkIndex: 1,
      limit: 5
    });
    expect(next.map((d) => d._id)).toEqual([docs[2]._id]);

    const page = await repo.listPage({
      teamId,
      datasetId,
      collectionId,
      searchText: 'beta',
      offset: 0,
      limit: 10
    });
    expect(page.total).toBe(1);
    expect(page.list[0]._id).toBe(docs[1]._id);

    // AbortSignal 中止导出迭代
    const ac = new AbortController();
    const collected: string[] = [];
    await expect(async () => {
      for await (const row of repo.iterateCollectionExportRows({
        teamId,
        datasetId,
        collectionId,
        signal: ac.signal,
        batchSize: 1
      })) {
        collected.push(row.q);
        ac.abort(new Error('client closed'));
      }
    }).rejects.toThrow('client closed');
    expect(collected).toHaveLength(1);
  });

  it('aggregates dataset/collection counts with exact missing vs null indexStatus semantics', async () => {
    const teamId = createEntityId();
    const tmbId = createEntityId();
    const datasetId = createEntityId();
    const col1 = createEntityId();
    const col2 = createEntityId();

    await repo.createMany({
      items: [
        // col1: 1 legacy missing indexStatus (= trained), 1 explicit null indexStatus (!= trained), 1 active auto, 1 error index
        { teamId, tmbId, datasetId, collectionId: col1, q: 'missing status' },
        {
          teamId,
          tmbId,
          datasetId,
          collectionId: col1,
          q: 'active auto',
          indexStatus: DatasetDataIndexStageEnum.auto
        },
        {
          teamId,
          tmbId,
          datasetId,
          collectionId: col1,
          q: 'error index',
          indexStatus: DatasetDataIndexStageEnum.index,
          indexError: true
        },
        // col2: running rebuild
        {
          teamId,
          tmbId,
          datasetId,
          collectionId: col2,
          q: 'running rebuild',
          indexStatus: DatasetDataIndexStageEnum.rebuildIndexRunning
        }
      ]
    });
    await seedRawDoc({
      teamId,
      tmbId,
      datasetId,
      collectionId: col1,
      q: 'null status historical row',
      indexStatus: null
    });

    const dsCounts = await repo.countByDatasets({ scopes: [{ teamId, datasetId }] });
    expect(dsCounts).toEqual([{ datasetId, total: 5 }]);

    const detail = await repo.getCollectionTrainingDetailCounts({
      teamId,
      datasetId,
      collectionId: col1
    });
    expect(detail).toMatchObject({
      count: 4,
      trainedCount: 1,
      autoActiveCount: 1,
      indexErrorCount: 1
    });

    const col2Detail = await repo.getCollectionTrainingDetailCounts({
      teamId,
      datasetId,
      collectionId: col2
    });
    expect(col2Detail).toMatchObject({
      count: 1,
      trainedCount: 0,
      rebuildIndexActiveCount: 1,
      rebuildIndexRunningCount: 1
    });
  });

  it('handles training state machine, $literal pipeline safety, $pull guard on null indexes, and CAS conflicts', async () => {
    const teamId = createEntityId();
    const tmbId = createEntityId();
    const datasetId = createEntityId();
    const collectionId = createEntityId();

    const [item] = await repo.createMany({
      items: [
        {
          teamId,
          tmbId,
          datasetId,
          collectionId,
          q: '$literal $concatArrays safety check',
          indexStatus: DatasetDataIndexStageEnum.imageParse
        }
      ]
    });

    const state = await repo.findEnhancementStateById({
      id: item._id,
      teamId,
      datasetId,
      collectionId
    });
    expect(state).toEqual({ _id: item._id, indexStatus: DatasetDataIndexStageEnum.imageParse });

    // commitEnhancementStage 推进 + already_committed 重放语义
    const committed = await runInTransaction(
      (tx) =>
        repo.commitEnhancementStage({
          id: item._id,
          teamId,
          datasetId,
          collectionId,
          expectedStatus: DatasetDataIndexStageEnum.imageParse,
          nextStatus: DatasetDataIndexStageEnum.auto,
          patch: { q: '$q parsed text' },
          tx
        }),
      { repos: [DatasetDataRepoToken] }
    );
    expect(committed).toBe('committed');

    const replay = await runInTransaction(
      (tx) =>
        repo.commitEnhancementStage({
          id: item._id,
          teamId,
          datasetId,
          collectionId,
          expectedStatus: DatasetDataIndexStageEnum.imageParse,
          nextStatus: DatasetDataIndexStageEnum.auto,
          tx
        }),
      { repos: [DatasetDataRepoToken] }
    );
    expect(replay).toBe('already_committed');

    // mark failed then retry via retryFailedTrainingItems
    const failedOk = await repo.markRunnableWorkItemFailed({
      teamId,
      datasetId,
      collectionId,
      id: item._id,
      expectedStatus: DatasetDataIndexStageEnum.auto,
      synonymEnabled: false,
      errorMsg: 'Transient failure'
    });
    expect(failedOk).toBe(true);

    // Update system indexes containing `$` safely via $literal pipeline
    const snapBefore = await repo.findById({ id: item._id });
    const updatedSystem = await repo.updateSystemIndexesAndContent({
      id: item._id,
      q: '$new literal question',
      a: '$new literal answer',
      history: [{ q: snapBefore!.q, a: snapBefore!.a, updateTime: snapBefore!.updateTime ?? null }],
      replaceAllIndexes: false,
      nextIndexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: 'vec-sys', text: '$sys' }],
      expectedUpdateTime: snapBefore!.updateTime ?? null,
      expectedIndexStatus: snapBefore!.indexStatus,
      requireIndexError: true,
      updateTime: new Date()
    });
    expect(updatedSystem).toBe(1);

    // Prepend custom index & remove it, including $type: 'array' guard when indexes is null
    expect(
      await repo.prependCustomIndex({
        id: item._id,
        newIndex: { type: DatasetDataIndexTypeEnum.custom, dataId: 'vec-ext', text: 'custom' }
      })
    ).toBe(1);
    expect(await repo.removeCustomIndex({ id: item._id, vectorId: 'vec-ext' })).toBe(1);

    const nullIndexesId = await seedRawDoc({
      teamId,
      tmbId,
      datasetId,
      collectionId,
      q: 'null indexes legacy doc',
      indexes: null
    });
    expect(await repo.removeCustomIndex({ id: nullIndexesId, vectorId: 'vec-missing' })).toBe(0);
  });

  it('strictly rejects malformed and trailing-space IDs across oid-validated entrypoints with zero writes or deletes', async () => {
    const teamId = createEntityId();
    const tmbId = createEntityId();
    const datasetId = createEntityId();
    const collectionId = createEntityId();
    const [doc] = await repo.createMany({
      items: [
        {
          teamId,
          tmbId,
          datasetId,
          collectionId,
          q: 'strict-id-target',
          indexes: [
            { type: DatasetDataIndexTypeEnum.default, dataId: 'vec-strict', text: 'strict' }
          ]
        }
      ]
    });

    const assertInvalidIdRejected = async (fn: () => Promise<unknown>) => {
      let caught: unknown;
      try {
        await fn();
      } catch (err) {
        caught = err;
      }
      expect(caught, 'Expected invalid EntityId rejection').toBeDefined();
      if (ctx.dialect === 'oceanbase') {
        expect(caught).toBeInstanceOf(ZodError);
      } else {
        expect((caught as Error).name).toBe('BSONError');
      }
    };

    for (const [badTeamId, badDatasetId, badCollectionId] of [
      [`${teamId} `, datasetId, collectionId],
      ['invalid-id', datasetId, collectionId],
      [teamId, `${datasetId} `, collectionId],
      [teamId, 'invalid-id', collectionId],
      [teamId, datasetId, `${collectionId} `],
      [teamId, datasetId, 'invalid-id']
    ] as const) {
      await assertInvalidIdRejected(() =>
        repo.listReferencedVectorIds({
          teamId: badTeamId,
          datasetId: badDatasetId,
          collectionId: badCollectionId,
          vectorIds: ['vec-strict']
        })
      );
      await assertInvalidIdRejected(() =>
        runInTransaction(
          (tx) =>
            repo.listVectorTargets({
              teamId: badTeamId,
              datasetIds: [badDatasetId],
              collectionIds: [badCollectionId],
              afterId: doc._id,
              tx
            }),
          { repos: [DatasetDataRepoToken] }
        )
      );
    }

    for (const badAfterId of [`${doc._id} `, 'invalid-id'] as const) {
      await assertInvalidIdRejected(() =>
        runInTransaction(
          (tx) =>
            repo.listVectorTargets({
              teamId,
              datasetIds: [datasetId],
              collectionIds: [collectionId],
              afterId: badAfterId,
              tx
            }),
          { repos: [DatasetDataRepoToken] }
        )
      );
    }

    for (const [badTeamId, badDatasetId] of [
      [`${teamId} `, datasetId],
      ['invalid-id', datasetId],
      [teamId, `${datasetId} `],
      [teamId, 'invalid-id']
    ] as const) {
      await assertInvalidIdRejected(() =>
        repo.deleteBatch({ teamId: badTeamId, datasetId: badDatasetId, ids: [doc._id] })
      );
      await assertInvalidIdRejected(() =>
        repo.deleteBatch({ teamId: badTeamId, datasetId: badDatasetId, ids: [] })
      );
      await assertInvalidIdRejected(() =>
        repo.listDeletionBatch({ teamId: badTeamId, datasetId: badDatasetId, collectionIds: 'all' })
      );
    }

    // 空 datasetIds 仍需先校验 collectionIds 元素与 afterId 游标。
    await assertInvalidIdRejected(() =>
      runInTransaction(
        (tx) =>
          repo.listVectorTargets({
            teamId,
            datasetIds: [],
            collectionIds: [`${collectionId} `],
            tx
          }),
        { repos: [DatasetDataRepoToken] }
      )
    );
    await assertInvalidIdRejected(() =>
      runInTransaction(
        (tx) => repo.listVectorTargets({ teamId, datasetIds: [], afterId: 'invalid-id', tx }),
        { repos: [DatasetDataRepoToken] }
      )
    );

    const stillIntact = await repo.findById({ id: doc._id });
    expect(stillIntact?.q).toBe('strict-id-target');
    expect(stillIntact?.indexes.map((idx) => idx.dataId)).toEqual(['vec-strict']);
  });

  it('aligns removeCustomIndex and prependCustomIndex across missing, null, and array indexes states', async () => {
    const teamId = createEntityId();
    const tmbId = createEntityId();
    const datasetId = createEntityId();
    const collectionId = createEntityId();
    const initialTime = new Date('2025-03-01T00:00:00.000Z');
    const changedTime = new Date('2025-03-02T00:00:00.000Z');

    const [doc] = await repo.createMany({
      items: [
        {
          teamId,
          tmbId,
          datasetId,
          collectionId,
          q: 'remove-custom-index-check',
          updateTime: initialTime,
          indexes: [{ type: DatasetDataIndexTypeEnum.custom, dataId: 'vec-space', text: 't' }]
        }
      ]
    });

    // 1. 有效数组 + 未命中（含尾空格）+ updateTime 变化 => 返回 1、更新时间、保留原索引。
    expect(
      await repo.removeCustomIndex({
        id: doc._id,
        vectorId: 'vec-space ',
        updateTime: changedTime
      })
    ).toBe(1);
    const afterChangedTime = await repo.findById({ id: doc._id });
    expect(afterChangedTime?.updateTime?.getTime()).toBe(changedTime.getTime());
    expect(afterChangedTime?.indexes.map((idx) => idx.dataId)).toEqual(['vec-space']);

    // 2. 有效数组 + 未命中 + updateTime 相同 => 返回 0、原值不变。
    expect(
      await repo.removeCustomIndex({
        id: doc._id,
        vectorId: 'absent-vec',
        updateTime: changedTime
      })
    ).toBe(0);
    const afterSameTime = await repo.findById({ id: doc._id });
    expect(afterSameTime?.updateTime?.getTime()).toBe(changedTime.getTime());
    expect(afterSameTime?.indexes.map((idx) => idx.dataId)).toEqual(['vec-space']);

    // 3. 三态之一：真实空数组 [] 执行删除 => 返回 1 并更新 updateTime。
    const emptyArrayId = await seedRawDoc({
      teamId,
      tmbId,
      datasetId,
      collectionId,
      q: 'legacy-empty-array-indexes',
      updateTime: initialTime,
      indexes: []
    });
    expect(
      await repo.removeCustomIndex({
        id: emptyArrayId,
        vectorId: 'absent-vec',
        updateTime: changedTime
      })
    ).toBe(1);
    expect((await repo.findById({ id: emptyArrayId }))?.updateTime?.getTime()).toBe(
      changedTime.getTime()
    );

    // 4. 三态之二：历史缺失 indexes 字段 => 删除返回 0 且不改时间；追加允许晋升为数组，随后删除生效。
    const missingIndexesId = await seedRawDoc({
      teamId,
      tmbId,
      datasetId,
      collectionId,
      q: 'legacy-missing-indexes',
      updateTime: initialTime
    });
    expect(
      await repo.removeCustomIndex({
        id: missingIndexesId,
        vectorId: 'absent-vec',
        updateTime: changedTime
      })
    ).toBe(0);
    expect((await repo.findById({ id: missingIndexesId }))?.updateTime?.getTime()).toBe(
      initialTime.getTime()
    );
    expect(
      await repo.prependCustomIndex({
        id: missingIndexesId,
        newIndex: { type: DatasetDataIndexTypeEnum.custom, dataId: 'vec-promoted', text: 'p' },
        updateTime: changedTime
      })
    ).toBe(1);
    const promoted = await repo.findById({ id: missingIndexesId });
    expect(promoted?.indexes.map((idx) => idx.dataId)).toEqual(['vec-promoted']);
    expect(promoted?.updateTime?.getTime()).toBe(changedTime.getTime());
    expect(
      await repo.removeCustomIndex({
        id: missingIndexesId,
        vectorId: 'vec-promoted',
        updateTime: changedTime
      })
    ).toBe(1);
    expect((await repo.findById({ id: missingIndexesId }))?.indexes).toEqual([]);

    // 5. 三态之三：历史 indexes: null 脏行 => 删除返回 0 且不改时间；追加拒绝报错且零写入。
    const nullIndexesId = await seedRawDoc({
      teamId,
      tmbId,
      datasetId,
      collectionId,
      q: 'legacy-null-indexes',
      updateTime: initialTime,
      indexes: null
    });
    expect(
      await repo.removeCustomIndex({
        id: nullIndexesId,
        vectorId: 'absent-vec',
        updateTime: changedTime
      })
    ).toBe(0);
    await expect(
      repo.prependCustomIndex({
        id: nullIndexesId,
        newIndex: { type: DatasetDataIndexTypeEnum.custom, dataId: 'vec-denied', text: 'd' },
        updateTime: changedTime
      })
    ).rejects.toThrow(/must be an array/i);
    const nullIndexesRow = await repo.findById({ id: nullIndexesId });
    expect(nullIndexesRow?.updateTime?.getTime()).toBe(initialTime.getTime());
    expect(nullIndexesRow?.indexes).toEqual([]);
  });

  it('covers advanceImageParseWithEdit, retryEditableDocumentTrainingItems, markCancelledInitialTrainingError, readbacks, and tx rollback', async () => {
    const teamId = createEntityId();
    const otherTeamId = createEntityId();
    const tmbId = createEntityId();
    const datasetId = createEntityId();
    const collectionId = createEntityId();
    const t0 = new Date('2025-04-01T00:00:00.000Z');

    const [
      imgErrDoc,
      imgControlDoc,
      docTrainErr,
      docTrainActive,
      cancelTargetDoc,
      cancelNonTrainDoc,
      crossTeamDoc
    ] = await repo.createMany({
      items: [
        {
          teamId,
          tmbId,
          datasetId,
          collectionId,
          q: 'img-err-q',
          a: 'img-err-a',
          chunkIndex: 1,
          updateTime: t0,
          indexStatus: DatasetDataIndexStageEnum.imageParse,
          indexError: true,
          indexErrorMsg: 'img failed'
        },
        {
          teamId,
          tmbId,
          datasetId,
          collectionId,
          q: 'img-ctrl-q',
          a: 'img-ctrl-a',
          chunkIndex: 2,
          updateTime: t0,
          indexStatus: DatasetDataIndexStageEnum.imageParse
        },
        {
          teamId,
          tmbId,
          datasetId,
          collectionId,
          q: 'train-err-q',
          a: 'train-err-a',
          chunkIndex: 3,
          updateTime: t0,
          indexStatus: DatasetDataIndexStageEnum.index,
          indexError: true,
          indexErrorMsg: 'index failed'
        },
        {
          teamId,
          tmbId,
          datasetId,
          collectionId,
          q: 'train-active-q',
          a: 'train-active-a',
          chunkIndex: 4,
          updateTime: t0,
          indexStatus: DatasetDataIndexStageEnum.auto
        },
        {
          teamId,
          tmbId,
          datasetId,
          collectionId,
          q: 'cancel-target-q',
          updateTime: t0,
          indexStatus: DatasetDataIndexStageEnum.auto
        },
        {
          teamId,
          tmbId,
          datasetId,
          collectionId,
          q: 'cancel-indexed-q',
          updateTime: t0,
          indexStatus: DatasetDataIndexStatusEnum.indexed
        },
        {
          teamId: otherTeamId,
          tmbId,
          datasetId,
          collectionId,
          q: 'other-team-q',
          updateTime: t0,
          indexStatus: DatasetDataIndexStageEnum.imageParse,
          indexError: true,
          indexErrorMsg: 'other'
        }
      ]
    });

    // 读取快照与编辑/训练态校验
    expect((await repo.findEditSnapshotById({ id: docTrainErr._id }))?.updateTime?.getTime()).toBe(
      t0.getTime()
    );
    expect(
      (
        await repo.findEditableTrainingItem({
          teamId,
          datasetId,
          collectionId,
          taskId: imgErrDoc._id,
          onlyWithError: true
        })
      )?.q
    ).toBe('img-err-q');
    expect(
      await repo.findEditableTrainingItem({
        teamId,
        datasetId,
        collectionId,
        taskId: imgControlDoc._id,
        onlyWithError: true
      })
    ).toBeNull();
    expect(
      await repo.findTrainingTaskById({
        id: imgErrDoc._id,
        scope: { teamId: otherTeamId, datasetId, collectionId }
      })
    ).toBeNull();
    expect(
      await repo.existsRunnableWorkItem({
        teamId,
        datasetId,
        collectionId,
        id: imgErrDoc._id,
        synonymEnabled: false
      })
    ).toBe(false);
    expect(
      await repo.existsRunnableWorkItem({
        teamId,
        datasetId,
        collectionId,
        id: imgControlDoc._id,
        synonymEnabled: false
      })
    ).toBe(true);
    expect(
      await repo.findRunnableIndexWorkById({
        teamId,
        datasetId,
        collectionId,
        id: docTrainErr._id,
        synonymEnabled: false
      })
    ).toBeNull();

    // 事务回滚：3 个写方法全部回滚零落库
    await expect(
      runInTransaction(
        async (tx) => {
          expect(
            await repo.advanceImageParseWithEdit({
              teamId,
              datasetId,
              collectionId,
              taskId: imgErrDoc._id,
              onlyWithError: true,
              edit: { q: 'rolled-back-img' },
              nextStatus: DatasetDataIndexStageEnum.auto,
              tx
            })
          ).toBe(1);
          expect(
            await repo.retryEditableDocumentTrainingItems({
              teamId,
              datasetId,
              collectionId,
              taskId: docTrainErr._id,
              onlyWithError: true,
              edit: { q: 'rolled-back-retry' },
              tx
            })
          ).toBe(1);
          expect(
            await repo.markCancelledInitialTrainingError({
              teamId,
              datasetId,
              collectionId,
              id: cancelTargetDoc._id,
              errorMsg: 'rolled-back-cancel',
              tx
            })
          ).toBe(1);
          throw new Error('force rollback edit/retry/cancel');
        },
        { repos: [DatasetDataRepoToken] }
      )
    ).rejects.toThrow('force rollback edit/retry/cancel');

    expect((await repo.findTrainingTaskById({ id: imgErrDoc._id }))?.indexError).toBe(true);
    expect((await repo.findTrainingTaskById({ id: docTrainErr._id }))?.q).toBe('train-err-q');
    expect((await repo.findTrainingTaskById({ id: cancelTargetDoc._id }))?.indexStatus).toBe(
      DatasetDataIndexStageEnum.auto
    );

    // 1. advanceImageParseWithEdit: 作用域隔离 + onlyWithError + 编辑并推进为 auto
    expect(
      await repo.advanceImageParseWithEdit({
        teamId,
        datasetId,
        collectionId,
        taskId: imgControlDoc._id,
        onlyWithError: true,
        edit: { q: 'should-not-hit' },
        nextStatus: DatasetDataIndexStageEnum.auto
      })
    ).toBe(0);
    expect(
      await repo.advanceImageParseWithEdit({
        teamId,
        datasetId,
        collectionId,
        taskId: crossTeamDoc._id,
        onlyWithError: true,
        edit: { q: 'should-not-hit' },
        nextStatus: DatasetDataIndexStageEnum.auto
      })
    ).toBe(0);
    expect(
      await repo.advanceImageParseWithEdit({
        teamId,
        datasetId,
        collectionId,
        taskId: imgErrDoc._id,
        onlyWithError: true,
        edit: { q: 'img-fixed-q', a: 'img-fixed-a', chunkIndex: 11 },
        nextStatus: DatasetDataIndexStageEnum.auto
      })
    ).toBe(1);
    const advanced = await repo.findTrainingTaskById({
      id: imgErrDoc._id,
      scope: { teamId, datasetId, collectionId }
    });
    expect(advanced?.q).toBe('img-fixed-q');
    expect(advanced?.a).toBe('img-fixed-a');
    expect(advanced?.chunkIndex).toBe(11);
    expect(advanced?.indexStatus).toBe(DatasetDataIndexStageEnum.auto);
    expect(advanced?.indexError).toBeUndefined();
    expect(advanced?.indexErrorMsg).toBeUndefined();
    expect(
      (
        await repo.findRunnableIndexWorkById({
          teamId,
          datasetId,
          collectionId,
          id: imgErrDoc._id,
          synonymEnabled: false
        })
      )?.q
    ).toBe('img-fixed-q');
    expect(
      await repo.existsRunnableWorkItem({
        teamId,
        datasetId,
        collectionId,
        id: imgErrDoc._id,
        synonymEnabled: false
      })
    ).toBe(true);
    // 对照行未被改动
    expect((await repo.findTrainingTaskById({ id: imgControlDoc._id }))?.q).toBe('img-ctrl-q');
    expect((await repo.findTrainingTaskById({ id: crossTeamDoc._id }))?.q).toBe('other-team-q');

    // 2. retryEditableDocumentTrainingItems: onlyWithError=true 仅修失败项，忽略活跃项
    expect(
      await repo.retryEditableDocumentTrainingItems({
        teamId,
        datasetId,
        collectionId,
        onlyWithError: true,
        edit: { q: 'retried-q', a: 'retried-a', chunkIndex: 13 }
      })
    ).toBe(1);
    const retriedErr = await repo.findTrainingTaskById({ id: docTrainErr._id });
    expect(retriedErr?.q).toBe('retried-q');
    expect(retriedErr?.a).toBe('retried-a');
    expect(retriedErr?.chunkIndex).toBe(13);
    expect(retriedErr?.indexError).toBeUndefined();
    expect(retriedErr?.indexErrorMsg).toBeUndefined();
    expect(
      (
        await repo.findRunnableIndexWorkById({
          teamId,
          datasetId,
          collectionId,
          id: docTrainErr._id,
          synonymEnabled: false
        })
      )?.q
    ).toBe('retried-q');
    expect((await repo.findTrainingTaskById({ id: docTrainActive._id }))?.q).toBe('train-active-q');

    // 3. markCancelledInitialTrainingError: 非训练态/跨团队返回 0；命中项切换为 error 并写 errorMsg
    expect(
      await repo.markCancelledInitialTrainingError({
        teamId,
        datasetId,
        collectionId,
        id: cancelNonTrainDoc._id,
        errorMsg: 'nope'
      })
    ).toBe(0);
    expect(
      await repo.markCancelledInitialTrainingError({
        teamId: otherTeamId,
        datasetId,
        collectionId,
        id: cancelTargetDoc._id,
        errorMsg: 'wrong-team'
      })
    ).toBe(0);
    expect(
      await repo.markCancelledInitialTrainingError({
        teamId,
        datasetId,
        collectionId,
        id: cancelTargetDoc._id,
        errorMsg: 'cancelled by user'
      })
    ).toBe(1);
    // 取消后移出 TRAINING_TASK_STATUSES，由 findTrainingTaskById 返回 null，findById 回读错误终态。
    expect(await repo.findTrainingTaskById({ id: cancelTargetDoc._id })).toBeNull();
    const cancelled = await repo.findById({ id: cancelTargetDoc._id });
    expect(cancelled?.indexStatus).toBe(DatasetDataIndexStatusEnum.error);
    expect(cancelled?.indexError).toBeUndefined();
    expect(cancelled?.indexErrorMsg).toBe('cancelled by user');
    expect(
      await repo.existsRunnableWorkItem({
        teamId,
        datasetId,
        collectionId,
        id: cancelTargetDoc._id,
        synonymEnabled: false
      })
    ).toBe(false);
    expect((await repo.findById({ id: cancelNonTrainDoc._id }))?.indexStatus).toBe(
      DatasetDataIndexStatusEnum.indexed
    );
  });

  it('defaults history to [] on createMany while preserving undefined for legacy missing history', async () => {
    const teamId = createEntityId();
    const tmbId = createEntityId();
    const datasetId = createEntityId();
    const collectionId = createEntityId();

    const [created] = await repo.createMany({
      items: [{ teamId, tmbId, datasetId, collectionId, q: 'default-history-check' }]
    });
    expect(created.history).toEqual([]);
    const reloaded = await repo.findById({ id: created._id });
    expect(reloaded?.history).toEqual([]);

    const legacyId = await seedRawDoc({
      teamId,
      tmbId,
      datasetId,
      collectionId,
      q: 'legacy-missing-history'
    });
    const legacy = await repo.findById({ id: legacyId });
    expect(legacy?.history).toBeUndefined();
  });

  it('covers claimRebuildBatchRunning, advanceRunnableWorkItemStage, retryFailedTrainingItems, explicit stage overrides, and tx rollback', async () => {
    const teamId = createEntityId();
    const tmbId = createEntityId();
    const datasetId = createEntityId();
    const collectionId = createEntityId();

    const [synClaimDoc, synAdvanceDoc, autoDoc, rebuildFailDoc, synRunnableDoc] =
      await repo.createMany({
        items: [
          {
            teamId,
            tmbId,
            datasetId,
            collectionId,
            q: 'syn-claim-disabled',
            indexStatus: DatasetDataIndexStageEnum.rebuildSynonymPending
          },
          {
            teamId,
            tmbId,
            datasetId,
            collectionId,
            q: 'syn-advance-disabled',
            indexStatus: DatasetDataIndexStageEnum.rebuildSynonymPending
          },
          {
            teamId,
            tmbId,
            datasetId,
            collectionId,
            q: 'auto-stage-item',
            indexStatus: DatasetDataIndexStageEnum.auto
          },
          {
            teamId,
            tmbId,
            datasetId,
            collectionId,
            q: 'rebuild-failed-item',
            indexStatus: DatasetDataIndexStatusEnum.rebuildIndexFailed,
            indexErrorMsg: 'old rebuild error'
          },
          {
            teamId,
            tmbId,
            datasetId,
            collectionId,
            q: 'syn-claim-enabled',
            indexStatus: DatasetDataIndexStageEnum.rebuildSynonymPending
          }
        ]
      });

    // 显式指定 rebuildSynonymPending/Running 且 synonymEnabled=false：claim 返回 [] 但落库已推进为 running。
    const disabledClaimed = await runInTransaction(
      (tx) =>
        repo.claimRebuildBatchRunning({
          teamId,
          datasetId,
          collectionId,
          synonymEnabled: false,
          claims: [
            {
              pending: DatasetDataIndexStageEnum.rebuildSynonymPending,
              running: DatasetDataIndexStageEnum.rebuildSynonymRunning,
              ids: [synClaimDoc._id]
            }
          ],
          tx
        }),
      { repos: [DatasetDataRepoToken] }
    );
    expect(disabledClaimed).toEqual([]);
    expect((await repo.findById({ id: synClaimDoc._id }))?.indexStatus).toBe(
      DatasetDataIndexStageEnum.rebuildSynonymRunning
    );

    // synonymEnabled=true 时正常返回已领取 DTO。
    const enabledClaimed = await runInTransaction(
      (tx) =>
        repo.claimRebuildBatchRunning({
          teamId,
          datasetId,
          collectionId,
          synonymEnabled: true,
          claims: [
            {
              pending: DatasetDataIndexStageEnum.rebuildSynonymPending,
              running: DatasetDataIndexStageEnum.rebuildSynonymRunning,
              ids: [synRunnableDoc._id]
            }
          ],
          tx
        }),
      { repos: [DatasetDataRepoToken] }
    );
    expect(enabledClaimed.map((item) => item._id)).toEqual([synRunnableDoc._id]);
    expect(enabledClaimed[0]?.indexStatus).toBe(DatasetDataIndexStageEnum.rebuildSynonymRunning);

    // 显式阶段推进覆盖 synonymEnabled=false，返回 true 且状态更新。
    expect(
      await repo.advanceRunnableWorkItemStage({
        teamId,
        datasetId,
        collectionId,
        id: synAdvanceDoc._id,
        expectedStatus: DatasetDataIndexStageEnum.rebuildSynonymPending,
        nextStatus: DatasetDataIndexStageEnum.rebuildSynonymRunning,
        synonymEnabled: false
      })
    ).toBe(true);
    expect((await repo.findById({ id: synAdvanceDoc._id }))?.indexStatus).toBe(
      DatasetDataIndexStageEnum.rebuildSynonymRunning
    );

    // 常规推进 auto -> index，且旧 expectedStatus 拒绝推进。
    expect(
      await repo.advanceRunnableWorkItemStage({
        teamId,
        datasetId,
        collectionId,
        id: autoDoc._id,
        expectedStatus: DatasetDataIndexStageEnum.auto,
        nextStatus: DatasetDataIndexStageEnum.index,
        synonymEnabled: false
      })
    ).toBe(true);
    expect(
      await repo.advanceRunnableWorkItemStage({
        teamId,
        datasetId,
        collectionId,
        id: autoDoc._id,
        expectedStatus: DatasetDataIndexStageEnum.auto,
        nextStatus: DatasetDataIndexStageEnum.index,
        synonymEnabled: false
      })
    ).toBe(false);

    // 标记失败后再用 retryFailedTrainingItems 重试，校验清除 indexError/indexErrorMsg 及重建失败复位。
    expect(
      await repo.markRunnableWorkItemFailed({
        teamId,
        datasetId,
        collectionId,
        id: autoDoc._id,
        expectedStatus: DatasetDataIndexStageEnum.index,
        synonymEnabled: false,
        errorMsg: 'boom'
      })
    ).toBe(true);
    const failedAuto = await repo.findById({ id: autoDoc._id });
    expect(failedAuto?.indexError).toBe(true);
    expect(failedAuto?.indexErrorMsg).toBe('boom');

    // 事务异常回滚：回滚 claim / advance / retry。
    const [rollbackDoc] = await repo.createMany({
      items: [
        {
          teamId,
          tmbId,
          datasetId,
          collectionId,
          q: 'rollback-check',
          indexStatus: DatasetDataIndexStageEnum.rebuildIndexPending
        }
      ]
    });
    await expect(
      runInTransaction(
        async (tx) => {
          await repo.claimRebuildBatchRunning({
            teamId,
            datasetId,
            collectionId,
            synonymEnabled: false,
            claims: [
              {
                pending: DatasetDataIndexStageEnum.rebuildIndexPending,
                running: DatasetDataIndexStageEnum.rebuildIndexRunning,
                ids: [rollbackDoc._id]
              }
            ],
            tx
          });
          await repo.advanceRunnableWorkItemStage({
            teamId,
            datasetId,
            collectionId,
            id: rollbackDoc._id,
            expectedStatus: DatasetDataIndexStageEnum.rebuildIndexRunning,
            nextStatus: DatasetDataIndexStageEnum.index,
            synonymEnabled: false,
            tx
          });
          await repo.retryFailedTrainingItems({
            teamId,
            datasetId,
            collectionId,
            taskId: autoDoc._id,
            tx
          });
          throw new Error('rollback training state');
        },
        { repos: [DatasetDataRepoToken] }
      )
    ).rejects.toThrow('rollback training state');
    expect((await repo.findById({ id: rollbackDoc._id }))?.indexStatus).toBe(
      DatasetDataIndexStageEnum.rebuildIndexPending
    );
    expect((await repo.findById({ id: autoDoc._id }))?.indexError).toBe(true);

    // 正式重试单条失败文档任务与重建失败任务。
    expect(
      await repo.retryFailedTrainingItems({
        teamId,
        datasetId,
        collectionId,
        taskId: autoDoc._id
      })
    ).toBe(1);
    const retriedAuto = await repo.findById({ id: autoDoc._id });
    expect(retriedAuto?.indexStatus).toBe(DatasetDataIndexStageEnum.index);
    expect(retriedAuto?.indexError).toBeUndefined();
    expect(retriedAuto?.indexErrorMsg).toBeUndefined();

    expect(
      await repo.retryFailedTrainingItems({
        teamId,
        datasetId,
        collectionId,
        taskId: rebuildFailDoc._id
      })
    ).toBe(1);
    const retriedRebuild = await repo.findById({ id: rebuildFailDoc._id });
    expect(retriedRebuild?.indexStatus).toBe(DatasetDataIndexStageEnum.rebuildIndexPending);
    expect(retriedRebuild?.indexError).toBeUndefined();
    expect(retriedRebuild?.indexErrorMsg).toBeUndefined();
  });

  it('supports bounded listBatchForClearing (including rows without vectors) and scoped deleteByIds', async () => {
    const repo = injectRepo(DatasetDataRepoToken);
    const teamId = createEntityId();
    const tmbId = createEntityId();
    const datasetId = createEntityId();
    const colA = createEntityId();
    const colB = createEntityId();

    const created = await repo.createMany({
      items: [
        {
          teamId,
          tmbId,
          datasetId,
          collectionId: colA,
          q: 'indexed-1',
          indexes: [
            { type: DatasetDataIndexTypeEnum.default, dataId: 'vec-1', text: 'indexed-1' },
            { type: DatasetDataIndexTypeEnum.custom, dataId: 'vec-2', text: 'custom-1' }
          ]
        },
        {
          teamId,
          tmbId,
          datasetId,
          collectionId: colA,
          q: 'pending-without-vectors',
          indexStatus: DatasetDataIndexStageEnum.index
        },
        {
          teamId,
          tmbId,
          datasetId,
          collectionId: colA,
          q: 'indexed-3',
          indexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: 'vec-3', text: 'indexed-3' }]
        },
        {
          teamId,
          tmbId,
          datasetId,
          collectionId: colB,
          q: 'other-collection',
          indexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: 'vec-b', text: 'other' }]
        }
      ]
    });
    expect(created).toHaveLength(4);

    const clearedIds: string[] = [];
    const clearedVectors: string[] = [];
    await runInTransaction(
      async (tx) => {
        const batch1 = await repo.listBatchForClearing({
          teamId,
          datasetId,
          collectionId: colA,
          limit: 2,
          tx
        });
        expect(batch1).toHaveLength(2);
        clearedIds.push(...batch1.map((item) => item._id));
        clearedVectors.push(...batch1.flatMap((item) => item.vectorIds));
        expect(
          await repo.deleteByIds({
            teamId,
            datasetId,
            collectionId: colA,
            ids: batch1.map((item) => item._id),
            tx
          })
        ).toBe(2);

        const batch2 = await repo.listBatchForClearing({
          teamId,
          datasetId,
          collectionId: colA,
          limit: 2,
          tx
        });
        expect(batch2).toHaveLength(1);
        clearedIds.push(...batch2.map((item) => item._id));
        clearedVectors.push(...batch2.flatMap((item) => item.vectorIds));
        expect(
          await repo.deleteByIds({
            teamId,
            datasetId,
            collectionId: colA,
            ids: [...batch2.map((item) => item._id), created[3]._id],
            tx
          })
        ).toBe(1);

        expect(
          await repo.listBatchForClearing({ teamId, datasetId, collectionId: colA, limit: 10, tx })
        ).toEqual([]);
      },
      { repos: [DatasetDataRepoToken] }
    );

    expect(clearedIds.sort()).toEqual(
      created
        .slice(0, 3)
        .map((item) => item._id)
        .sort()
    );
    expect(clearedVectors.sort()).toEqual(['vec-1', 'vec-2', 'vec-3']);
    const remainingCounts = await repo.countByCollections({
      teamId,
      datasetId,
      collectionIds: [colA, colB]
    });
    expect(remainingCounts).toEqual([{ collectionId: colB, count: 1 }]);
  });

  it('rejects foreign-dialect and log-datasource transactions before early exits on both backends', async () => {
    const repoInstance = injectRepo(DatasetDataRepoToken);
    const foreignDialect = ctx.dialect === 'mongo' ? 'oceanbase' : 'mongo';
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
    const datasetId = createEntityId();

    try {
      for (const badTx of [foreignManaged.session, logManaged.session]) {
        await expect(
          repoInstance.listDeletionBatch({
            teamId: 'invalid',
            datasetId,
            collectionIds: 'all',
            tx: badTx
          })
        ).rejects.toThrow(DbConfigurationError);
        await expect(
          repoInstance.deleteBatch({ teamId: 'invalid', datasetId, ids: [], tx: badTx })
        ).rejects.toThrow(DbConfigurationError);
        await expect(repoInstance.findById({ id: 'invalid', tx: badTx })).rejects.toThrow(
          DbConfigurationError
        );
        await expect(repoInstance.countByDatasets({ scopes: [], tx: badTx })).rejects.toThrow(
          DbConfigurationError
        );
        await expect(repoInstance.createMany({ items: [], tx: badTx })).rejects.toThrow(
          DbConfigurationError
        );
        await expect(
          repoInstance.deleteByScope({ scope: { teamId: 'invalid' }, tx: badTx })
        ).rejects.toThrow(DbConfigurationError);
        await expect(
          repoInstance.findRecallItemsByVectorIds({
            teamId: 'invalid',
            datasetIds: [],
            collectionIds: [],
            vectorIds: [],
            tx: badTx
          })
        ).rejects.toThrow(DbConfigurationError);
        await expect(async () => {
          for await (const _ of repoInstance.iterateCollectionExportRows({
            teamId: 'invalid',
            datasetId: 'invalid',
            collectionId: 'invalid',
            tx: badTx
          })) {
            // unreachable
          }
        }).rejects.toThrow(DbConfigurationError);
      }
    } finally {
      foreignManaged.dispose();
      logManaged.dispose();
    }
  });

  it('verifies hot query indexes, readPreference/readConcern, and legacy in-place index upgrades', async () => {
    if (ctx.dialect !== 'mongo') {
      return;
    }
    const teamId = createEntityId();
    const tmbId = createEntityId();
    const datasetId = createEntityId();
    const collectionId = createEntityId();

    const harness = await createMongoTestHarness({
      collections: [datasetDataMongoCollection]
    });
    try {
      const repoInstance = injectRepo(DatasetDataRepoToken);
      const model = harness.getModel(datasetDataMongoCollection);

      const [createdIndexed] = await repoInstance.createMany({
        items: [
          {
            teamId,
            tmbId,
            datasetId,
            collectionId,
            q: 'indexed',
            chunkIndex: 0,
            indexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: 'vec-explain', text: 't' }],
            indexStatus: DatasetDataIndexStageEnum.index,
            updateTime: new Date('2025-03-01T00:00:00.000Z')
          }
        ]
      });

      const explainRecall = await captureAndExplainMongoQuery({
        model,
        method: 'find',
        run: () =>
          repoInstance.findRecallItemsByVectorIds({
            teamId,
            datasetIds: [datasetId],
            collectionIds: [collectionId],
            vectorIds: ['vec-explain'],
            useReadReplica: true
          })
      });
      expect(explainRecall.explain.hasCollscan).toBe(false);
      expect(
        explainRecall.explain.usesIndex('teamId_1_datasetId_1_collectionId_1_indexes.dataId_1')
      ).toBe(true);

      const explainListPage = await captureAndExplainMongoQuery({
        model,
        method: 'find',
        run: () => repoInstance.listPage({ teamId, datasetId, collectionId, offset: 0, limit: 10 })
      });
      expect(explainListPage.explain.hasCollscan).toBe(false);
      expect(explainListPage.explain.hasStage('IXSCAN')).toBe(true);

      const explainInitialQuotes = await captureAndExplainMongoQuery({
        model,
        method: 'find',
        run: () =>
          repoInstance.listInitialQuotes({
            teamId,
            datasetId,
            collectionId,
            beforeChatTime: new Date('2025-04-01T00:00:00.000Z'),
            limit: 10
          })
      });
      expect(explainInitialQuotes.explain.hasCollscan).toBe(false);

      const explainAdjacentQuotes = await captureAndExplainMongoQuery({
        model,
        method: 'find',
        run: () =>
          repoInstance.listAdjacentQuotes({
            teamId,
            datasetId,
            collectionId,
            direction: 'next',
            cursorId: createdIndexed._id,
            cursorChunkIndex: 0,
            limit: 10
          })
      });
      expect(explainAdjacentQuotes.explain.hasCollscan).toBe(false);

      const explainRunnableWork = await captureAndExplainMongoQuery({
        model,
        method: 'find',
        run: () =>
          repoInstance.listRunnableIndexWork({
            teamId,
            datasetId,
            collectionId,
            synonymEnabled: false,
            limit: 10
          })
      });
      expect(explainRunnableWork.explain.hasCollscan).toBe(false);
      expect(
        explainRunnableWork.explain.usesIndex('teamId_1_datasetId_1_collectionId_1_indexStatus_1')
      ).toBe(true);

      const explainUpdateScopes = await captureAndExplainMongoQuery({
        model,
        method: 'find',
        run: () =>
          repoInstance.listUpdateTimeScopes({
            start: new Date('2025-02-28T00:00:00.000Z'),
            end: new Date('2025-03-02T00:00:00.000Z')
          })
      });
      expect(explainUpdateScopes.explain.hasCollscan).toBe(false);
      expect(explainUpdateScopes.explain.usesIndex('updateTime_1')).toBe(true);

      const captureAndExplainAggregate = async (run: () => Promise<unknown>) => {
        const aggSpy = vi.spyOn(model, 'aggregate');
        try {
          await run();
          const pipeline = aggSpy.mock.lastCall?.[0];
          if (!Array.isArray(pipeline)) {
            throw new Error('Expected model.aggregate(pipeline) to be invoked');
          }
          aggSpy.mockRestore();
          const rawExplain = await model.aggregate(pipeline).explain('executionStats');
          return inspectMongoExplainResult(rawExplain);
        } finally {
          aggSpy.mockRestore();
        }
      };

      const aggExplains = [
        await captureAndExplainAggregate(() =>
          repoInstance.countByDatasets({ scopes: [{ teamId, datasetId }] })
        ),
        await captureAndExplainAggregate(() =>
          repoInstance.countByCollections({ teamId, datasetId, collectionIds: [collectionId] })
        ),
        await captureAndExplainAggregate(() =>
          repoInstance.countTrainingStatusByCollections({
            teamId,
            datasetId,
            collectionIds: [collectionId]
          })
        ),
        await captureAndExplainAggregate(() =>
          repoInstance.getCollectionTrainingDetailCounts({ teamId, datasetId, collectionId })
        ),
        await captureAndExplainAggregate(() =>
          repoInstance.getBackupExportSchema({ teamId, datasetId, collectionIds: [collectionId] })
        ),
        await captureAndExplainAggregate(() =>
          repoInstance.findCollectionIdsWithRunnableIndex({
            teamId,
            datasetId,
            collectionIds: [collectionId],
            synonymEnabled: false
          })
        ),
        await captureAndExplainAggregate(() =>
          repoInstance.findCollectionIdsWithRebuildableData({ teamId, datasetId })
        )
      ];
      for (const aggExplain of aggExplains) {
        expect(aggExplain.hasCollscan).toBe(false);
      }

      // readPreference / readConcern spy checks
      const findSpy = vi.spyOn(model, 'find');
      const getCallOptions = (spy: { mock: { lastCall?: unknown[] } }) =>
        spy.mock.lastCall?.[2] as { readPreference?: unknown; readConcern?: unknown } | undefined;
      try {
        await repoInstance.findRecallItemsByVectorIds({
          teamId,
          datasetIds: [datasetId],
          collectionIds: [collectionId],
          vectorIds: ['vec-explain'],
          useReadReplica: true
        });
        expect(getCallOptions(findSpy)).toMatchObject({
          readPreference: 'secondaryPreferred',
          readConcern: { level: 'local' }
        });

        await repoInstance.findRecallItemsByVectorIds({
          teamId,
          datasetIds: [datasetId],
          collectionIds: [collectionId],
          vectorIds: ['vec-explain'],
          useReadReplica: false
        });
        expect(getCallOptions(findSpy)?.readPreference).toBe('primary');
        expect(getCallOptions(findSpy)?.readConcern).toBeUndefined();
      } finally {
        findSpy.mockRestore();
      }

      // Legacy in-place index sync with DATASET_SYNONYM_ENABLED=false and true
      const origSynonym = process.env.DATASET_SYNONYM_ENABLED;
      try {
        process.env.DATASET_SYNONYM_ENABLED = 'false';
        await assertLegacyMongoIndexUpgradeInPlace({
          client: harness.client,
          collection: datasetDataMongoCollection,
          legacyIndexes: [
            { key: { teamId: 1, datasetId: 1, collectionId: 1, chunkIndex: 1, updateTime: -1 } },
            { key: { teamId: 1, datasetId: 1, collectionId: 1, 'indexes.dataId': 1 } },
            { key: { indexStatus: 1, teamId: 1, datasetId: 1 } },
            { key: { teamId: 1, datasetId: 1, collectionId: 1, indexStatus: 1 } },
            { key: { updateTime: 1 } }
          ]
        });

        process.env.DATASET_SYNONYM_ENABLED = 'true';
        await assertLegacyMongoIndexUpgradeInPlace({
          client: harness.client,
          collection: datasetDataMongoCollection,
          legacyIndexes: [
            { key: { teamId: 1, datasetId: 1, collectionId: 1, chunkIndex: 1, updateTime: -1 } },
            { key: { teamId: 1, datasetId: 1, collectionId: 1, 'indexes.dataId': 1 } },
            { key: { indexStatus: 1, teamId: 1, datasetId: 1 } },
            { key: { teamId: 1, datasetId: 1, collectionId: 1, indexStatus: 1 } },
            { key: { updateTime: 1 } }
          ],
          expectedCreatedIndexNames: [
            'teamId_1_datasetId_1_synonymVersion_1_synonymRebuildingVersion_1'
          ]
        });
      } finally {
        if (origSynonym === undefined) {
          delete process.env.DATASET_SYNONYM_ENABLED;
        } else {
          process.env.DATASET_SYNONYM_ENABLED = origSynonym;
        }
      }
    } finally {
      await harness.close();
    }
  }, 60_000);

  it('handles SeekDB-specific edge cases: NO_BACKSLASH_ESCAPES, param budgets, 80KB UTF-8, PAD SPACE, unique conflicts, and EXPLAIN plans', async () => {
    if (ctx.dialect !== 'oceanbase') {
      return;
    }
    const obDb = getObDb();
    const teamId = createEntityId();
    const tmbId = createEntityId();
    const datasetId = createEntityId();
    const colA = createEntityId();
    const colB = createEntityId();

    // Case A1: NO_BACKSLASH_ESCAPES under listPage searchText
    await repo.createMany({
      items: [
        {
          teamId,
          tmbId,
          datasetId,
          collectionId: colA,
          q: 'pct 100% match',
          a: 'a1',
          chunkIndex: 0
        },
        {
          teamId,
          tmbId,
          datasetId,
          collectionId: colA,
          q: 'pct 1000 match',
          a: 'a2',
          chunkIndex: 1
        },
        {
          teamId,
          tmbId,
          datasetId,
          collectionId: colA,
          q: 'under_score key',
          a: 'a3',
          chunkIndex: 2
        },
        {
          teamId,
          tmbId,
          datasetId,
          collectionId: colA,
          q: 'bang!mark value',
          a: 'a4',
          chunkIndex: 3
        },
        {
          teamId,
          tmbId,
          datasetId,
          collectionId: colA,
          q: 'path\\dir\\file',
          a: 'a5',
          chunkIndex: 4
        }
      ]
    });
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
        for (const [needle, expectedQ] of [
          ['100%', 'pct 100% match'],
          ['UNDER_SCORE', 'under_score key'],
          ['bang!mark', 'bang!mark value'],
          ['path\\dir', 'path\\dir\\file']
        ] as const) {
          const page = await repo.listPage({
            teamId,
            datasetId,
            collectionId: colA,
            searchText: needle,
            offset: 0,
            limit: 10,
            tx: managed.session
          });
          expect(page.total).toBe(1);
          expect(page.list[0]?.q).toBe(expectedQ);
        }

        // 同 NO_BACKSLASH_ESCAPES 会话内完整写入 JSON + 含反斜杠字符串 → 回读 → existsByText → 更新 → 删除闭环。
        const bsQ = 'write\\dir\\quote"q';
        const bsA = 'write\\ans"a';
        const bsMeta = { key: 'val\\with"quote' };
        const bsImageDesc = { img1: 'desc\\with"quote' };
        const bsHistory = [
          { q: 'old\\q"1', a: 'old\\a', updateTime: new Date('2025-01-01T00:00:00.000Z') }
        ];
        const bsDraft = [{ type: DatasetDataIndexTypeEnum.custom, text: 'draft\\idx"1' }];
        const bsVecId = 'vec\\bs"1';
        const [bsCreated] = await repo.createMany({
          items: [
            {
              teamId,
              tmbId,
              datasetId,
              collectionId: colA,
              q: bsQ,
              a: bsA,
              imageDescMap: bsImageDesc,
              metadata: bsMeta,
              history: bsHistory,
              draftIndexes: bsDraft,
              indexErrorMsg: 'err\\msg"1',
              indexes: [{ type: DatasetDataIndexTypeEnum.custom, dataId: bsVecId, text: bsQ }]
            }
          ],
          tx: managed.session
        });
        const bsReloaded = await repo.findById({ id: bsCreated!._id, tx: managed.session });
        expect(bsReloaded?.q).toBe(bsQ);
        expect(bsReloaded?.a).toBe(bsA);
        expect(bsReloaded?.imageDescMap).toEqual(bsImageDesc);
        expect(bsReloaded?.metadata).toEqual(bsMeta);
        expect(bsReloaded?.history).toEqual(bsHistory);
        expect(bsReloaded?.draftIndexes).toEqual(bsDraft);
        expect(bsReloaded?.indexErrorMsg).toBe('err\\msg"1');
        expect(bsReloaded?.indexes[0]?.dataId).toBe(bsVecId);
        expect(bsReloaded?.indexes[0]?.text).toBe(bsQ);
        expect(
          await repo.existsExactContent({
            teamId,
            datasetId,
            collectionId: colA,
            q: bsQ,
            a: bsA,
            tx: managed.session
          })
        ).toBe(true);
        expect(
          await repo.existsExactContent({
            teamId,
            datasetId,
            collectionId: colA,
            q: 'write\\\\dir\\quote"q',
            a: bsA,
            tx: managed.session
          })
        ).toBe(false);
        expect(
          await repo.updateContentAndIndexes({
            id: bsCreated!._id,
            q: `${bsQ}\\u`,
            a: `${bsA}\\u`,
            metadata: { updated: 'x\\y"z' },
            indexes: [
              { type: DatasetDataIndexTypeEnum.custom, dataId: `${bsVecId}\\u`, text: 't\\u"1' }
            ],
            tx: managed.session
          })
        ).toBe(1);
        expect(await repo.deleteById({ id: bsCreated!._id, tx: managed.session })).toBe(1);
      } finally {
        managed.dispose();
        await sql`SET SESSION sql_mode = ${originalMode}`.execute(trx);
      }
    });

    // Case C3: 80KB UTF-8 text + fractional chunkIndex
    const bigText = `汉${'a'.repeat(80_000)}`;
    const [bigCreated] = await repo.createMany({
      items: [
        {
          teamId,
          tmbId,
          datasetId,
          collectionId: colB,
          q: bigText,
          a: bigText,
          indexErrorMsg: bigText,
          chunkIndex: 1.75,
          indexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: 'vec-big', text: bigText }]
        }
      ]
    });
    const bigLoaded = await repo.findById({ id: bigCreated._id });
    expect(bigLoaded?.q).toBe(bigText);
    expect(bigLoaded?.a).toBe(bigText);
    expect(bigLoaded?.indexErrorMsg).toBe(bigText);
    expect(bigLoaded?.chunkIndex).toBe(1.75);
    expect(bigLoaded?.indexes[0]?.text).toBe(bigText);

    // PAD SPACE trailing-space guards across exact content, vector IDs, and imageId
    const [spaceDoc] = await repo.createMany({
      items: [
        {
          teamId,
          tmbId,
          datasetId,
          collectionId: colB,
          q: 'exact',
          a: 'ans',
          imageId: ' ',
          indexes: [{ type: DatasetDataIndexTypeEnum.custom, dataId: 'vec-space', text: 't' }]
        }
      ]
    });
    expect(
      await repo.existsExactContent({
        teamId,
        datasetId,
        collectionId: colB,
        q: 'exact ',
        a: 'ans'
      })
    ).toBe(false);
    expect(
      await repo.existsExactContent({
        teamId,
        datasetId,
        collectionId: colB,
        q: 'exact',
        a: 'ans '
      })
    ).toBe(false);
    expect(
      await repo.existsExactContent({ teamId, datasetId, collectionId: colB, q: 'exact', a: 'ans' })
    ).toBe(true);
    expect(
      await repo.findRecallItemsByVectorIds({
        teamId,
        datasetIds: [datasetId],
        collectionIds: [colB],
        vectorIds: ['vec-space ']
      })
    ).toEqual([]);
    expect(
      await repo.listReferencedVectorIds({
        teamId,
        datasetId,
        collectionId: colB,
        vectorIds: ['vec-space ']
      })
    ).toEqual([]);
    expect(
      await repo.replaceCustomIndex({
        id: spaceDoc._id,
        oldVectorId: 'vec-space ',
        newIndex: { type: DatasetDataIndexTypeEnum.custom, dataId: 'vec-new', text: 'new' }
      })
    ).toBe(0);
    const spaceImages: string[] = [];
    for await (const img of repo.iterateArchiveImageFilesByCollectionIds({
      teamId,
      datasetId,
      collectionIds: [colB]
    })) {
      spaceImages.push(img.imageId);
    }
    expect(spaceImages).toContain(' ');

    // Case D2: DbUniqueConflictError mapping for parent PK and child PK
    try {
      await repo.createMany({
        items: [{ _id: spaceDoc._id, teamId, tmbId, datasetId, collectionId: colB, q: 'dup' }]
      });
      expect.unreachable('Expected DbUniqueConflictError for duplicate parent _id');
    } catch (err) {
      expect(err).toBeInstanceOf(DbUniqueConflictError);
      expect((err as DbUniqueConflictError).table).toBe(DatasetDataTableName);
    }
    // 预置父行尚不存在的孤儿索引行，经仓储 createMany 验证子表冲突归因与父行完整回滚。
    const orphanParentId = createEntityId();
    await obDb
      .insertInto(DatasetDataIndexTableName)
      .values({
        dataset_data_id: orphanParentId,
        seq: 0,
        team_id: teamId,
        dataset_id: datasetId,
        collection_id: colB,
        index_type: DatasetDataIndexTypeEnum.custom,
        vector_id: 'dup-child-orphan',
        index_text: 'dup'
      })
      .execute();
    try {
      await repo.createMany({
        items: [
          {
            _id: orphanParentId,
            teamId,
            tmbId,
            datasetId,
            collectionId: colB,
            q: 'orphan-conflict',
            indexes: [{ type: DatasetDataIndexTypeEnum.custom, dataId: 'vec-orphan', text: 't' }]
          }
        ]
      });
      expect.unreachable('Expected DbUniqueConflictError for child PRIMARY conflict');
    } catch (err) {
      expect(err).toBeInstanceOf(DbUniqueConflictError);
      const conflict = err as DbUniqueConflictError;
      expect(conflict.table).toBe(DatasetDataIndexTableName);
      expect(conflict.constraint).toBe('PRIMARY');
    } finally {
      expect(await repo.findById({ id: orphanParentId })).toBeNull();
      await obDb
        .deleteFrom(DatasetDataIndexTableName)
        .where('dataset_data_id', '=', orphanParentId)
        .execute();
    }

    // Case D2: concurrent single-snapshot read interleaved with updateContentAndIndexes
    const [raceDoc] = await repo.createMany({
      items: [
        {
          teamId,
          tmbId,
          datasetId,
          collectionId: colB,
          q: 'v1',
          a: 'a1',
          indexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: 'vec-v1', text: 'v1' }]
        }
      ]
    });
    const writer = repo.updateContentAndIndexes({
      id: raceDoc._id,
      q: 'v2',
      a: 'a2',
      indexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: 'vec-v2', text: 'v2' }],
      updateTime: new Date('2025-05-01T00:00:00.000Z')
    });
    const reader = repo.findById({ id: raceDoc._id });
    const [, snap] = await Promise.all([writer, reader]);
    expect(snap).not.toBeNull();
    if (snap!.q === 'v1') {
      expect(snap!.indexes.map((i) => i.dataId)).toEqual(['vec-v1']);
    } else {
      expect(snap!.q).toBe('v2');
      expect(snap!.indexes.map((i) => i.dataId)).toEqual(['vec-v2']);
    }

    // Case B1: param budget <= 2,000 for countByDatasets (> 1,600 scopes) and findRecallItemsByVectorIds
    const manyScopes = Array.from({ length: 1_650 }, () => ({
      teamId: createEntityId(),
      datasetId: createEntityId()
    }));
    manyScopes[1_649] = { teamId, datasetId };
    const executor = obDb.getExecutor();
    const paramSpy = vi.spyOn(executor, 'executeQuery');
    let scopeCounts: Array<{ datasetId: string; total: number }> = [];
    try {
      scopeCounts = await repo.countByDatasets({ scopes: manyScopes });
      for (const call of paramSpy.mock.calls) {
        expect(call[0]?.parameters.length ?? 0).toBeLessThanOrEqual(2_000);
      }
    } finally {
      paramSpy.mockRestore();
    }
    expect(scopeCounts).toEqual([{ datasetId, total: 8 }]);

    // Case B2: chunked > DEFAULT_OCEANBASE_INSERT_CHUNK_SIZE deleteByIds
    const extraCount = DEFAULT_OCEANBASE_INSERT_CHUNK_SIZE + 5;
    const extraDocs = await repo.createMany({
      items: Array.from({ length: extraCount }, (_, idx) => ({
        teamId,
        tmbId,
        datasetId,
        collectionId: colB,
        q: `extra-${idx}`,
        indexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: `vec-extra-${idx}`, text: 't' }]
      }))
    });
    const extraIds = extraDocs.map((d) => d._id);
    const paramSpyRecall = vi.spyOn(executor, 'executeQuery');
    try {
      const recalled = await repo.findRecallItemsByVectorIds({
        teamId,
        datasetIds: [datasetId],
        collectionIds: [colB],
        vectorIds: extraDocs.map((_, idx) => `vec-extra-${idx}`)
      });
      expect(recalled).toHaveLength(extraCount);
      for (const call of paramSpyRecall.mock.calls) {
        expect(call[0]?.parameters.length ?? 0).toBeLessThanOrEqual(2_000);
      }
    } finally {
      paramSpyRecall.mockRestore();
    }
    expect(await repo.deleteByIds({ teamId, datasetId, collectionId: colB, ids: extraIds })).toBe(
      extraCount
    );

    // Case E/F: SeekDB EXPLAIN index verification with multi-tenant noise rows
    const noiseParents = Array.from({ length: 300 }, (_, i) => ({
      _id: createEntityId(),
      team_id: createEntityId(),
      tmb_id: createEntityId(),
      dataset_id: createEntityId(),
      collection_id: createEntityId(),
      q: `noise ${i}`,
      a: `noise-a ${i}`,
      image_id: null,
      image_desc_map: null,
      metadata: null,
      history: null,
      oldest_history_time: null,
      draft_indexes: null,
      create_time: new Date('2025-01-01T00:00:00.000Z'),
      update_time: new Date('2025-01-01T00:00:00.000Z'),
      update_time_is_null: 0,
      chunk_index: i,
      index_status: null,
      index_status_is_null: 0,
      indexes_state: DATASET_DATA_INDEXES_STATE.array,
      index_error: null,
      index_error_msg: null,
      training_index_size: null,
      synonym_version: 0,
      synonym_rebuilding_version: null
    }));
    await obDb.insertInto(DatasetDataTableName).values(noiseParents).execute();
    await obDb
      .insertInto(DatasetDataIndexTableName)
      .values(
        noiseParents.map((p, i) => ({
          dataset_data_id: p._id,
          seq: 0,
          team_id: p.team_id,
          dataset_id: p.dataset_id,
          collection_id: p.collection_id,
          index_type: DatasetDataIndexTypeEnum.default,
          vector_id: `vec-noise-${i}`,
          index_text: `noise ${i}`
        }))
      )
      .execute();
    await sql.raw(`ANALYZE TABLE \`${DatasetDataTableName}\``).execute(obDb);
    await sql.raw(`ANALYZE TABLE \`${DatasetDataIndexTableName}\``).execute(obDb);

    const explainCapture = createOceanBaseExplainCapture({
      executor: obDb,
      repoToken: DatasetDataRepoToken
    });
    const assertExplainCaptured = async (
      name: string,
      captured: Awaited<ReturnType<typeof explainCapture.captureNonTx>>,
      options?: { forbidChildWideColumns?: boolean }
    ) => {
      expect(captured.length, `${name} should emit SQL`).toBeGreaterThan(0);
      if (options?.forbidChildWideColumns) {
        for (const query of captured) {
          expect(query.sql, `${name} should not select index_text`).not.toContain('index_text');
          expect(query.sql, `${name} should not select index_type`).not.toContain('index_type');
        }
      }
      for (const entry of await explainCapture.explainQueries(captured)) {
        expect(entry.plan, `${name} plan: ${entry.plan}\nsql: ${entry.sql}`).not.toMatch(
          /TABLE FULL SCAN/i
        );
      }
    };
    const explainQueries = async (
      name: string,
      run: () => Promise<unknown>,
      options?: { forbidChildWideColumns?: boolean }
    ) => assertExplainCaptured(name, await explainCapture.captureNonTx(run), options);

    const [indexedDoc] = await repo.createMany({
      items: [
        {
          teamId,
          tmbId,
          datasetId,
          collectionId: colA,
          q: 'explain-target',
          chunkIndex: 10,
          indexStatus: DatasetDataIndexStageEnum.index,
          synonymVersion: 1,
          updateTime: new Date('2025-06-01T00:00:00.000Z'),
          indexes: [{ type: DatasetDataIndexTypeEnum.default, dataId: 'vec-explain', text: 't' }]
        }
      ]
    });

    await explainQueries('findById', () => repo.findById({ id: indexedDoc._id }));
    await explainQueries('findRecallItemsByVectorIds', () =>
      repo.findRecallItemsByVectorIds({
        teamId,
        datasetIds: [datasetId],
        collectionIds: [colA],
        vectorIds: ['vec-explain']
      })
    );
    await explainQueries('listReferencedVectorIds', () =>
      repo.listReferencedVectorIds({
        teamId,
        datasetId,
        collectionId: colA,
        vectorIds: ['vec-explain']
      })
    );
    await explainQueries('listInitialQuotes', () =>
      repo.listInitialQuotes({
        teamId,
        datasetId,
        collectionId: colA,
        beforeChatTime: new Date('2025-07-01T00:00:00.000Z'),
        limit: 10
      })
    );
    await explainQueries('listAdjacentQuotes', () =>
      repo.listAdjacentQuotes({
        teamId,
        datasetId,
        collectionId: colA,
        direction: 'next',
        cursorId: indexedDoc._id,
        cursorChunkIndex: 10,
        limit: 10
      })
    );
    await explainQueries('listPage', () =>
      repo.listPage({ teamId, datasetId, collectionId: colA, offset: 0, limit: 10 })
    );
    await explainQueries('iterateArchiveImageFilesByCollectionIds', async () => {
      for await (const _ of repo.iterateArchiveImageFilesByCollectionIds({
        teamId,
        datasetId,
        collectionIds: [colA]
      })) {
        // consume
      }
    });
    await explainQueries('listUpdateTimeScopes', () =>
      repo.listUpdateTimeScopes({
        start: new Date('2025-05-31T00:00:00.000Z'),
        end: new Date('2025-06-02T00:00:00.000Z')
      })
    );
    await explainQueries('iterateCollectionExportRows', async () => {
      for await (const _ of repo.iterateCollectionExportRows({
        teamId,
        datasetId,
        collectionId: colA
      })) {
        // consume
      }
    });
    await explainQueries('getBackupExportSchema', () =>
      repo.getBackupExportSchema({ teamId, datasetId, collectionIds: [colA] })
    );
    await explainQueries('iterateBackupExportRows', async () => {
      for await (const _ of repo.iterateBackupExportRows({ teamId, datasetId })) {
        // consume
      }
    });
    await explainQueries('existsExactContent', () =>
      repo.existsExactContent({ teamId, datasetId, collectionId: colA, q: 'explain-target' })
    );
    await explainQueries(
      'listDeletionBatch',
      () => repo.listDeletionBatch({ teamId, datasetId, collectionIds: [colA] }),
      { forbidChildWideColumns: true }
    );
    await assertExplainCaptured(
      'listVectorTargets',
      await explainCapture.captureRolledBackTx((tx) =>
        repo.listVectorTargets({ teamId, datasetIds: [datasetId], collectionIds: [colA], tx })
      ),
      { forbidChildWideColumns: true }
    );
    await assertExplainCaptured(
      'listBatchForClearing',
      await explainCapture.captureRolledBackTx((tx) =>
        repo.listBatchForClearing({ teamId, datasetId, collectionId: colA, limit: 10, tx })
      ),
      { forbidChildWideColumns: true }
    );
    await explainQueries('existsBySynonymVersionNotEqual', () =>
      repo.existsBySynonymVersionNotEqual({ teamId, datasetId, version: 99 })
    );
    await explainQueries('countByDatasets', () =>
      repo.countByDatasets({ scopes: [{ teamId, datasetId }] })
    );
    await explainQueries('countByCollections', () =>
      repo.countByCollections({ teamId, datasetId, collectionIds: [colA] })
    );
    await explainQueries('countTrainingStatusByCollections', () =>
      repo.countTrainingStatusByCollections({ teamId, datasetId, collectionIds: [colA] })
    );
    await explainQueries('getCollectionTrainingDetailCounts', () =>
      repo.getCollectionTrainingDetailCounts({ teamId, datasetId, collectionId: colA })
    );
    await explainQueries('existsTrainingWork', () =>
      repo.existsTrainingWork({
        teamId,
        datasetId,
        collectionId: colA,
        mode: 'runnable',
        synonymEnabled: false
      })
    );
    await explainQueries('findCollectionIdsWithRunnableIndex', () =>
      repo.findCollectionIdsWithRunnableIndex({
        teamId,
        datasetId,
        collectionIds: [colA],
        synonymEnabled: false
      })
    );
    await explainQueries('findCollectionIdsWithRebuildableData', () =>
      repo.findCollectionIdsWithRebuildableData({ teamId, datasetId })
    );
    await explainQueries('listRunnableIndexWork', () =>
      repo.listRunnableIndexWork({
        teamId,
        datasetId,
        collectionId: colA,
        synonymEnabled: false,
        limit: 10
      })
    );
    await explainQueries('markCollectionsRebuildPending', () =>
      repo.markCollectionsRebuildPending({
        teamId,
        datasetId,
        collectionIds: [colA],
        indexStatus: DatasetDataIndexStageEnum.rebuildIndexPending
      })
    );
    await assertExplainCaptured(
      'deleteByScope',
      await explainCapture.captureRolledBackTx((tx) =>
        repo.deleteByScope({ scope: { teamId, datasetId, collectionId: colA }, tx })
      )
    );
  }, 120_000);

  it('deletes parent dataset_datas before child dataset_data_indexes and avoids orphan rows under concurrent write/delete', async () => {
    if (ctx.dialect !== 'oceanbase') {
      return;
    }
    const obDb = getObDb();
    const teamId = createEntityId();
    const tmbId = createEntityId();
    const datasetId = createEntityId();
    const collectionId = createEntityId();

    const makeIds = async (count: number) => {
      const ids = Array.from({ length: count }, () => createEntityId());
      await repo.createMany({
        items: ids.map((_id, idx) => ({
          _id,
          teamId,
          tmbId,
          datasetId,
          collectionId,
          q: `delete-order-${idx}`,
          a: '',
          chunkIndex: idx,
          indexes: [
            { type: DatasetDataIndexTypeEnum.default, dataId: `vec-${_id}`, text: `t-${idx}` }
          ]
        }))
      });
      return ids;
    };

    const assertParentDeletedBeforeChild = async (
      run: (tx: Parameters<Parameters<typeof runInTransaction>[0]>[0]) => Promise<unknown>
    ) => {
      await runInTransaction(
        async (tx) => {
          const txExecutor = getOceanBaseExecutor<DatasetDataDatabase>({ tx }).getExecutor();
          const spy = vi.spyOn(txExecutor, 'executeQuery');
          const statements: string[] = [];
          try {
            await run(tx);
            for (const call of spy.mock.calls) {
              if (call[0] !== undefined) {
                statements.push(call[0].sql.toLowerCase());
              }
            }
          } finally {
            spy.mockRestore();
          }
          const parentIdx = statements.findIndex((s) =>
            s.includes(`delete from \`${DatasetDataTableName}\``)
          );
          const childIdx = statements.findIndex((s) =>
            s.includes(`delete from \`${DatasetDataIndexTableName}\``)
          );
          expect(parentIdx).toBeGreaterThanOrEqual(0);
          expect(childIdx).toBeGreaterThan(parentIdx);
        },
        { repos: [DatasetDataRepoToken] }
      );
    };

    const [idSingle, idBatch, idIds, idScope] = await makeIds(4);
    await assertParentDeletedBeforeChild((tx) => repo.deleteById({ id: idSingle!, tx }));
    await assertParentDeletedBeforeChild((tx) =>
      repo.deleteBatch({ teamId, datasetId, ids: [idBatch!], tx })
    );
    await assertParentDeletedBeforeChild((tx) =>
      repo.deleteByIds({ teamId, datasetId, collectionId, ids: [idIds!], tx })
    );
    await assertParentDeletedBeforeChild((tx) =>
      repo.deleteByScope({ scope: { teamId, datasetId, collectionId }, tx })
    );
    expect(idScope).toBeDefined();

    // 真实并发竞态回归：父行初始 0 子行时，T1 锁父行后写入子行，T2 并发 deleteById 必须等待父锁并在提交后同步清零子表，零孤儿行。
    const raceId = createEntityId();
    await repo.createMany({
      items: [
        {
          _id: raceId,
          teamId,
          tmbId,
          datasetId,
          collectionId,
          q: 'race-parent-no-indexes',
          a: '',
          chunkIndex: 0,
          indexes: []
        }
      ]
    });

    let resolveT1Locked!: () => void;
    const t1Locked = new Promise<void>((resolve) => {
      resolveT1Locked = resolve;
    });
    let resolveT2Started!: () => void;
    const t2Started = new Promise<void>((resolve) => {
      resolveT2Started = resolve;
    });

    const t1 = runInTransaction(
      async (tx) => {
        const txDb = getOceanBaseExecutor<DatasetDataDatabase>({ tx });
        await txDb
          .selectFrom(DatasetDataTableName)
          .select('_id')
          .where('_id', '=', raceId)
          .forUpdate()
          .executeTakeFirstOrThrow();
        resolveT1Locked();
        await t2Started;
        await new Promise((resolve) => setTimeout(resolve, 150));
        await txDb
          .insertInto(DatasetDataIndexTableName)
          .values({
            dataset_data_id: raceId,
            seq: 0,
            team_id: teamId,
            dataset_id: datasetId,
            collection_id: collectionId,
            index_type: DatasetDataIndexTypeEnum.custom,
            vector_id: `race-vec-${raceId}`,
            index_text: 'concurrent child'
          })
          .execute();
      },
      { repos: [DatasetDataRepoToken] }
    );

    const t2 = (async () => {
      await t1Locked;
      resolveT2Started();
      return repo.deleteById({ id: raceId });
    })();

    const [, deletedCount] = await Promise.all([t1, t2]);
    expect(deletedCount).toBe(1);
    const remainingParents = await obDb
      .selectFrom(DatasetDataTableName)
      .select('_id')
      .where('_id', '=', raceId)
      .execute();
    const orphanChildren = await obDb
      .selectFrom(DatasetDataIndexTableName)
      .select('dataset_data_id')
      .where('dataset_data_id', '=', raceId)
      .execute();
    expect(remainingParents).toHaveLength(0);
    expect(orphanChildren).toHaveLength(0);
  }, 60_000);
});
