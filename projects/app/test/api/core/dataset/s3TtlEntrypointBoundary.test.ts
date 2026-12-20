import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import appCreateHandler from '@/pages/api/core/app/create';
import appUpdateHandler from '@/pages/api/core/app/update';
import datasetCreateHandler from '@/pages/api/core/dataset/create';
import datasetUpdateHandler from '@/pages/api/core/dataset/update';
import { updateDatasetDataSystemIndexes } from '@/service/core/dataset/data/data';
import { createDatasetDataIndex } from '@/service/core/dataset/data/dataIndex';
import {
  cancelDocumentTrainingTask,
  retryDocumentTrainingWork
} from '@/service/core/dataset/training/documentActions';
import * as dalContainer from '@fastgpt/dal/db/container';
import { injectRepo } from '@fastgpt/dal/db/container';
import { DbConfigurationError } from '@fastgpt/dal/db/errors';
import { AppRepoToken } from '@fastgpt/dal/db/repos/app/repo';
import { DatasetRepoToken } from '@fastgpt/dal/db/repos/dataset/repo';
import { DatasetCollectionRepoToken } from '@fastgpt/dal/db/repos/datasetCollection/repo';
import { DatasetDataRepoToken } from '@fastgpt/dal/db/repos/datasetData/repo';
import { ResourcePermissionRepoToken } from '@fastgpt/dal/db/repos/resourcePermission/repo';
import { S3TtlRepoToken } from '@fastgpt/dal/db/repos/s3Ttl/repo';
import { createEntityId } from '@fastgpt/global/common/string/entityId';
import { ModelTypeEnum } from '@fastgpt/global/core/ai/constants';
import { EmbeddingModelDataSchema } from '@fastgpt/global/core/ai/model/schema';
import { AppTypeEnum } from '@fastgpt/global/core/app/constants';
import { DatasetCollectionTypeEnum, DatasetTypeEnum } from '@fastgpt/global/core/dataset/constants';
import {
  DatasetDataIndexStageEnum,
  DatasetDataIndexTypeEnum
} from '@fastgpt/global/core/dataset/data/constants';
import {
  TeamAppCreatePermissionVal,
  TeamDatasetCreatePermissionVal
} from '@fastgpt/global/support/permission/user/constant';
import { connectionMongo, Types } from '@fastgpt/service/common/mongo';
import { configureDalRuntime } from '@fastgpt/service/common/db/dalRuntime';
import { getS3AvatarSource } from '@fastgpt/service/common/s3/sources/avatar';
import * as vectorController from '@fastgpt/service/common/vectorDB/controller';
import { buildDatasetCollectionNameSortKey } from '@fastgpt/service/core/dataset/collection/sortKey';
import * as inlineImageEntity from '@fastgpt/service/core/dataset/data/inlineImages/entity';
import { getFakeUsers } from '@test/datas/users';
import { countAppDocs, findAppById } from '@test/utils/appFixture';
import { spyOnRunInTransaction } from '@test/utils/dalTransactionSpy';
import {
  createHybridOceanBaseRuntime,
  defaultHybridMockOceanBaseResponder,
  type HybridOceanBaseContext,
  type MockOceanBaseResponder
} from '@test/utils/hybridOceanBaseRuntime';
import { findDatasetDataDocById, insertDatasetDataDocs } from '@test/utils/datasetDataFixture';
import {
  ensureHybridAuthDefaultGroup,
  HYBRID_AUTH_OCEANBASE_TABLES,
  selectCoreOceanBaseDdls
} from '#fastgpt/app/test/utils/hybridAuthOceanBaseFixture';
import { Call } from '@test/utils/request';
import { insertResourcePermissionDoc } from '@test/utils/resourcePermissionFixture';

vi.mock('@fastgpt/service/common/string/tiktoken', () => ({
  countPromptTokens: vi.fn().mockResolvedValue(10)
}));

const s3TtlHybridTables = [
  's3_ttls',
  'datasets',
  'dataset_ancestors',
  'dataset_collections',
  'dataset_collection_tag_values',
  ...HYBRID_AUTH_OCEANBASE_TABLES
] as const;
const s3TtlHybridDdls = selectCoreOceanBaseDdls(s3TtlHybridTables);
const hybridRuntime = createHybridOceanBaseRuntime({
  tables: s3TtlHybridTables,
  ddls: s3TtlHybridDdls
});
const withHybridOceanBaseMongoRuntime = async (
  fn: (ctx: HybridOceanBaseContext) => Promise<void>,
  options?: { authTeamId?: string; mockResponder?: MockOceanBaseResponder }
) => {
  const authTeamId = options?.authTeamId;
  const mockDefaultGroup =
    !hybridRuntime.isRealOceanBase() && authTeamId
      ? await ensureHybridAuthDefaultGroup(authTeamId)
      : undefined;
  const fallbackResponder = options?.mockResponder ?? defaultHybridMockOceanBaseResponder;
  await hybridRuntime.withHybridRuntime(
    async (ctx) => {
      if (ctx.isRealOceanBase && authTeamId) {
        await ensureHybridAuthDefaultGroup(authTeamId);
      }
      await fn(ctx);
    },
    (query) => {
      if (
        mockDefaultGroup &&
        query.sql.trimStart().toLowerCase().startsWith('select') &&
        query.sql.includes('`team_member_groups`')
      ) {
        return {
          rows: [
            {
              _id: mockDefaultGroup._id,
              team_id: mockDefaultGroup.teamId,
              name: mockDefaultGroup.name
            }
          ]
        };
      }
      return fallbackResponder(query);
    }
  );
};

describe('symmetric app/dataset/training S3-TTL transaction boundary', () => {
  beforeAll(() => hybridRuntime.setup(), 60_000);

  afterEach(async () => {
    vi.restoreAllMocks();
    await hybridRuntime.ensureMongoRuntime();
  });

  afterAll(() => hybridRuntime.teardown(), 60_000);

  it('dataset/create omits S3TtlRepoToken on non-S3 avatars and dataset/update statically declares Dataset/Collection/Permission/S3Ttl repos', async () => {
    const {
      members: [owner]
    } = await getFakeUsers(1);
    await insertResourcePermissionDoc({
      resourceType: 'team',
      teamId: owner.teamId,
      resourceId: null,
      tmbId: owner.tmbId,
      permission: TeamDatasetCreatePermissionVal
    });

    const { calls: txCalls } = spyOnRunInTransaction();

    const managedAvatarKey = `avatar/${owner.teamId}/ds-icon.png`;
    const managedAvatarUrl = `/api/system/img/${managedAvatarKey}`;

    const seedMongoRes = await Call(datasetCreateHandler, {
      auth: owner,
      body: {
        name: 'static-dataset',
        type: DatasetTypeEnum.dataset,
        avatar: '/icon/logo.svg',
        intro: ''
      }
    });
    expect(seedMongoRes.code).toBe(200);
    const createdDatasetId = String(seedMongoRes.data);

    await withHybridOceanBaseMongoRuntime(
      async (ctx) => {
        const staticStart = txCalls.length;
        const staticFail = await Call(datasetCreateHandler, {
          auth: owner,
          body: {
            name: 'static-dataset-hybrid',
            type: DatasetTypeEnum.dataset,
            avatar: '/icon/logo.svg',
            intro: ''
          }
        });
        expect(staticFail.code).toBe(500);
        const staticTx = txCalls.slice(staticStart).find((c) => c.repos.includes(DatasetRepoToken));
        expect(staticTx).toBeDefined();
        expect(staticTx!.callbackRan).toBe(false);
        expect(staticTx!.error).toBeInstanceOf(DbConfigurationError);
        expect(staticTx!.repos).not.toContain(S3TtlRepoToken);

        const failCallIndex = txCalls.length;
        const s3CreateFail = await Call(datasetCreateHandler, {
          auth: owner,
          body: {
            name: 's3-avatar-dataset',
            type: DatasetTypeEnum.dataset,
            avatar: managedAvatarUrl,
            intro: ''
          }
        });
        expect(s3CreateFail.code).toBe(500);
        const s3CreateTx = txCalls
          .slice(failCallIndex)
          .find((c) => c.repos.includes(S3TtlRepoToken));
        expect(s3CreateTx).toBeDefined();
        expect(s3CreateTx!.callbackRan).toBe(false);
        expect(s3CreateTx!.error).toBeInstanceOf(DbConfigurationError);
        expect(
          await connectionMongo.connection
            .collection('datasets')
            .countDocuments({ teamId: new Types.ObjectId(owner.teamId) })
        ).toBe(1);

        // 在 OceanBase 侧准备同 ID 知识库种子，确保鉴权通过并真正触发混合事务方言守卫。
        if (ctx.isRealOceanBase) {
          await injectRepo(DatasetRepoToken).create({
            data: {
              _id: createdDatasetId,
              teamId: String(owner.teamId),
              tmbId: String(owner.tmbId),
              name: 'static-dataset',
              type: DatasetTypeEnum.dataset,
              avatar: '/icon/logo.svg',
              intro: ''
            }
          });
        }

        const updateWriteStart = ctx.mockQueries.length;
        const updateFailCallIndex = txCalls.length;
        const updateFail = await Call(datasetUpdateHandler, {
          auth: owner,
          body: { id: createdDatasetId, name: 'should-not-write' }
        });
        expect(updateFail.code).toBe(500);
        const updateTx = txCalls.slice(updateFailCallIndex);
        expect(updateTx).toHaveLength(1);
        expect(updateTx[0]!.repos).toEqual([
          DatasetRepoToken,
          DatasetCollectionRepoToken,
          ResourcePermissionRepoToken,
          S3TtlRepoToken
        ]);
        expect(updateTx[0]!.callbackRan).toBe(false);
        expect(updateTx[0]!.error).toBeInstanceOf(DbConfigurationError);
        if (ctx.isRealOceanBase) {
          expect(
            (await injectRepo(DatasetRepoToken).findById({ id: createdDatasetId }))?.name
          ).toBe('static-dataset');
        } else {
          expect(
            ctx.mockQueries
              .slice(updateWriteStart)
              .filter((q) => !q.sql.trimStart().toLowerCase().startsWith('select'))
          ).toHaveLength(0);
        }
        expect(
          (
            await connectionMongo.connection
              .collection('datasets')
              .findOne({ _id: new Types.ObjectId(createdDatasetId) })
          )?.name
        ).toBe('static-dataset');
      },
      {
        authTeamId: String(owner.teamId),
        mockResponder: (query) => {
          const sqlLower = query.sql.trimStart().toLowerCase();
          if (
            sqlLower.startsWith('select') &&
            query.sql.includes('`datasets`') &&
            !query.sql.includes('count(')
          ) {
            return {
              rows: [
                {
                  _id: createdDatasetId,
                  parent_id: null,
                  ancestor_ids_json: null,
                  user_id: null,
                  team_id: String(owner.teamId),
                  tmb_id: String(owner.tmbId),
                  type: DatasetTypeEnum.dataset,
                  avatar: '/icon/logo.svg',
                  name: 'static-dataset',
                  intro: '',
                  create_time: new Date(),
                  update_time: new Date(),
                  vector_model: null,
                  vector_model_id: null,
                  agent_model: null,
                  agent_model_id: null,
                  vlm_model: null,
                  vlm_model_id: null,
                  website_config_json: null,
                  website_rebuild_pending: null,
                  chunk_settings_json: null,
                  sangfor_file_parse_config_json: null,
                  inherit_permission: 1,
                  collection_permission_enabled: 0,
                  vector_data_json: null,
                  api_dataset_server_json: null,
                  delete_time: null,
                  auto_sync: null,
                  sync_all: 0,
                  external_read_url: null,
                  default_permission: null,
                  api_server_json: null,
                  feishu_server_json: null,
                  yuque_server_json: null,
                  dingtalk_server_json: null
                }
              ]
            };
          }
          return defaultHybridMockOceanBaseResponder(query);
        }
      }
    );

    const baseAvatarSource = getS3AvatarSource();
    const avatarSourceMock = vi.mocked(getS3AvatarSource);
    const origAvatarSourceImpl = avatarSourceMock.getMockImplementation();
    const refreshAvatarSpy = vi
      .spyOn(baseAvatarSource, 'refreshAvatar')
      .mockResolvedValue(undefined);
    avatarSourceMock.mockImplementation(() => baseAvatarSource);
    try {
      const mongoUpdateOk = await Call(datasetUpdateHandler, {
        auth: owner,
        body: { id: createdDatasetId, avatar: managedAvatarUrl }
      });
      expect(mongoUpdateOk.code).toBe(200);
      expect((await injectRepo(DatasetRepoToken).findById({ id: createdDatasetId }))?.avatar).toBe(
        managedAvatarUrl
      );
      expect(refreshAvatarSpy).toHaveBeenCalledWith(
        managedAvatarUrl,
        '/icon/logo.svg',
        expect.anything()
      );
    } finally {
      refreshAvatarSpy.mockRestore();
      if (origAvatarSourceImpl) {
        avatarSourceMock.mockImplementation(origAvatarSourceImpl);
      }
    }
  });

  it('app/create separates static/S3 avatars and app/update statically declares AppRepoToken and S3TtlRepoToken', async () => {
    const {
      members: [owner]
    } = await getFakeUsers(1);
    await insertResourcePermissionDoc({
      resourceType: 'team',
      teamId: owner.teamId,
      resourceId: null,
      tmbId: owner.tmbId,
      permission: TeamAppCreatePermissionVal
    });

    const { calls: txCalls } = spyOnRunInTransaction();

    const managedAvatarKey = `avatar/${owner.teamId}/app-icon.png`;
    const managedAvatarUrl = `/api/system/img/${managedAvatarKey}`;
    let createdAppId = '';

    await withHybridOceanBaseMongoRuntime(
      async () => {
        const staticOk = await Call(appCreateHandler, {
          auth: owner,
          body: {
            name: 'hybrid-static-app',
            type: AppTypeEnum.simple,
            avatar: '/icon/logo.svg',
            nodes: []
          }
        });
        expect(staticOk.code).toBe(200);
        createdAppId = String(staticOk.data);
        expect(txCalls.at(-1)?.repos).not.toContain(S3TtlRepoToken);

        const failCallIndex = txCalls.length;
        const s3CreateFail = await Call(appCreateHandler, {
          auth: owner,
          body: {
            name: 'hybrid-s3-app',
            type: AppTypeEnum.simple,
            avatar: managedAvatarUrl,
            nodes: []
          }
        });
        expect(s3CreateFail.code).toBe(500);
        const s3CreateTx = txCalls
          .slice(failCallIndex)
          .find((c) => c.repos.includes(S3TtlRepoToken));
        expect(s3CreateTx).toBeDefined();
        expect(s3CreateTx!.callbackRan).toBe(false);
        expect(await countAppDocs({ name: 'hybrid-s3-app' })).toBe(0);

        const updateFailCallIndex = txCalls.length;
        const updateFail = await Call(appUpdateHandler, {
          auth: owner,
          query: { appId: createdAppId },
          body: { name: 'should-not-write', avatar: '' }
        });
        expect(updateFail.code).toBe(500);
        const updateTx = txCalls.slice(updateFailCallIndex);
        expect(updateTx).toHaveLength(1);
        expect(updateTx[0]?.repos).toEqual([AppRepoToken, S3TtlRepoToken]);
        expect(updateTx[0]?.callbackRan).toBe(false);
        expect((await findAppById(createdAppId))?.name).toBe('hybrid-static-app');
      },
      { authTeamId: String(owner.teamId) }
    );

    const baseAvatarSource = getS3AvatarSource();
    const avatarSourceMock = vi.mocked(getS3AvatarSource);
    const origAvatarSourceImpl = avatarSourceMock.getMockImplementation();
    const refreshAvatarSpy = vi
      .spyOn(baseAvatarSource, 'refreshAvatar')
      .mockResolvedValue(undefined);
    avatarSourceMock.mockImplementation(() => baseAvatarSource);
    try {
      const mongoOk = await Call(appUpdateHandler, {
        auth: owner,
        query: { appId: createdAppId },
        body: { avatar: managedAvatarUrl }
      });
      expect(mongoOk.code).toBe(200);
      expect((await findAppById(createdAppId))?.avatar).toBe(managedAvatarUrl);
      expect(refreshAvatarSpy).toHaveBeenCalledWith(
        managedAvatarUrl,
        '/icon/logo.svg',
        expect.anything()
      );
    } finally {
      refreshAvatarSpy.mockRestore();
      if (origAvatarSourceImpl) {
        avatarSourceMock.mockImplementation(origAvatarSourceImpl);
      }
    }
  });

  it('retryDocumentTrainingWork and cancelDocumentTrainingTask statically declare S3TtlRepoToken and fail closed in hybrid mode', async () => {
    const {
      members: [owner]
    } = await getFakeUsers(1);
    const teamId = String(owner.teamId);
    const tmbId = String(owner.tmbId);
    const dataset = await injectRepo(DatasetRepoToken).create({
      data: { teamId, tmbId, name: 'doc-actions-boundary' }
    });
    const datasetId = String(dataset._id);
    const chunkImagePrefixId = createEntityId();
    const rawTextS3Key = `dataset/${datasetId}/parse-raw.txt`;

    const [collectionNoRaw, collectionWithRaw] = await injectRepo(
      DatasetCollectionRepoToken
    ).createMany({
      items: [
        {
          teamId,
          tmbId,
          datasetId,
          name: 'retry-and-cancel-no-raw',
          nameSortKey: buildDatasetCollectionNameSortKey('retry-and-cancel-no-raw'),
          type: DatasetCollectionTypeEnum.file,
          chunkImagePrefixId,
          training: {
            status: 'active',
            usageId: createEntityId(),
            revision: 1,
            parse: { status: 'active' }
          }
        },
        {
          teamId,
          tmbId,
          datasetId,
          name: 'cancel-with-raw',
          nameSortKey: buildDatasetCollectionNameSortKey('cancel-with-raw'),
          type: DatasetCollectionTypeEnum.link,
          training: {
            status: 'active',
            usageId: createEntityId(),
            revision: 1,
            parse: { status: 'active', rawTextS3Key }
          }
        }
      ]
    });

    const colIdNoRaw = String(collectionNoRaw._id);
    const colIdWithRaw = String(collectionWithRaw._id);
    const [failedData] = await insertDatasetDataDocs([
      {
        teamId,
        tmbId,
        datasetId,
        collectionId: colIdNoRaw,
        q: 'failed text',
        chunkIndex: 0,
        indexes: [],
        indexStatus: DatasetDataIndexStageEnum.index,
        indexError: true,
        indexErrorMsg: 'boom'
      }
    ]);
    const taskId = String(failedData._id);

    const { calls: txCalls } = spyOnRunInTransaction();

    await withHybridOceanBaseMongoRuntime(async () => {
      const retryStart = txCalls.length;
      await expect(
        retryDocumentTrainingWork({
          scope: { teamId, datasetId, collectionId: colIdNoRaw },
          taskId,
          edit: { q: 'updated plain text' }
        })
      ).rejects.toThrow(DbConfigurationError);
      expect(txCalls.slice(retryStart)).toHaveLength(1);
      expect(txCalls.at(-1)?.callbackRan).toBe(false);
      expect(txCalls.at(-1)?.repos).toContain(S3TtlRepoToken);
      expect((await findDatasetDataDocById(taskId))?.q).toBe('failed text');

      const cancelNoRawStart = txCalls.length;
      await expect(
        cancelDocumentTrainingTask({
          scope: { teamId, datasetId, collectionId: colIdNoRaw },
          taskId: colIdNoRaw
        })
      ).rejects.toThrow(DbConfigurationError);
      expect(txCalls.slice(cancelNoRawStart)).toHaveLength(1);
      expect(txCalls.at(-1)?.callbackRan).toBe(false);
      expect(txCalls.at(-1)?.repos).toContain(S3TtlRepoToken);

      const cancelWithRawStart = txCalls.length;
      await expect(
        cancelDocumentTrainingTask({
          scope: { teamId, datasetId, collectionId: colIdWithRaw },
          taskId: colIdWithRaw
        })
      ).rejects.toThrow(DbConfigurationError);
      expect(txCalls.slice(cancelWithRawStart)).toHaveLength(1);
      expect(txCalls.at(-1)?.callbackRan).toBe(false);
      expect(txCalls.at(-1)?.repos).toContain(S3TtlRepoToken);
    });

    const mongoCancelled = await cancelDocumentTrainingTask({
      scope: { teamId, datasetId, collectionId: colIdWithRaw },
      taskId: colIdWithRaw
    });
    expect(mongoCancelled).toBe(true);
    expect(
      await injectRepo(DatasetCollectionRepoToken).findTrainingAdmissionById({
        id: colIdWithRaw,
        teamId,
        datasetId
      })
    ).toBeTruthy();
  });

  it('writeDatasetDataIndex and updateDatasetDataSystemIndexes enforce conditional S3TtlRepoToken and concurrent image guard', async () => {
    const {
      members: [owner]
    } = await getFakeUsers(1);
    const teamId = String(owner.teamId);
    const tmbId = String(owner.tmbId);
    const dataset = await injectRepo(DatasetRepoToken).create({
      data: { teamId, tmbId, name: 'data-index-boundary' }
    });
    const datasetId = String(dataset._id);
    const chunkImagePrefixId = createEntityId();
    const chunkImageKey = `dataset/${datasetId}/chunk-images/${chunkImagePrefixId}/file/${'c'.repeat(32)}.png`;

    const [collection] = await injectRepo(DatasetCollectionRepoToken).createMany({
      items: [
        {
          teamId,
          tmbId,
          datasetId,
          name: 'data-index-collection',
          nameSortKey: buildDatasetCollectionNameSortKey('data-index-collection'),
          type: DatasetCollectionTypeEnum.virtual,
          chunkImagePrefixId
        }
      ]
    });
    const collectionId = String(collection._id);

    const [chunkDoc] = await insertDatasetDataDocs([
      {
        teamId,
        tmbId,
        datasetId,
        collectionId,
        q: 'plain initial q',
        a: '',
        chunkIndex: 0,
        indexes: [
          {
            type: DatasetDataIndexTypeEnum.default,
            dataId: 'sys-vec-1',
            text: 'plain initial q'
          }
        ],
        updateTime: new Date('2026-01-01T00:00:00.000Z')
      }
    ]);
    const dataId = String(chunkDoc._id);

    const embeddingModel = EmbeddingModelDataSchema.parse({
      modelId: '68ad85a7463006c963799a05',
      type: ModelTypeEnum.embedding,
      provider: 'openai',
      model: 'text-embedding-3-small',
      name: 'text-embedding-3-small',
      isActive: true,
      config: { defaultToken: 512, maxToken: 512, weight: 100 }
    });

    vi.spyOn(vectorController, 'insertDatasetDataVector').mockImplementation(
      async ({ beforeInsert, inputs }) => {
        await beforeInsert?.();
        return {
          tokens: 10,
          insertIds: inputs.map((_, i) => `mock-vec-${createEntityId()}-${i}`)
        };
      }
    );

    const { calls: txCalls } = spyOnRunInTransaction();

    const baseDataItem = {
      id: dataId,
      teamId,
      tmbId,
      datasetId,
      collectionId,
      sourceName: 'data-index-collection',
      isOwner: true,
      q: 'plain initial q',
      a: '',
      chunkIndex: 0,
      updateTime: chunkDoc.updateTime,
      indexes: [
        {
          type: DatasetDataIndexTypeEnum.default,
          dataId: 'sys-vec-1',
          text: 'plain initial q'
        }
      ],
      rebuilding: false
    };

    await withHybridOceanBaseMongoRuntime(async () => {
      // 1. 纯文本自定义索引省略 S3TtlRepoToken，因混合 OB-capable DatasetCollectionRepoToken 与 Mongo-only Data/VectorTask 而在回调前 fail-closed。
      await expect(
        createDatasetDataIndex({
          data: baseDataItem,
          type: DatasetDataIndexTypeEnum.custom,
          text: 'plain custom index',
          model: embeddingModel
        })
      ).rejects.toThrow(DbConfigurationError);
      expect(txCalls.at(-1)?.callbackRan).toBe(false);
      expect(txCalls.at(-1)?.repos).not.toContain(S3TtlRepoToken);
      const afterPlainDoc = await findDatasetDataDocById(dataId);
      expect(afterPlainDoc?.indexes.some((item) => item.text === 'plain custom index')).toBe(false);

      // 2. 含 chunk image 的自定义索引必须声明 S3TtlRepoToken 并在混合模式回调前 fail-closed 拒绝。
      const customImgStart = txCalls.length;
      await expect(
        createDatasetDataIndex({
          data: {
            ...baseDataItem,
            updateTime: afterPlainDoc?.updateTime ?? baseDataItem.updateTime,
            indexes: afterPlainDoc?.indexes ?? baseDataItem.indexes
          },
          type: DatasetDataIndexTypeEnum.custom,
          text: `custom img ![img](${chunkImageKey})`,
          model: embeddingModel
        })
      ).rejects.toThrow(DbConfigurationError);
      expect(txCalls.slice(customImgStart)).toHaveLength(1);
      expect(txCalls.at(-1)?.callbackRan).toBe(false);
      expect(txCalls.at(-1)?.repos).toContain(S3TtlRepoToken);
    });

    // 3. 纯 Mongo 模式下验证 updateSystemIndexes 合并窗口内并发前插自定义图片索引仍会触发重试保护（不进入 S3Ttl 事务）。
    {
      const origInjectRepo = dalContainer.injectRepo;
      const persistSpy = vi.spyOn(inlineImageEntity, 'persistChunkImageReferences');
      const updateSysSpy = vi.fn();
      let injectedConcurrentAddition = false;
      const injectDataRepoSpy = vi.spyOn(dalContainer, 'injectRepo').mockImplementation(((
        token: typeof DatasetDataRepoToken
      ) => {
        const repo = origInjectRepo(token);
        if (token !== DatasetDataRepoToken) return repo;
        return new Proxy(repo, {
          get(target, prop, receiver) {
            if (prop === 'updateSystemIndexesAndContent') {
              return (...args: Parameters<typeof target.updateSystemIndexesAndContent>) => {
                updateSysSpy(...args);
                return target.updateSystemIndexesAndContent(...args);
              };
            }
            if (prop === 'findEditSnapshotById') {
              return async (args: Parameters<typeof target.findEditSnapshotById>[0]) => {
                const snapshot = await target.findEditSnapshotById(args);
                if (!args.tx && !injectedConcurrentAddition) {
                  injectedConcurrentAddition = true;
                  await target.prependCustomIndex({
                    id: dataId,
                    newIndex: {
                      type: DatasetDataIndexTypeEnum.custom,
                      dataId: 'concurrent-chunk-img-vec',
                      text: `concurrent ![img](${chunkImageKey})`
                    },
                    expectedUpdateTime: snapshot?.updateTime ?? null,
                    updateTime: new Date('2026-01-01T00:01:00.000Z')
                  });
                }
                return snapshot;
              };
            }
            return Reflect.get(target, prop, receiver);
          }
        });
      }) as typeof dalContainer.injectRepo);

      await expect(
        updateDatasetDataSystemIndexes({
          dataId,
          q: 'updated plain q',
          a: '',
          model: embeddingModel
        })
      ).rejects.toThrow('数据已变化，请重试索引更新');
      expect(txCalls.at(-1)?.repos).not.toContain(S3TtlRepoToken);
      expect(updateSysSpy).not.toHaveBeenCalled();
      expect(persistSpy).not.toHaveBeenCalled();
      expect((await findDatasetDataDocById(dataId))?.q).toBe('plain initial q');

      persistSpy.mockRestore();
      injectDataRepoSpy.mockRestore();
    }

    // 4. 纯 Mongo 模式下，含 chunk image 的自定义索引可正常写入（ensure registerVectorWrite covered cleanly）。
    const latestDoc = await findDatasetDataDocById(dataId);
    const mongoIndexRes = await createDatasetDataIndex({
      data: {
        ...baseDataItem,
        updateTime: latestDoc?.updateTime ?? baseDataItem.updateTime,
        indexes: latestDoc?.indexes ?? baseDataItem.indexes
      },
      type: DatasetDataIndexTypeEnum.custom,
      text: `custom img ![img](${chunkImageKey})`,
      model: embeddingModel
    });
    expect(mongoIndexRes.index.text).toBe(`custom img ![img](${chunkImageKey})`);
    expect(
      (await findDatasetDataDocById(dataId))?.indexes.some((item) =>
        item.text.includes(chunkImageKey)
      )
    ).toBe(true);
  });
});
