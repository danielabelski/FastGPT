import { injectRepo } from '@fastgpt/dal/db/container';
import { createMongoRuntimeDeps } from '@fastgpt/dal/db/mongo/runtime';
import { ResourcePermissionRepoToken } from '@fastgpt/dal/db/repos/resourcePermission/repo';
import { closeDbRuntime, configureDbRuntime } from '@fastgpt/dal/db/runtime';
import { createMockOceanBaseKysely } from '@fastgpt/dal/db/testing';
import * as dalTransaction from '@fastgpt/dal/db/transaction';
import type { DbTransactionRunner } from '@fastgpt/dal/db/types';
import { createEntityId } from '@fastgpt/global/common/string/entityId';
import { PerResourceTypeEnum } from '@fastgpt/global/support/permission/constant';
import { configureDalRuntime } from '@fastgpt/service/common/db/dalRuntime';
import { connectionMongo } from '@fastgpt/service/common/mongo';

import {
  ensureHybridAuthDefaultGroup,
  type HybridAuthDefaultGroupSeed
} from './hybridAuthOceanBaseFixture';

export type SeededPermissionRow = {
  _id: string;
  team_id: string;
  resource_type: string;
  resource_id: string;
  resource_id_is_null?: number;
  resource_name: string;
  collaborator_type: string;
  collaborator_id: string;
  permission: number;
};

/** 构造仅允许查询 `resource_permissions` 与鉴权只读表的 OceanBase 执行器桩（混合模式鉴权测试用）。 */
export const createReadOnlyPermissionMock = (
  rows: SeededPermissionRow[],
  defaultGroup?: HybridAuthDefaultGroupSeed
) =>
  createMockOceanBaseKysely((query) => {
    const sql = query.sql.trim().toLowerCase();
    if (!sql.startsWith('select ')) {
      throw new Error(`Unexpected OceanBase write during hybrid reject test: ${query.sql}`);
    }
    if (sql.includes('`resource_permissions`') || sql.includes('resource_permissions')) {
      return { rows };
    }
    if (
      sql.includes('`account_cancellation`') ||
      sql.includes('`team_group_members`') ||
      sql.includes('`team_org_members`')
    ) {
      return { rows: [] };
    }
    if (sql.includes('`team_member_groups`')) {
      if (!defaultGroup) {
        throw new Error(`Unexpected team_member_groups read without default group: ${query.sql}`);
      }
      return {
        rows: [
          {
            _id: defaultGroup._id,
            team_id: defaultGroup.teamId,
            name: defaultGroup.name
          }
        ]
      };
    }
    throw new Error(`Unexpected OceanBase auth query: ${query.sql}`);
  });

/** 关闭当前数据库运行时并恢复默认 MongoDB 运行态。 */
export const restoreMongoRuntime = async (): Promise<void> => {
  await closeDbRuntime();
  configureDalRuntime({ dialect: 'mongo' });
};

/** 构造团队级权限行；传入真实 `oceanBaseUrl` 时同步写入 OceanBase `resource_permissions` 表。 */
export const seedOceanBaseTeamPermissionRow = async ({
  teamId,
  tmbId,
  permission,
  oceanBaseUrl
}: {
  teamId: string;
  tmbId: string;
  permission: number;
  oceanBaseUrl?: string;
}): Promise<SeededPermissionRow> => {
  const row: SeededPermissionRow = {
    _id: createEntityId(),
    team_id: String(teamId),
    resource_type: PerResourceTypeEnum.team,
    resource_id: '',
    resource_id_is_null: 0,
    resource_name: '',
    collaborator_type: 'tmb',
    collaborator_id: String(tmbId),
    permission
  };
  if (oceanBaseUrl) {
    await closeDbRuntime();
    try {
      configureDalRuntime({
        dialect: 'oceanbase',
        mainWriteUrl: oceanBaseUrl,
        requireLegacyMongo: true
      });
      await dalTransaction.runInTransaction(
        (tx) =>
          injectRepo(ResourcePermissionRepoToken).replaceTeam({
            teamId: row.team_id,
            collaborators: [{ tmbId: row.collaborator_id, permission: row.permission }],
            tx
          }),
        { repos: [ResourcePermissionRepoToken] }
      );
    } finally {
      await restoreMongoRuntime();
    }
  }
  return row;
};

/** 在 OceanBase + `fallbackMongo` 混合运行时下执行回调，并在退出时确定恢复 Mongo 运行态。 */
export const withHybridOceanBaseMongoRuntime = async (
  fn: () => Promise<void>,
  options?: {
    oceanBaseUrl?: string;
    seededPermissionRows?: SeededPermissionRow[];
    authTeamId?: string;
    defaultGroup?: HybridAuthDefaultGroupSeed;
    transactionRunner?: DbTransactionRunner;
  }
): Promise<void> => {
  const mockDefaultGroup =
    !options?.oceanBaseUrl && !options?.defaultGroup && options?.authTeamId
      ? await ensureHybridAuthDefaultGroup(options.authTeamId)
      : options?.defaultGroup;
  await closeDbRuntime();
  try {
    if (options?.oceanBaseUrl) {
      configureDalRuntime({
        dialect: 'oceanbase',
        mainWriteUrl: options.oceanBaseUrl,
        requireLegacyMongo: true,
        ...(options.transactionRunner ? { transactionRunner: options.transactionRunner } : {})
      });
      if (options.authTeamId) {
        await ensureHybridAuthDefaultGroup(options.authTeamId);
      }
    } else {
      const readOnlyMockOb = createReadOnlyPermissionMock(
        options?.seededPermissionRows ?? [],
        mockDefaultGroup
      );
      const mongoDeps = createMongoRuntimeDeps({ getMainClient: () => connectionMongo });
      configureDbRuntime({
        dialect: 'oceanbase',
        mainWriteUrl: 'mysql://root@127.0.0.1:2881/fastgpt_hybrid_boundary',
        oceanBaseExecutorResolver: () => readOnlyMockOb.db,
        transactionRunner:
          options?.transactionRunner ??
          (async ({ execute }) => execute({ engine: 'oceanbase-hybrid' })),
        fallbackMongo: {
          mainWriteUrl: process.env.MONGODB_URI || 'mongodb://127.0.0.1:27017/fastgpt',
          mongoModelBinder: mongoDeps.mongoModelBinder,
          transactionRunner: mongoDeps.transactionRunner
        }
      });
    }
    await fn();
  } finally {
    await restoreMongoRuntime();
  }
};
