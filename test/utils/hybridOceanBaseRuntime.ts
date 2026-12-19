import { createMongoRuntimeDeps } from '@fastgpt/dal/db/mongo/runtime';
import { closeDbRuntime, configureDbRuntime } from '@fastgpt/dal/db/runtime';
import { createMockOceanBaseKysely } from '@fastgpt/dal/testing';
import { configureDalRuntime } from '@fastgpt/service/common/db/dalRuntime';
import { connectionMongo } from '@fastgpt/service/common/mongo';
import * as subUtils from '@fastgpt/service/support/wallet/sub/utils';
import { vi } from 'vitest';

/** 关闭当前数据库运行时并恢复为纯 MongoDB DAL 运行时。 */
export const restoreMongoDalRuntime = async () => {
  await closeDbRuntime();
  configureDalRuntime({ dialect: 'mongo' });
};

/**
 * 在混合 OceanBase + MongoDB 运行时下执行回调，并在结束时恢复套餐桩与纯 MongoDB 运行时。
 * 传入 `oceanBaseUrl` 时连接真实 OceanBase/SeekDB；省略时使用模拟执行器并隔离前置套餐读写。
 */
export const withHybridOceanBaseMongoRuntime = async ({
  oceanBaseUrl,
  fn
}: {
  oceanBaseUrl?: string;
  fn: () => Promise<void>;
}) => {
  await closeDbRuntime();
  let planStatusSpy: ReturnType<typeof vi.spyOn> | undefined;
  let standPlanSpy: ReturnType<typeof vi.spyOn> | undefined;
  try {
    if (oceanBaseUrl) {
      configureDalRuntime({
        dialect: 'oceanbase',
        mainWriteUrl: oceanBaseUrl,
        requireLegacyMongo: true
      });
    } else {
      // 无实库 URI 时隔离前置套餐读写与执行器解析，避免直连占位端口 127.0.0.1:2881 报 ECONNREFUSED。
      const mockOb = createMockOceanBaseKysely(() => ({ rows: [] }));
      const mongoDeps = createMongoRuntimeDeps({ getMainClient: () => connectionMongo });
      planStatusSpy = vi.spyOn(subUtils, 'getTeamPlanStatus').mockResolvedValue({
        standard: undefined,
        totalPoints: null,
        usedPoints: null,
        datasetMaxSize: null
      });
      standPlanSpy = vi.spyOn(subUtils, 'getTeamStandPlan').mockResolvedValue({
        standard: undefined
      });
      configureDbRuntime({
        dialect: 'oceanbase',
        mainWriteUrl: 'mysql://root@127.0.0.1:2881/fastgpt_hybrid_boundary',
        oceanBaseExecutorResolver: () => mockOb.db,
        transactionRunner: async ({ execute }) => execute({ engine: 'oceanbase-hybrid' }),
        fallbackMongo: {
          mainWriteUrl: process.env.MONGODB_URI || 'mongodb://127.0.0.1:27017/fastgpt',
          mongoModelBinder: mongoDeps.mongoModelBinder,
          transactionRunner: mongoDeps.transactionRunner
        }
      });
    }
    await fn();
  } finally {
    planStatusSpy?.mockRestore();
    standPlanSpy?.mockRestore();
    await restoreMongoDalRuntime();
  }
};
