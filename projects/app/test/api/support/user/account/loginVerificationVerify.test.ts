import { beforeEach, describe, expect, it, vi } from 'vitest';
import verifyApi from '@/pages/api/support/user/account/session/login/verification/verify';
import { injectRepo } from '@fastgpt/dal/db/container';
import { DbConfigurationError } from '@fastgpt/dal/db/errors';
import { createMongoRuntimeDeps } from '@fastgpt/dal/db/mongo/runtime';
import { AccountCancellationRepoToken } from '@fastgpt/dal/db/repos/accountCancellation/repo';
import { GroupMemberRepoToken } from '@fastgpt/dal/db/repos/groupMember/repo';
import { MemberGroupRepoToken } from '@fastgpt/dal/db/repos/memberGroup/repo';
import { OrgRepoToken } from '@fastgpt/dal/db/repos/org/repo';
import { OrgMemberRepoToken } from '@fastgpt/dal/db/repos/orgMember/repo';
import { ResourcePermissionRepoToken } from '@fastgpt/dal/db/repos/resourcePermission/repo';
import { TeamRepoToken } from '@fastgpt/dal/db/repos/team/repo';
import { TeamMemberRepoToken } from '@fastgpt/dal/db/repos/teamMember/repo';
import { TeamSubscriptionRepoToken } from '@fastgpt/dal/db/repos/teamSubscription/repo';
import { UserRepoToken } from '@fastgpt/dal/db/repos/user/repo';
import { closeDbRuntime, configureDbRuntime } from '@fastgpt/dal/db/runtime';
import { createMockOceanBaseKysely } from '@fastgpt/dal/testing';
import { hashStr } from '@fastgpt/global/common/string/tools';
import { UserStatusEnum } from '@fastgpt/global/support/user/constant';
import {
  TeamMemberCollectionName,
  TeamMemberRoleEnum,
  TeamMemberStatusEnum
} from '@fastgpt/global/support/user/team/constant';
import { configureDalRuntime } from '@fastgpt/service/common/db/dalRuntime';
import { connectionMongo, Types } from '@fastgpt/service/common/mongo';
import {
  getCodeVerificationKey,
  getDataId,
  verification
} from '@fastgpt/service/support/tmpData/verification';
import { needsPasswordLoginFallbackTeam } from '@fastgpt/service/support/user/account/login/service';
import { createLoginChallenge } from '@fastgpt/service/support/user/account/login/verification/service';
import { initTeamFreePlan } from '@fastgpt/service/support/wallet/sub/utils';
import { spyOnRunInTransaction } from '@test/utils/dalTransactionSpy';
import { getTestInstanceConfig } from '@test/utils/instanceConfigSnapshot';
import { Call } from '@test/utils/request';
import { clearTmpDataCollection, getTmpDataCollection } from '@test/utils/tmpDataFixture';

const proMocks = vi.hoisted(() => ({
  get: vi.fn(async () => ({ enabled: true }))
}));

vi.mock('@fastgpt/service/common/system/constants', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@fastgpt/service/common/system/constants')>()),
  get FastGPTProUrl() {
    return 'http://127.0.0.1:3001/api';
  }
}));
vi.mock('@fastgpt/service/thirdProvider/fastgptPro/plusRequest', () => ({
  GET: proMocks.get,
  POST: vi.fn()
}));
vi.mock('@fastgpt/dal/db/container', async (importOriginal) => {
  const { createTmpDataContainerMock } = await import('@test/utils/tmpDataFixture');
  return createTmpDataContainerMock(
    await importOriginal<typeof import('@fastgpt/dal/db/container')>()
  );
});

vi.unmock(import('@fastgpt/service/common/mongo/sessionRun'));

const seed2faChallenge = async ({
  userId,
  username,
  code = '123456'
}: {
  userId: string;
  username: string;
  code?: string;
}) => {
  const challenge = await createLoginChallenge({
    userId,
    username,
    channel: 'email',
    target: username,
    language: 'zh-CN'
  });
  await verification.upsert({
    scene: 'login',
    type: 'code',
    key: getCodeVerificationKey({ account: hashStr(challenge.challenge), code }),
    data: { code, issueId: `issue-${username}` },
    ttlPreset: 'medium'
  });
  return { challenge: challenge.challenge, code };
};

const withHybridRuntime = async (
  fn: (ctx: {
    mockOb: ReturnType<typeof createMockOceanBaseKysely>;
    oceanBaseTxSpy: ReturnType<typeof vi.fn>;
    txCalls: ReturnType<typeof spyOnRunInTransaction>['calls'];
  }) => Promise<void>
) => {
  const mockOb = createMockOceanBaseKysely(() => ({ rows: [] }));
  const oceanBaseTxSpy = vi.fn(async ({ execute }) => execute(mockOb.db));
  const mongoDeps = createMongoRuntimeDeps({ getMainClient: () => connectionMongo });
  const { calls: txCalls, restore: restoreTxSpy } = spyOnRunInTransaction();
  try {
    await closeDbRuntime();
    configureDbRuntime({
      dialect: 'oceanbase',
      mainWriteUrl: 'mysql://root@127.0.0.1:2881/fastgpt_login_verify_boundary',
      oceanBaseExecutorResolver: () => mockOb.db,
      transactionRunner: oceanBaseTxSpy,
      fallbackMongo: {
        mainWriteUrl: process.env.MONGODB_URI || 'mongodb://127.0.0.1:27017/fastgpt',
        mongoModelBinder: mongoDeps.mongoModelBinder,
        transactionRunner: mongoDeps.transactionRunner
      }
    });
    await fn({ mockOb, oceanBaseTxSpy, txCalls });
  } finally {
    restoreTxSpy();
    await closeDbRuntime();
    configureDalRuntime({ dialect: 'mongo' });
  }
};

describe('login verification verify API hybrid boundary', () => {
  beforeEach(async () => {
    vi.clearAllMocks();
    proMocks.get.mockResolvedValue({ enabled: true });
    await clearTmpDataCollection();
    getTestInstanceConfig().proEnv.teamMode = 'multi';
  });

  it('fails closed before callback in hybrid mode after OB-13 repos joined login tx and succeeds in pure Mongo without fallback repos', async () => {
    const userRepo = injectRepo(UserRepoToken);
    const user = await userRepo.create({
      data: {
        username: 'verify-normal@example.com',
        password: 'testpassword',
        status: UserStatusEnum.active
      }
    });
    const team = await injectRepo(TeamRepoToken).create({
      data: { name: 'Verify Normal Team', ownerId: user._id }
    });
    await initTeamFreePlan({ teamId: String(team._id) });
    const tmb = await injectRepo(TeamMemberRepoToken).create({
      data: {
        teamId: String(team._id),
        userId: String(user._id),
        status: TeamMemberStatusEnum.active,
        role: TeamMemberRoleEnum.owner
      }
    });
    await userRepo.updateProfileById({
      id: user._id,
      data: { lastLoginTmbId: String(tmb._id) }
    });
    const body = await seed2faChallenge({ userId: String(user._id), username: user.username });

    // 预检阶段不应在事务外补写缺失的默认成员组。
    await expect(
      needsPasswordLoginFallbackTeam({ userId: String(user._id), username: user.username })
    ).resolves.toBe(false);
    await expect(
      connectionMongo.connection
        .collection('team_member_groups')
        .countDocuments({ teamId: new Types.ObjectId(team._id) })
    ).resolves.toBe(0);

    // PR OB-13 已将群组/组织/注销仓储接入 OceanBase，混合模式会在回调前 fail-closed 且不消费验证材料。
    await withHybridRuntime(async ({ mockOb, oceanBaseTxSpy, txCalls }) => {
      const res = await Call(verifyApi, { body });
      expect(res.code).toBe(500);
      expect(res.error).toBeInstanceOf(DbConfigurationError);
      expect(txCalls).toHaveLength(1);
      expect(txCalls[0]?.callbackRan).toBe(false);
      expect(txCalls[0]?.repos).toEqual(
        expect.arrayContaining([
          GroupMemberRepoToken,
          MemberGroupRepoToken,
          OrgMemberRepoToken,
          OrgRepoToken,
          ResourcePermissionRepoToken,
          AccountCancellationRepoToken
        ])
      );
      expect(txCalls[0]?.repos).not.toContain(TeamSubscriptionRepoToken);
      expect(oceanBaseTxSpy).not.toHaveBeenCalled();
      expect(mockOb.queries).toHaveLength(0);
    });

    // 切回纯 Mongo 后复用未被消费的 Challenge/验证码应正常完成二次验证，且仍不含 TeamSubscriptionRepoToken。
    const mongoTxSpy = spyOnRunInTransaction();
    try {
      const mongoRes = await Call(verifyApi, { body });
      expect(mongoRes.error).toBeUndefined();
      expect(mongoRes.code).toBe(200);
      expect(mongoTxSpy.calls).toHaveLength(1);
      expect(mongoTxSpy.calls[0]?.repos).not.toContain(TeamSubscriptionRepoToken);
    } finally {
      mongoTxSpy.restore();
    }
  });

  it('fails closed before callback in hybrid mode for orphan multi-team users on 2FA verify', async () => {
    const orphanUser = await injectRepo(UserRepoToken).create({
      data: {
        username: 'verify-orphan@example.com',
        password: 'testpassword',
        status: UserStatusEnum.active
      }
    });
    const body = await seed2faChallenge({
      userId: String(orphanUser._id),
      username: orphanUser.username
    });
    const subCountBefore = await connectionMongo.connection
      .collection('team_subscriptions')
      .countDocuments({});

    await withHybridRuntime(async ({ mockOb, oceanBaseTxSpy, txCalls }) => {
      const res = await Call(verifyApi, { body });
      expect(res.code).toBe(500);
      expect(res.error).toBeInstanceOf(DbConfigurationError);
      expect(txCalls).toHaveLength(1);
      expect(txCalls[0]?.callbackRan).toBe(false);
      expect(txCalls[0]?.repos).toEqual(
        expect.arrayContaining([
          TeamRepoToken,
          MemberGroupRepoToken,
          TeamSubscriptionRepoToken,
          OrgRepoToken
        ])
      );
      expect(oceanBaseTxSpy).not.toHaveBeenCalled();
      expect(mockOb.queries).toHaveLength(0);
    });

    await expect(
      connectionMongo.connection
        .collection('teams')
        .countDocuments({ ownerId: new Types.ObjectId(orphanUser._id) })
    ).resolves.toBe(0);
    await expect(
      connectionMongo.connection
        .collection(TeamMemberCollectionName)
        .countDocuments({ userId: new Types.ObjectId(orphanUser._id) })
    ).resolves.toBe(0);
    await expect(
      connectionMongo.connection.collection('team_subscriptions').countDocuments({})
    ).resolves.toBe(subCountBefore);
    await expect(
      getTmpDataCollection().findOne({
        dataId: getDataId({
          scene: 'login',
          type: 'loginChallenge',
          key: hashStr(body.challenge)
        })
      })
    ).resolves.not.toBeNull();
  });
});
