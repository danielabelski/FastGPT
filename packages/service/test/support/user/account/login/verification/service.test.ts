import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { injectRepo } from '@fastgpt/dal/db/container';
import { DbConfigurationError } from '@fastgpt/dal/db/errors';
import { createMongoRuntimeDeps } from '@fastgpt/dal/db/mongo/runtime';
import { TeamMemberRepoToken } from '@fastgpt/dal/db/repos/teamMember/repo';
import { TeamRepoToken } from '@fastgpt/dal/db/repos/team/repo';
import { TeamSubscriptionRepoToken } from '@fastgpt/dal/db/repos/teamSubscription/repo';
import { UserRepoToken } from '@fastgpt/dal/db/repos/user/repo';
import { closeDbRuntime, configureDbRuntime } from '@fastgpt/dal/db/runtime';
import { createMockOceanBaseKysely, getMongoServerTime } from '@fastgpt/dal/testing';
import { configureDalRuntime } from '@fastgpt/service/common/db/dalRuntime';
import { hashStr } from '@fastgpt/global/common/string/tools';
import { UserStatusEnum } from '@fastgpt/global/support/user/constant';
import {
  TeamMemberRoleEnum,
  TeamMemberStatusEnum
} from '@fastgpt/global/support/user/team/constant';
import { connectionMongo } from '@fastgpt/service/common/mongo';
import { clearTmpDataCollection, getTmpDataCollection } from '@test/utils/tmpDataFixture';
import { spyOnRunInTransaction } from '@test/utils/dalTransactionSpy';
import { getTestInstanceConfig } from '@test/utils/instanceConfigSnapshot';
import { SystemConfigsTypeEnum } from '@fastgpt/global/common/system/config/constants';
import {
  getCodeVerificationKey,
  getDataId,
  verification
} from '@fastgpt/service/support/tmpData/verification';
import { PasswordLoginFallbackTeamRequiredError } from '@fastgpt/service/support/user/account/login/service';
import {
  consumeLoginVerification,
  createLoginChallenge,
  createLoginVerificationCaptcha,
  resolveLoginVerification,
  sendLoginVerificationCode,
  isLoginContactUsername,
  isLoginVerificationEnabled
} from '@fastgpt/service/support/user/account/login/verification/service';

const mocks = vi.hoisted(() => ({
  withUserLock: vi.fn(async (_userId: string, handler: () => Promise<unknown>) => handler()),
  assertCodeVerificationConsumeRateLimit: vi.fn(async () => undefined),
  getProConfig: vi.fn(),
  postToPro: vi.fn(),
  proUrl: 'http://127.0.0.1:3001/api'
}));

vi.mock('@fastgpt/service/common/system/constants', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@fastgpt/service/common/system/constants')>()),
  get FastGPTProUrl() {
    return mocks.proUrl;
  }
}));
vi.mock('@fastgpt/service/thirdProvider/fastgptPro/plusRequest', () => ({
  GET: mocks.getProConfig,
  POST: mocks.postToPro
}));
vi.mock('@fastgpt/service/support/user/lock', () => ({
  withUserLock: mocks.withUserLock
}));
vi.mock('@fastgpt/service/common/rateLimit/interface/accountVerification', () => ({
  assertCodeVerificationConsumeRateLimit: mocks.assertCodeVerificationConsumeRateLimit
}));

/** 旧库值只用于验证已退役的开关不能覆盖 Pro 当前配置。 */
const setLegacyLogin2faEnabled = async (enabled?: boolean) => {
  const legacyCollection = connectionMongo.connection.collection('systemconfigs');
  await legacyCollection.deleteMany({ type: SystemConfigsTypeEnum.fastgpt });
  if (enabled === undefined) return;

  await legacyCollection.insertOne({
    type: SystemConfigsTypeEnum.fastgpt,
    value: { feConfigs: { login2faEnabled: enabled } },
    createTime: new Date()
  });
};

describe('login verification service', () => {
  beforeEach(async () => {
    vi.clearAllMocks();
    mocks.proUrl = 'http://127.0.0.1:3001/api';
    mocks.getProConfig.mockReset().mockResolvedValue({ enabled: true });
    mocks.postToPro.mockReset();
    await setLegacyLogin2faEnabled(false);
    await clearTmpDataCollection();
  });

  afterEach(async () => {
    vi.useRealTimers();
    await setLegacyLogin2faEnabled();
  });

  it('uses the current Pro flag even when the legacy DB flag says the opposite', async () => {
    await expect(isLoginVerificationEnabled()).resolves.toBe(true);
    await setLegacyLogin2faEnabled(true);
    mocks.getProConfig.mockResolvedValue({ enabled: false });

    await expect(isLoginVerificationEnabled()).resolves.toBe(false);
    expect(mocks.getProConfig).toHaveBeenCalledWith({
      url: '/support/user/account/session/login/verification/config'
    });
  });

  it('keeps community edition disabled without making a Pro request', async () => {
    mocks.proUrl = '';
    await setLegacyLogin2faEnabled(true);

    await expect(isLoginVerificationEnabled()).resolves.toBe(false);
    expect(mocks.getProConfig).not.toHaveBeenCalled();
  });

  it('fails closed when Pro is unreachable or returns an invalid flag', async () => {
    const internalError = Object.assign(new Error('Pro unavailable'), {
      config: { headers: { 'x-fastgpt-pro-token': 'synthetic-private-pro-token' } }
    });
    mocks.getProConfig.mockRejectedValueOnce(internalError);
    const error = await isLoginVerificationEnabled().catch((error: unknown) => error);
    expect(error).toBeInstanceOf(Error);
    expect(error).toHaveProperty('message', 'Login verification configuration is unavailable');
    expect(error).not.toBe(internalError);
    expect(error).not.toHaveProperty('config');
    expect(error).not.toHaveProperty('cause');

    mocks.getProConfig.mockResolvedValueOnce({ enabled: 'true' });
    await expect(isLoginVerificationEnabled()).rejects.toThrow(
      'Login verification configuration is unavailable'
    );
  });

  it('recognizes only email and phone login identifiers', () => {
    expect(isLoginContactUsername('user@example.com')).toBe(true);
    expect(isLoginContactUsername('13800138000')).toBe(true);
    expect(isLoginContactUsername('root')).toBe(false);
  });

  it('stores only the Challenge digest and returns the plaintext once', async () => {
    const result = await createLoginChallenge({
      userId: 'user-id',
      username: 'user@example.com',
      channel: 'email',
      target: 'user@example.com',
      language: 'zh-CN'
    });
    const challengeHash = hashStr(result.challenge);
    const record = await getTmpDataCollection().findOne({
      dataId: getDataId({ scene: 'login', type: 'loginChallenge', key: challengeHash })
    });

    expect(result).toMatchObject({
      status: 'verificationRequired',
      method: 'code',
      channel: 'email',
      maskedTarget: 'us***@example.com'
    });
    expect(result.challenge).toHaveLength(43);
    expect(record).toMatchObject({
      data: {
        userId: 'user-id',
        username: 'user@example.com',
        target: 'user@example.com'
      }
    });
    expect(record?.data).not.toHaveProperty('challenge');
  });

  it('aligns returned challenge expiredAt with MongoDB server-clock persisted expireAt under skewed app clock', async () => {
    const serverNow = await getMongoServerTime(connectionMongo);
    vi.useFakeTimers({ toFake: ['Date'] });
    vi.setSystemTime(serverNow.getTime() - 40_000);

    const result = await createLoginChallenge({
      userId: 'user-id',
      username: 'skew@example.com',
      channel: 'email',
      target: 'skew@example.com',
      language: 'zh-CN'
    });
    const record = await getTmpDataCollection().findOne({
      dataId: getDataId({ scene: 'login', type: 'loginChallenge', key: hashStr(result.challenge) })
    });

    expect(result.expiredAt).toBe(record!.expireAt.toISOString());
    expect(record!.expireAt.getTime()).toBeGreaterThanOrEqual(serverNow.getTime() + 120_000);
  });

  it('consumes the Challenge and matching code together', async () => {
    const challenge = await createLoginChallenge({
      userId: 'user-id',
      username: 'user@example.com',
      channel: 'email',
      target: 'user@example.com',
      language: 'zh-CN'
    });
    const code = '123456';
    const challengeHash = hashStr(challenge.challenge);
    await verification.upsert({
      scene: 'login',
      type: 'code',
      key: getCodeVerificationKey({ account: challengeHash, code }),
      data: { code, issueId: 'issue-id' },
      ttlPreset: 'medium'
    });

    const handler = vi.fn(async ({ challenge: material }: { challenge: { userId: string } }) => {
      expect(material.userId).toBe('user-id');
      return { loggedIn: true };
    });

    await expect(
      consumeLoginVerification({ challenge: challenge.challenge, code }, handler)
    ).resolves.toEqual({ loggedIn: true });
    expect(handler).toHaveBeenCalledTimes(1);
    expect(mocks.withUserLock).toHaveBeenCalledWith('user-id', expect.any(Function));
    expect(mocks.assertCodeVerificationConsumeRateLimit).toHaveBeenCalledWith({
      account: 'user@example.com',
      scene: 'login'
    });
    await expect(getTmpDataCollection().countDocuments({})).resolves.toBe(0);
  });

  it('does not consume the Challenge when the code is wrong', async () => {
    const challenge = await createLoginChallenge({
      userId: 'user-id',
      username: 'user@example.com',
      channel: 'email',
      target: 'user@example.com',
      language: 'zh-CN'
    });
    const validCode = '123456';
    const challengeHash = hashStr(challenge.challenge);
    await verification.upsert({
      scene: 'login',
      type: 'code',
      key: getCodeVerificationKey({ account: challengeHash, code: validCode }),
      data: { code: validCode, issueId: 'issue-id' },
      ttlPreset: 'medium'
    });

    await expect(
      consumeLoginVerification({ challenge: challenge.challenge, code: '654321' }, vi.fn())
    ).rejects.toMatchObject({ message: expect.any(String) });
    await expect(getTmpDataCollection().countDocuments({})).resolves.toBe(2);
  });

  it('rejects Challenge verification when the feature is disabled', async () => {
    mocks.getProConfig.mockResolvedValue({ enabled: false });

    await expect(
      consumeLoginVerification({ challenge: 'disabled-challenge', code: '123456' }, vi.fn())
    ).rejects.toThrow('Login two-factor verification is disabled');
    expect(mocks.withUserLock).not.toHaveBeenCalled();

    // 开源版未接入 Pro 时同样保持关闭
    mocks.proUrl = '';
    await expect(
      consumeLoginVerification({ challenge: 'disabled-challenge', code: '123456' }, vi.fn())
    ).rejects.toThrow('Login two-factor verification is disabled');
  });

  it('rechecks the Pro flag before captcha, send and consume', async () => {
    mocks.getProConfig.mockResolvedValue({ enabled: false });
    await expect(createLoginVerificationCaptcha({ challenge: 'disabled' })).rejects.toThrow(
      'Login two-factor verification is disabled'
    );
    await expect(
      sendLoginVerificationCode({ challenge: 'disabled', captcha: '1234' })
    ).rejects.toThrow('Login two-factor verification is disabled');
    await expect(
      consumeLoginVerification({ challenge: 'disabled', code: '123456' }, vi.fn())
    ).rejects.toThrow('Login two-factor verification is disabled');
    expect(mocks.getProConfig).toHaveBeenCalledTimes(3);
    expect(mocks.postToPro).not.toHaveBeenCalled();

    mocks.getProConfig.mockRejectedValue(new Error('Pro unavailable'));
    await expect(createLoginVerificationCaptcha({ challenge: 'disabled' })).rejects.toThrow(
      'Login verification configuration is unavailable'
    );
    await expect(
      sendLoginVerificationCode({ challenge: 'disabled', captcha: '1234' })
    ).rejects.toThrow('Login verification configuration is unavailable');
    await expect(
      consumeLoginVerification({ challenge: 'disabled', code: '123456' }, vi.fn())
    ).rejects.toThrow('Login verification configuration is unavailable');
    expect(mocks.postToPro).not.toHaveBeenCalled();
  });

  it('checks Pro before forwarding captcha and sendCode for an existing challenge', async () => {
    const challenge = await createLoginChallenge({
      userId: 'user-id',
      username: 'user@example.com',
      channel: 'email',
      target: 'user@example.com',
      language: 'zh-CN'
    });
    mocks.postToPro.mockResolvedValueOnce({ captchaImage: 'data:image/png;base64,test' });
    mocks.postToPro.mockResolvedValueOnce({ message: 'sent' });

    await expect(
      createLoginVerificationCaptcha({ challenge: challenge.challenge })
    ).resolves.toEqual({
      captchaImage: 'data:image/png;base64,test'
    });
    await expect(
      sendLoginVerificationCode({ challenge: challenge.challenge, captcha: '1234' })
    ).resolves.toEqual({ message: 'sent' });
    expect(mocks.getProConfig).toHaveBeenCalledTimes(2);
    expect(mocks.postToPro).toHaveBeenNthCalledWith(1, {
      url: '/support/user/account/session/login/verification/captcha',
      data: { challengeHash: hashStr(challenge.challenge) }
    });
    expect(mocks.postToPro).toHaveBeenNthCalledWith(2, {
      url: '/support/user/account/session/login/verification/sendCode',
      data: expect.objectContaining({
        challengeHash: hashStr(challenge.challenge),
        channel: 'email'
      })
    });
  });

  it('rejects unrecognized unsupported resolve responses instead of bypassing 2FA', async () => {
    mocks.postToPro.mockResolvedValueOnce({
      status: 'unsupported',
      accountKind: 'passkey',
      unsupportedReason: 'future_reason'
    });

    await expect(resolveLoginVerification({ username: 'user@example.com' })).rejects.toThrow();
  });

  it('declares fallback team repos only when needed and retries TOCTOU cleanly in 2FA consumeLoginVerification', async () => {
    getTestInstanceConfig().proEnv.teamMode = 'multi';
    const userRepo = injectRepo(UserRepoToken);
    const orphanUser = await userRepo.create({
      data: {
        username: 'orphan-2fa@example.com',
        password: 'testpassword',
        status: UserStatusEnum.active
      }
    });
    const normalUser = await userRepo.create({
      data: {
        username: 'normal-2fa@example.com',
        password: 'testpassword',
        status: UserStatusEnum.active
      }
    });
    const team = await injectRepo(TeamRepoToken).create({
      data: { name: 'Normal 2FA Team', ownerId: normalUser._id }
    });
    const tmb = await injectRepo(TeamMemberRepoToken).create({
      data: {
        teamId: String(team._id),
        userId: String(normalUser._id),
        status: TeamMemberStatusEnum.active,
        role: TeamMemberRoleEnum.owner
      }
    });
    await userRepo.updateProfileById({
      id: normalUser._id,
      data: { lastLoginTmbId: String(tmb._id) }
    });

    const seedChallengeAndCode = async (userId: string, username: string, code = '123456') => {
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

    const mockOb = createMockOceanBaseKysely(() => ({ rows: [] }));
    const oceanBaseTxSpy = vi.fn(async ({ execute }) => execute(mockOb.db));
    const mongoDeps = createMongoRuntimeDeps({ getMainClient: () => connectionMongo });
    const { calls: txCalls, restore: restoreTxSpy } = spyOnRunInTransaction();
    let normalPair: Awaited<ReturnType<typeof seedChallengeAndCode>>;

    try {
      await closeDbRuntime();
      configureDbRuntime({
        dialect: 'oceanbase',
        mainWriteUrl: 'mysql://root@127.0.0.1:2881/fastgpt_login_2fa_boundary',
        oceanBaseExecutorResolver: () => mockOb.db,
        transactionRunner: oceanBaseTxSpy,
        fallbackMongo: {
          mainWriteUrl: process.env.MONGODB_URI || 'mongodb://127.0.0.1:27017/fastgpt',
          mongoModelBinder: mongoDeps.mongoModelBinder,
          transactionRunner: mongoDeps.transactionRunner
        }
      });

      // 1. PR OB-13 将群组/组织/注销仓储接入 OceanBase 后，混合模式下常规二次验证也因混用 OB 与 Mongo-only 仓储而在回调前 fail-closed。
      normalPair = await seedChallengeAndCode(String(normalUser._id), normalUser.username);
      const normalHandler = vi.fn(async () => 'unreachable-normal');
      await expect(consumeLoginVerification(normalPair, normalHandler)).rejects.toThrow(
        DbConfigurationError
      );
      expect(normalHandler).not.toHaveBeenCalled();
      expect(txCalls[0]?.callbackRan).toBe(false);
      expect(txCalls[0]?.repos).not.toContain(TeamSubscriptionRepoToken);
      expect(oceanBaseTxSpy).not.toHaveBeenCalled();
      expect(mockOb.queries).toHaveLength(0);
      await expect(getTmpDataCollection().countDocuments({})).resolves.toBe(2);

      // 2. 无可用团队的非 root 多团队用户在混合模式下进入回调前 fail-closed，材料未消费、零 SQL。
      const orphanPair = await seedChallengeAndCode(String(orphanUser._id), orphanUser.username);
      const orphanHandler = vi.fn(async () => 'unreachable');
      await expect(consumeLoginVerification(orphanPair, orphanHandler)).rejects.toThrow(
        DbConfigurationError
      );
      expect(orphanHandler).not.toHaveBeenCalled();
      expect(txCalls[1]?.callbackRan).toBe(false);
      expect(txCalls[1]?.repos).toContain(TeamSubscriptionRepoToken);
      expect(oceanBaseTxSpy).not.toHaveBeenCalled();
      expect(mockOb.queries).toHaveLength(0);
      await expect(getTmpDataCollection().countDocuments({})).resolves.toBe(4);
    } finally {
      restoreTxSpy();
      await closeDbRuntime();
      configureDalRuntime({ dialect: 'mongo' });
    }

    // 3. 纯 Mongo 模式下常规二次验证不含 TeamSubscriptionRepoToken；TOCTOU 触发哨兵回滚后升级完整建队仓储重试一次成功。
    const mongoTxSpy = spyOnRunInTransaction();
    try {
      await expect(
        consumeLoginVerification(normalPair, async ({ allowFallbackTeam }) => {
          expect(allowFallbackTeam).toBe(false);
          return 'normal-ok';
        })
      ).resolves.toBe('normal-ok');
      expect(mongoTxSpy.calls).toHaveLength(1);
      expect(mongoTxSpy.calls[0]?.repos).not.toContain(TeamSubscriptionRepoToken);
      await expect(getTmpDataCollection().countDocuments({})).resolves.toBe(2);

      const toctouPair = await seedChallengeAndCode(String(normalUser._id), normalUser.username);
      const toctouStart = mongoTxSpy.calls.length;
      const toctouAttempts: boolean[] = [];
      await expect(
        consumeLoginVerification(toctouPair, async ({ allowFallbackTeam }) => {
          toctouAttempts.push(allowFallbackTeam);
          if (!allowFallbackTeam) {
            throw new PasswordLoginFallbackTeamRequiredError();
          }
          return 'toctou-ok';
        })
      ).resolves.toBe('toctou-ok');
      expect(toctouAttempts).toEqual([false, true]);
      expect(mongoTxSpy.calls.slice(toctouStart)).toHaveLength(2);
      expect(mongoTxSpy.calls[toctouStart]?.repos).not.toContain(TeamSubscriptionRepoToken);
      expect(mongoTxSpy.calls[toctouStart + 1]?.repos).toContain(TeamSubscriptionRepoToken);
      await expect(getTmpDataCollection().countDocuments({})).resolves.toBe(2);
    } finally {
      mongoTxSpy.restore();
    }
  });
});
