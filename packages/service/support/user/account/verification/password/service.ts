import { UserErrEnum } from '@fastgpt/global/common/error/code/user';
import { UserError } from '@fastgpt/global/common/error/utils';
import { getNanoid } from '@fastgpt/global/common/string/tools';
import { injectRepo } from '@fastgpt/dal/db/container';
import { UserRepoToken } from '@fastgpt/dal/db/repos/user/repo';
import {
  verification,
  VerificationMaterialError,
  type VerificationConsumeContext
} from '../../../../tmpData/verification';
import { getPasswordLoginMinuteLimitCount } from '../../../../../common/system/constants';
import {
  assertPasswordVerificationConsumeRateLimit,
  assertPasswordVerificationCreateRateLimit
} from '../../../../../common/rateLimit/interface/accountVerification';
import type {
  IssuePreLoginCodeParams,
  IssuePreLoginCodeResult,
  PasswordVerificationDependencies,
  PasswordVerificationHandler,
  PasswordVerificationPurpose,
  VerifyPasswordCredentialsParams
} from './type';

const defaultDependencies: PasswordVerificationDependencies = {
  generateCode: getNanoid,
  assertCreateFrequency: ({ account, scene }) =>
    assertPasswordVerificationCreateRateLimit({
      account,
      scene,
      limit: getPasswordLoginMinuteLimitCount()
    }),
  assertConsumeFrequency: ({ account, scene }) =>
    assertPasswordVerificationConsumeRateLimit({
      account,
      scene,
      limit: getPasswordLoginMinuteLimitCount()
    }),
  savePreLoginCode: ({ purpose, username, code, ttlPreset }) =>
    verification.upsert({
      scene: purpose,
      type: 'password',
      key: username,
      data: { preLoginCode: code },
      ttlPreset
    }),
  findUserByCredentials: ({ username, password, tx }) =>
    injectRepo(UserRepoToken).findLoginByCredentials({
      username,
      password,
      tx
    }),
  consumeInTransaction: verification.consumeInTransaction
};

/**
 * 只负责预登录验证码和用户名密码匹配，并返回匹配到的用户。
 * forbidden、WeCom 账号限制以及团队、Session、Cookie 等登录策略由业务层负责。
 */
export class PasswordVerificationService {
  private readonly dependencies: PasswordVerificationDependencies;

  constructor(dependencies: Partial<PasswordVerificationDependencies> = {}) {
    this.dependencies = {
      ...defaultDependencies,
      ...dependencies
    };
  }

  async issuePreLoginCode({
    username,
    purpose
  }: IssuePreLoginCodeParams): Promise<IssuePreLoginCodeResult> {
    await this.dependencies.assertCreateFrequency({ account: username, scene: purpose });

    const code = this.dependencies.generateCode(6);

    await this.dependencies.savePreLoginCode({
      username,
      code,
      purpose,
      ttlPreset: 'short'
    });

    return { code };
  }

  /** 校验当前逻辑请求的密码凭据消费频率；事务内部重试应放在该检查之后，避免重复扣减额度。 */
  async assertConsumeFrequency({
    username,
    purpose
  }: {
    username: string;
    purpose: PasswordVerificationPurpose;
  }) {
    await this.dependencies.assertConsumeFrequency({
      account: username,
      scene: purpose
    });
  }

  /** 在同一事务内完成凭据校验、业务回调和预登录材料消费（不重复触发请求级限频）。 */
  async consumeVerifiedCredentials<T>(
    params: VerifyPasswordCredentialsParams,
    handler: PasswordVerificationHandler<T>
  ) {
    try {
      const consumeParams = {
        scene: params.purpose,
        type: 'password' as const,
        key: params.username,
        match: { preLoginCode: params.code }
      };
      const consumeHandler = async ({ tx }: VerificationConsumeContext<'password'>) => {
        if (!tx) {
          throw new Error('Verification transaction missing DbSession');
        }
        await params.beforeFindUserByCredentials?.({
          username: params.username,
          tx
        });

        const user = await this.dependencies.findUserByCredentials({
          username: params.username,
          password: params.password,
          tx
        });
        if (!user) {
          return Promise.reject(UserErrEnum.account_psw_error);
        }

        return handler({ user, tx });
      };

      return await (params.repos
        ? this.dependencies.consumeInTransaction(consumeParams, consumeHandler, {
            repos: params.repos
          })
        : this.dependencies.consumeInTransaction(consumeParams, consumeHandler));
    } catch (error) {
      if (error instanceof VerificationMaterialError) {
        return Promise.reject(new UserError(UserErrEnum.invalidVerificationCode));
      }
      throw error;
    }
  }

  /** 在同一事务内完成凭据校验、业务回调和预登录材料消费。 */
  async withVerifiedCredentials<T>(
    params: VerifyPasswordCredentialsParams,
    handler: PasswordVerificationHandler<T>
  ) {
    await this.assertConsumeFrequency({
      username: params.username,
      purpose: params.purpose
    });
    return this.consumeVerifiedCredentials(params, handler);
  }
}

export const passwordVerificationService = new PasswordVerificationService();
