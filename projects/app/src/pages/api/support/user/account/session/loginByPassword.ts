import type { ApiRequestProps, ApiResponseType } from '@fastgpt/next/type';
import {
  LoginByPasswordBodySchema,
  type LoginByPasswordBodyType,
  type LoginVerificationRequiredResponseType
} from '@fastgpt/global/openapi/support/user/account/login/api';
import { passwordVerificationService } from '@fastgpt/service/support/user/account/verification/password/service';
import { parseApiInput } from '@fastgpt/service/common/zod/requestParseError';
import { NextAPI } from '@/service/middleware/entry';
import {
  assertPasswordLoginUser,
  completePasswordLogin,
  finishPasswordLogin,
  PasswordLoginFallbackTeamRequiredError,
  resolvePasswordLoginTxRepos,
  runWithPasswordLoginFallbackRetry
} from '@fastgpt/service/support/user/account/login/service';
import type { DialectAwareRepoToken } from '@fastgpt/dal/db/types';
import {
  createLoginChallenge,
  isLoginContactUsername,
  isLoginVerificationEnabled,
  resolveLoginVerification
} from '@fastgpt/service/support/user/account/login/verification/service';
import { assertUserPasswordAvailable } from '@fastgpt/service/support/user/account/password/service';
import { injectRepo } from '@fastgpt/dal/db/container';
import { UserRepoToken } from '@fastgpt/dal/db/repos/user/repo';
import { withUserLock } from '@fastgpt/service/support/user/lock';

type LoginByPasswordHandlerResponse =
  | Awaited<ReturnType<typeof finishPasswordLogin>>
  | LoginVerificationRequiredResponseType;

/**
 * 验证密码和预登录码后，按开关及账号联系方式决定直接登录或创建二次验证 Challenge。
 * Challenge 阶段只消费预登录材料，不创建 Session、Cookie 或登录成功副作用。
 */
async function handler(
  req: ApiRequestProps<LoginByPasswordBodyType>,
  res: ApiResponseType
): Promise<LoginByPasswordHandlerResponse> {
  const { username, password, code, language, fastgpt_sem } = parseApiInput({
    req,
    bodySchema: LoginByPasswordBodySchema
  }).body;

  const loginVerification = await (async () => {
    // 先做无 IO 的用户名判断，再读开关，避免普通用户名登录也查一次配置
    if (!isLoginContactUsername(username)) return;
    if (!(await isLoginVerificationEnabled())) return;
    return resolveLoginVerification({ username });
  })();

  const userIdForLock = await injectRepo(UserRepoToken).findIdByUsername({ username });
  const userIdForPolicy = userIdForLock ?? undefined;

  const runAttempt = ({
    repos,
    allowFallbackTeam,
    policyUserId = userIdForPolicy
  }: {
    repos: readonly DialectAwareRepoToken[];
    allowFallbackTeam: boolean;
    policyUserId?: string;
  }) =>
    passwordVerificationService.consumeVerifiedCredentials(
      {
        username,
        password,
        code,
        purpose: 'login',
        repos,
        // 验证码材料先在事务内确认，再执行账号策略守卫；这样受限账号不会绕过
        // 登录频率限制和验证码门槛，同时不会通过密码正确性暴露账号分类。
        beforeFindUserByCredentials: ({ username, tx }) =>
          assertUserPasswordAvailable(username, { userId: policyUserId, tx })
      },
      async ({ user, tx }) => {
        if (loginVerification?.status === 'supported') {
          await assertPasswordLoginUser({ user, tx });
          return createLoginChallenge({
            userId: String(user._id),
            username: user.username,
            channel: loginVerification.channel,
            target: loginVerification.target,
            language,
            fastgpt_sem,
            tx
          });
        }

        return completePasswordLogin({
          user,
          username,
          language,
          fastgpt_sem,
          allowFallbackTeam,
          tx
        });
      }
    );

  // 请求级限频只扣减一次；后续 TOCTOU 兜底建队或补查 userId 重试仅重跑事务内校验。
  await passwordVerificationService.assertConsumeFrequency({ username, purpose: 'login' });

  const loginResult = await (async () => {
    if (loginVerification?.status === 'supported') {
      const runChallenge = () =>
        runAttempt({
          repos: resolvePasswordLoginTxRepos({ includeFallbackTeam: false, challengeOnly: true }),
          allowFallbackTeam: false
        });
      return userIdForLock ? withUserLock(userIdForLock, runChallenge) : runChallenge();
    }

    if (userIdForLock) {
      return withUserLock(userIdForLock, () =>
        runWithPasswordLoginFallbackRetry({
          userId: userIdForLock,
          username,
          runAttempt
        })
      );
    }

    // 预查未命中用户时先以不含建队仓储的集合尝试；若并发刚建号且需兜底建队，
    // 事务回滚后补查 userId 并进入用户锁重试一次，避免绕过用户锁或误漏建队仓储声明。
    try {
      return await runAttempt({
        repos: resolvePasswordLoginTxRepos({ includeFallbackTeam: false }),
        allowFallbackTeam: false
      });
    } catch (error) {
      if (!(error instanceof PasswordLoginFallbackTeamRequiredError)) {
        throw error;
      }
      const retryUserId = await injectRepo(UserRepoToken).findIdByUsername({ username });
      const runFallback = () =>
        runAttempt({
          repos: resolvePasswordLoginTxRepos({ includeFallbackTeam: true }),
          allowFallbackTeam: true,
          policyUserId: retryUserId ?? undefined
        });
      return retryUserId ? withUserLock(retryUserId, runFallback) : runFallback();
    }
  })();

  if ('status' in loginResult) {
    return loginResult;
  }

  return finishPasswordLogin({
    ...loginResult,
    username,
    req,
    res
  });
}

export default NextAPI(handler);
