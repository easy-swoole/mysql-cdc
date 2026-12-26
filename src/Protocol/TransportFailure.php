<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Protocol;

use Closure;
use EasySwoole\MysqlCdc\DisconnectPhase;
use EasySwoole\MysqlCdc\Exception\BootstrapException;
use EasySwoole\MysqlCdc\Exception\ReplicationEndedException;
use EasySwoole\Mysqli\Exception\Exception as MySqlException;
use EasySwoole\Mysqli\Exception\TimeoutException;
use RuntimeException;
use Throwable;
use WeakMap;

/** @internal 只识别驱动故障和发生阶段。按异常对象区分建连和查询，保留原始异常链。 */
final class TransportFailure
{
    /** @var WeakMap<Throwable, bool> */
    private WeakMap $connectFailures;

    /** @param Closure(callable):void $duringConnect 对外显示建连阶段。 */
    public function __construct(private readonly Closure $duringConnect)
    {
        $this->connectFailures = new WeakMap();
    }

    public static function connect(?self $transport, callable $connect): void
    {
        if ($transport === null) {
            $connect();
            return;
        }
        try {
            ($transport->duringConnect)($connect);
        } catch (Throwable $error) {
            $transport->connectFailures[$error] = true;
            throw $error;
        }
    }

    public function classify(Throwable $error, DisconnectPhase $phase): ?DisconnectPhase
    {
        $cause = $error instanceof BootstrapException ? $error->getPrevious() : $error;
        if ($cause === null) {
            return null;
        }
        if (isset($this->connectFailures[$cause])) {
            $phase = DisconnectPhase::CONNECT;
        }
        return self::transportPhase($cause, $phase);
    }

    /** mysqli 的 PacketStream 在对端正常关闭时可能返回 errno 0，按其 I/O 操作区分。 */
    private static function transportPhase(Throwable $cause, DisconnectPhase $phase): ?DisconnectPhase
    {
        if ($cause instanceof ReplicationEndedException) {
            return $phase;
        }
        $type = $cause::class;
        // TLS 握手错误码来自本机套接字或 TLS 层，不能按 MySQL 服务端错误码分类。
        if ($type === MySqlException::class && str_starts_with($cause->getMessage(), 'MySQL TLS handshake failed:')) {
            return $phase === DisconnectPhase::CONNECT && $cause->getCode() === SOCKET_ECONNRESET ? $phase : null;
        }
        if ($type === MySqlException::class || $type === RuntimeException::class) {
            // 建连容量不足、主动取消查询与会话终止分别处理。
            // 有阶段限制的服务端错误不能再按驱动的通用 I/O 文案匹配。
            $code = $cause->getCode();
            if ($code === 1040) {
                return $phase === DisconnectPhase::CONNECT ? $phase : null;
            }
            if ($code === 1317) {
                return $phase === DisconnectPhase::SUBSCRIBE ? $phase : null;
            }
            if (in_array($code, [1053, 1158, 1159, 1160, 1161, 3169, 4031], true)) {
                return $phase;
            }
        }
        if ($cause instanceof TimeoutException) {
            return $phase;
        }
        if ($type !== MySqlException::class) {
            return null;
        }
        // 仅用驱动的 I/O 前缀识别通用异常，阶段由实际调用边界确定。
        return preg_match('/^MySQL (?:connect|handshake|authentication(?: switch)?|full authentication|public key(?: request)?|TLS request|query|charset|column metadata|column terminator|result row|replication) failed:/', $cause->getMessage())
            ? $phase : null;
    }

}
