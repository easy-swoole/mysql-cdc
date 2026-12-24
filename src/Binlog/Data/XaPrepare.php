<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Data;

use EasySwoole\MysqlCdc\AbstractInterface\EventDataInterface;
use EasySwoole\MysqlCdc\Binlog\Reader;
use EasySwoole\MysqlCdc\Binlog\Transaction\XaId;
use EasySwoole\MysqlCdc\Exception\BinlogException;

/** XA 标识含全局事务号、分支号和格式号，前两项是任意字节。 */
final class XaPrepare implements EventDataInterface
{
    private function __construct(
        public readonly bool $onePhase,
        public readonly string $xaId,
    ) {
    }

    public static function decode(Reader $body): self
    {
        $one = $body->uint8();
        $format = $body->uint32();
        $global = $body->uint32();
        $branch = $body->uint32();
        if ($one > 1 || $global > 64 || $branch > 64 || $body->remaining() !== $global + $branch) {
            throw new BinlogException('XA_PREPARE 标志或标识长度无效');
        }
        return new self((bool) $one, XaId::format($body->take($global), $body->take($branch), $format));
    }
}
