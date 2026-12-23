<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Support;

use EasySwoole\MysqlCdc\BinlogPosition;
use EasySwoole\MysqlCdc\CheckpointProgress;
use EasySwoole\MysqlCdc\Transaction;

/** 存储用例仅构造文件模式进度。GTID 集合由实际会话累计。 */
final class FileProgress
{
    public static function fromTransaction(Transaction $tx): CheckpointProgress
    {
        return new CheckpointProgress(new BinlogPosition($tx->getBinlogFile(), $tx->getEndPosition(), $tx->getServerUuid()),
            $tx->getTimestamp(), $tx->getGtid());
    }
}
