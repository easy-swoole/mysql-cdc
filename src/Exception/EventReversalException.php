<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Exception;

use EasySwoole\MysqlCdc\Event;

final class EventReversalException extends \RuntimeException
{
    public readonly string $database;
    public readonly ?string $table;

    public function __construct(
        public readonly string $reason, public readonly int $eventIndex, Event $event, public readonly ?string $column = null,
    ) {
        $this->database = $event->getDatabase();
        $this->table = $event->getTable();
        $target = implode('.', array_filter([$this->database, $this->table, $column], 'is_string'));
        parent::__construct("事件 #{$eventIndex} {$reason}：{$target}");
    }
}
