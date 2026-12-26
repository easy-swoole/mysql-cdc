<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\Checksum;
use EasySwoole\MysqlCdc\Binlog\DecodeMode;
use EasySwoole\MysqlCdc\Binlog\EventDecoder;
use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\Payload\TransactionPayload;
use EasySwoole\MysqlCdc\Binlog\Payload\ZstdFrame;
use EasySwoole\MysqlCdc\Binlog\SchemaDecoder;
use EasySwoole\MysqlCdc\Checkpoint;
use EasySwoole\MysqlCdc\BinlogPosition;
use EasySwoole\MysqlCdc\CheckpointError;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Exception\CheckpointException;
use EasySwoole\MysqlCdc\Exception\TransactionLimitException;
use EasySwoole\MysqlCdc\Runtime\SchemaVerifier;
use EasySwoole\MysqlCdc\Runtime\StreamStart;
use EasySwoole\MysqlCdc\Runtime\SubscriptionMonitor;
use EasySwoole\MysqlCdc\Runtime\SubscriptionOptions;
use EasySwoole\MysqlCdc\Runtime\SubscriptionSession;
use EasySwoole\MysqlCdc\SourceInfo;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use EasySwoole\MysqlCdc\TransactionLimits;
use PHPUnit\Framework\Attributes\TestWith;

final class TransactionPayloadTest extends SubscriptionTestCase
{
    private function group(
        string $body, int $algorithm = 255, ?int $size = null, bool $anonymous = false,
    ): array {
        $header = "\2\3\xfc" . pack('v', $algorithm)
            . ($size === null ? '' : "\3\4\xfd" . substr(pack('V', $size), 0, 3))
            . "\1\4\xfd" . substr(pack('V', strlen($body)), 0, 3) . "\0";
        $head = "\0" . str_repeat("\xaa", 16) . pack('P', $anonymous ? 0 : 7);
        return [$this->nextEvent($anonymous ? EventType::ANONYMOUS_GTID : EventType::GTID, $head),
            $this->nextEvent(EventType::TRANSACTION_PAYLOAD, $header . $body)];
    }

    private function plain(): string
    {
        return $this->query('BEGIN')->raw . self::event(EventType::XID, pack('P', 1), 0)->raw;
    }

    #[TestWith([true])]
    #[TestWith([false])]
    public function testStopDuringInnerFlushDoesNotAdvancePayload(bool $stop): void
    {
        $name = 'orders_2026_12_31';
        $this->session->subscribe($this->initial, [$this->query("CREATE TABLE {$name} (id INT)")], $this->store);
        $schema = $this->store->load();
        $old = new Checkpoint('a', self::DATABASE, self::FILE, $this->position, $schema->tables,
            $schema->schemaMetadata, 0, gtidSet: '', sourceAddress: ['host' => 'a', 'port' => 3306]);
        $start = new StreamStart($this->store->initialize($old, true), 'b', ['host' => 'b', 'port' => 3306]);
        $snapshot = $start->snapshot->withPosition(new BinlogPosition(self::FILE, $this->position, 'b'), $start->address);
        $monitor = new SubscriptionMonitor();
        $monitor->restored($old);
        $monitor->streaming(new SourceInfo('b', 3306, 'b'));
        $session = SubscriptionSession::fromConfig(new Config([
            'checkpointBatchSize' => 10, 'checkpointInterval' => 30, 'maxInnerEventBytes' => 45,
        ]), $monitor, fn() => $this->stopping);
        $first = [$this->nextEvent(EventType::GTID, "\0" . str_repeat("\xaa", 16) . pack('P', 6)),
            $this->query('BEGIN'), ...$this->insert($name, 1), $this->query('COMMIT')];
        $end = $this->position;
        $body = $this->query('BEGIN')->raw;
        [$map, $row] = $this->insert($name, 2);
        $this->position = $end;
        [$head, $payload] = $this->group($body . $map->raw . $row->raw . self::event(EventType::XID, pack('P', 1), 0)->raw);
        $stream = (static function () use ($first, $head, $payload) {
            yield from $first;
            yield $head;
            usleep(50000);
            yield $payload;
        })();
        $notifications = 0;
        try {
            $session->subscribe($snapshot, $stream, $this->store,
                new SubscriptionOptions(static fn() => null, onSourceChanged: function () use ($stop, &$notifications): void {
                    ++$notifications;
                    $this->stopping = $stop;
                }),
                start: $start);
            self::assertTrue($stop);
        } catch (TransactionLimitException $error) {
            self::assertFalse($stop);
            self::assertSame(56, $error->actual);
        }
        self::assertSame(1, $notifications);
        self::assertSame($end, $this->store->load()->position);
        self::assertSame('aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa:6', $this->store->load()->gtidSet);
    }

    public function testSchemaWindowRejectsEmptyInnerXid(): void
    {
        $body = $this->query('BEGIN')->raw . pack('VCVVVv', 1, EventType::XID->value, 1, 19, 0, 0);
        $this->position = $this->initial->position;
        $group = $this->group($body);
        $this->expectException(BinlogException::class);
        $this->expectExceptionMessage('XID 事件长度无效');
        SchemaVerifier::verifySchema($this->initial, [], self::FILE, $this->initial->position, $group);
    }

    public function testOuterPositionIsTheOnlyCommitBoundary(): void
    {
        $plain = $this->plain();
        $this->position = $this->initial->position;
        $group = $this->group($plain);
        SchemaVerifier::verifySchema($this->initial, [], self::FILE, $this->initial->position, $group);
        $tx = iterator_to_array((new SchemaDecoder($this->initial))->transactions($group))[0];
        self::assertSame($this->position, $tx->getEndPosition());
        self::assertSame(strlen($group[0]->raw) + strlen($group[1]->raw), $tx->getBinlogBytes());
        $this->consume($group);
        self::assertSame([$this->position], $this->writes());
    }

    #[TestWith(['truncated'])]
    #[TestWith(['nested'])]
    #[TestWith(['early'])]
    #[TestWith(['extra'])]
    #[TestWith(['length'])]
    #[TestWith(['algorithm'])]
    #[TestWith(['missing'])]
    public function testInvalidGroupCannotCommit(string $fault): void
    {
        $body = $this->plain();
        $body = match ($fault) {
            'truncated' => substr($body, 0, -1),
            'nested' => self::event(EventType::TRANSACTION_PAYLOAD, '', 0)->raw . $body,
            'early' => $this->query('CREATE TABLE t (n INT)')->raw . $body,
            'extra' => $body . "\x01",
            'missing' => $this->query('BEGIN')->raw,
            default => $body,
        };
        $this->position = $this->initial->position;
        $group = $this->group($body, $fault === 'algorithm' ? 1 : 255, $fault === 'length' ? 1 : null);
        foreach ($this->readers($group) as $run) {
            try {
                $run();
                self::fail('不应确认异常载荷');
            } catch (BinlogException $error) {
                self::assertStringContainsString(self::FILE, $error->getMessage());
                self::assertSame([], $this->writes());
                self::assertEquals($this->initial, $this->store->load());
            }
        }
    }

    private function readers(array $group): array
    {
        return [
            'subscribe' => fn() => $this->consume($group),
            'seek' => fn() => $this->session->seek($this->initial, $group, $this->store),
            'rows' => fn() => iterator_to_array((new SchemaDecoder($this->initial))->stream($group)),
            'schema' => fn() => $this->verify($group, $this->position),
        ];
    }

    /** 真实走 SCHEMA 事件解码，不能把已经 FULL 解码的组头传给采集扫描。 */
    private function verify(array $group, int $p0): void
    {
        $decoder = new EventDecoder(Checksum::NONE);
        $events = array_map(static fn($event) => $decoder->decode($event->raw, DecodeMode::SCHEMA), $group);
        SchemaVerifier::verifySchema($this->initial, [], self::FILE, $p0, $events);
    }

    private static function declaredHeader(EventType $type, int $length): string
    {
        if ($type === EventType::GTID_TAGGED) {
            $fields = "\0\0\2" . str_repeat("\xa9\2", 16) . "\4\x1c\6\x08Blue"
                . "\x08\0\x0a\0\x0c\0\x10" . pack('v', ($length << 2) | 1) . "\x12\0";
            return "\2" . chr((strlen($fields) + 3) * 2) . "\0" . $fields;
        }
        return "\0" . str_repeat("\xaa", 16) . pack('PCPP', $type->isNamedGtid() ? 7 : 0, 2, 0, 1)
            . str_repeat("\0", 7) . "\xfc" . pack('v', $length);
    }

    #[TestWith([EventType::GTID])]
    #[TestWith([EventType::ANONYMOUS_GTID])]
    #[TestWith([EventType::GTID_TAGGED])]
    public function testDeclaredBudgetStopsAtHeaderBeforeRequestingPayload(EventType $type): void
    {
        $payload = substr($this->group($this->plain())[1]->raw, 19);
        $bytes = 38 + strlen(self::declaredHeader($type, 0)) + strlen($payload);
        $this->position = $this->initial->position;
        $header = $this->nextEvent($type, self::declaredHeader($type, $bytes));
        $config = new Config(['maxTransactionBytes' => $bytes - 1]);
        foreach (['subscribe', 'seek'] as $entry) {
            $stream = (static function () use ($header) {
                yield $header;
                self::fail('组头已超限，不应继续读取载荷');
            })();
            $session = SubscriptionSession::fromConfig($config);
            try {
                $session->{$entry}($this->initial, $stream, $this->store);
                self::fail('声明超限应停止组装');
            } catch (TransactionLimitException $error) {
                self::assertTrue($error->declared);
                self::assertSame($bytes, $error->actual);
                self::assertSame($type->isNamedGtid() ? $header->data->identifier() : null, $error->gtid);
                self::assertSame([], $this->writes());
            }
        }
        $config->setMaxTransactionBytes($bytes);
        $this->session = SubscriptionSession::fromConfig($config);
        $this->consume([$header, $this->nextEvent(EventType::TRANSACTION_PAYLOAD, $payload)]);
        self::assertSame([$this->position], $this->writes());
    }

    #[TestWith([EventType::GTID])]
    #[TestWith([EventType::ANONYMOUS_GTID])]
    #[TestWith([EventType::GTID_TAGGED])]
    public function testDeclaredPhysicalLengthAcrossScanModes(EventType $type): void
    {
        $plain = $this->plain();
        $payload = substr($this->group($plain)[1]->raw, 19);
        $actual = 38 + strlen(self::declaredHeader($type, 0)) + strlen($payload);
        foreach ([0, -1, 1] as $delta) {
            $this->position = $this->initial->position;
            $group = [$this->nextEvent($type, self::declaredHeader($type, $actual + $delta)),
                $this->nextEvent(EventType::TRANSACTION_PAYLOAD, $payload)];
            $runs = [fn() => $this->verify($group, $this->initial->position),
                fn() => $this->verify($group, $this->position),
                fn() => iterator_to_array((new SchemaDecoder($this->initial))->transactions($group))];
            if ($delta !== 0) {
                $runs = array_merge($runs, $this->readers($group));
            }
            foreach ($runs as $run) {
                try {
                    $run();
                    self::assertSame(0, $delta);
                } catch (CheckpointException $error) {
                    self::assertSame(CheckpointError::HISTORY_MISMATCH, $error->reason);
                    self::assertSame([], $this->writes());
                    self::assertNotSame(0, $delta);
                    self::assertStringContainsString('物理长度', $error->getMessage());
                }
            }
        }
    }

    #[TestWith(['BEGIN', false])]
    #[TestWith(['BEGIN;COMMIT;BEGIN', false])]
    #[TestWith(['BEGIN;ROLLBACK;COMMIT', false])]
    #[TestWith(['BEGIN;XID;COMMIT', false])]
    #[TestWith(['BEGIN;COMMIT', true])]
    #[TestWith(['BEGIN;ROLLBACK', true])]
    public function testPayloadTerminalQueryAcrossScanModes(string $sequence, bool $valid): void
    {
        $body = '';
        foreach (explode(';', $sequence) as $sql) {
            $body .= $sql === 'XID' ? self::event(EventType::XID, pack('P', 1), 0)->raw : $this->query($sql)->raw;
        }
        $this->position = $this->initial->position;
        $group = $this->group($body);
        foreach ([fn() => $this->verify($group, $this->initial->position),
            fn() => $this->verify($group, $this->position), fn() => $this->consume($group)] as $run) {
            try {
                $run();
                self::assertTrue($valid);
            } catch (BinlogException $error) {
                self::assertFalse($valid);
                self::assertStringContainsString('事务边界', $error->getMessage());
                self::assertSame([], $this->writes());
            }
        }
    }

    public function testOptionalSizeAndEmptyFinalBlock(): void
    {
        $plain = $this->plain();
        $size = strlen($plain);
        $bodies = [255 => $plain];
        if (ZstdFrame::available()) {
            // 单段帧，原样数据块之后单独跟一个零字节的最后块。
            $bodies[0] = "\x28\xb5\x2f\xfd\x20" . chr($size) . substr(pack('V', $size << 3), 0, 3)
                . $plain . "\1\0\0";
        }
        foreach ($bodies as $algorithm => $body) {
            foreach ([null, $size, 0, $size - 1, $size + 1] as $declared) {
                $last = [];
                try {
                    foreach (TransactionPayload::expand($this->group($body, $algorithm, $declared)) as $event) {
                        $last[] = $event->payloadLast;
                    }
                    self::assertContains($declared, [null, $size]);
                    self::assertSame([null, false, true], $last);
                } catch (BinlogException $error) {
                    self::assertStringContainsString('展开长度', $error->getMessage());
                    self::assertNotContains($declared, [null, $size]);
                    self::assertNotContains(true, $last);
                }
            }
        }
    }

    public function testIncrementalFramesOrMissingExtension(): void
    {
        if (!ZstdFrame::available()) {
            $this->expectException(BinlogException::class);
            $this->expectExceptionMessage('ext-zstd');
            iterator_to_array(TransactionPayload::expand($this->group('z', 0)));
            return;
        }
        $body = self::event(EventType::ROWS_QUERY, "\0" . str_repeat('A', 450000), 0)->raw . $this->plain();
        $compressed = zstd_compress($body);
        $list = iterator_to_array(TransactionPayload::expand($this->group($compressed, 0, strlen($body))), false);
        self::assertCount(4, $list);
        self::assertTrue($list[3]->payloadLast);
        self::assertSame(str_repeat('A', 450000), $list[1]->data->sql);
        $unknown = iterator_to_array(TransactionPayload::expand($this->group($compressed, 0)), false);
        self::assertSame($list[1]->raw, $unknown[1]->raw);
        self::assertTrue($unknown[3]->payloadLast);
        foreach ([substr($compressed, 0, -1), $compressed . 'x', str_repeat("\0", 20)] as $broken) {
            try {
                iterator_to_array(TransactionPayload::expand($this->group($broken, 0, strlen($body))), false);
                self::fail('损坏的帧没有被拒绝');
            } catch (BinlogException $error) {
                self::assertStringContainsString('载荷解码失败', $error->getMessage());
            }
        }
    }

    #[TestWith([255])]
    #[TestWith([99])]
    #[TestWith([99, true])]
    public function testPhysicalBudgetPrecedesExpansion(int $algorithm, bool $seek = false): void
    {
        $body = $this->plain();
        $this->position = $this->initial->position;
        $events = $this->group($body, $algorithm, anonymous: $seek);
        $bytes = $this->position - $this->initial->position;
        $config = new Config(['maxTransactionBytes' => $bytes - 1]);
        $this->session = SubscriptionSession::fromConfig($config);
        try {
            if ($seek) {
                $this->session->seek($this->initial, $events, $this->store);
            } else {
                $this->consume($events);
            }
            self::fail('限额应在选择解压算法前生效');
        } catch (TransactionLimitException $error) {
            self::assertSame($bytes, $error->actual);
            self::assertSame($seek, $error->gtid === null);
            self::assertSame([], $this->writes());
        }
        if ($algorithm === 255) {
            $config->setMaxTransactionBytes($bytes);
            $this->session = SubscriptionSession::fromConfig($config);
            $this->consume($events);
            self::assertSame([$this->position], $this->writes());
        }
    }

    #[TestWith(['maxInnerEventBytes', false])]
    #[TestWith(['maxInnerEventBytes', true])]
    #[TestWith(['maxUncompressedTransactionBytes', false])]
    #[TestWith(['maxUncompressedTransactionBytes', true])]
    public function testPayloadLimitsAcrossConsumers(string $name, bool $anonymous): void
    {
        $body = $this->plain();
        // 单事件取较大的 BEGIN，累计值再计入 27 字节的 XID。
        $size = strlen($body) - ($name === 'maxInnerEventBytes' ? 27 : 0);
        $this->position = $this->initial->position;
        $events = $this->group($body, anonymous: $anonymous);
        $config = new Config([$name => $size - 1]);
        $limits = TransactionLimits::fromConfig($config);
        $schema = new SchemaDecoder($this->initial);
        $runs = [
            fn() => iterator_to_array($schema->decode($events, $limits)),
            fn() => SchemaVerifier::verifySchema($this->initial, [], self::FILE,
                $this->initial->position, $events, $limits),
        ];
        $runs[] = fn() => SubscriptionSession::fromConfig($config)->subscribe(
            $this->initial, $events, $this->store, new SubscriptionOptions(static fn() => self::fail()));
        $runs[] = fn() => SubscriptionSession::fromConfig($config)->seek($this->initial, $events, $this->store);
        foreach ($runs as $run) {
            try {
                $run();
                self::fail('应拒绝超限载荷');
            } catch (TransactionLimitException $error) {
                self::assertSame($name, $error->limitName);
                self::assertSame(self::FILE, $error->binlogFile);
                self::assertSame($this->initial->position, $error->startPosition);
                self::assertSame($anonymous ? null : $events[0]->data->identifier(), $error->gtid);
                self::assertSame($size - 1, $error->limit);
                self::assertSame($size, $error->actual);
                self::assertSame([], $this->writes());
            }
        }
        $config = new Config([$name => $size]);
        $this->session = SubscriptionSession::fromConfig($config);
        $this->consume($events);
        self::assertSame([$this->position], $this->writes());
    }

    public function testPhysicalLengthMismatchPrecedesZstdDecoding(): void
    {
        $payload = substr($this->group('invalid frame', 0)[1]->raw, 19);
        $this->position = $this->initial->position;
        $header = "\0" . str_repeat("\xaa", 16) . pack('PCPP', 1, 2, 0, 1) . str_repeat("\0", 7);
        $length = 19 + strlen($header) + 1 + 19 + strlen($payload);
        $events = [$this->nextEvent(EventType::GTID, $header . chr($length + 1)),
            $this->nextEvent(EventType::TRANSACTION_PAYLOAD, $payload)];
        foreach ($this->readers($events) as $run) {
            try {
                $run();
                self::fail();
            } catch (CheckpointException $error) {
                self::assertSame(CheckpointError::HISTORY_MISMATCH, $error->reason);
                self::assertSame([], $this->writes());
            }
        }
    }

    public function testDeclaredSizeIsCheckedBeforeZstdStarts(): void
    {
        $events = $this->group('invalid frame', 0, 300000);
        $limits = TransactionLimits::fromConfig(new Config(['maxUncompressedTransactionBytes' => 200000]));
        $this->expectException(TransactionLimitException::class);
        iterator_to_array(TransactionPayload::expand($events, limits: $limits));
    }

    public function testActualSizeIncludesLastBlockAndResetsBetweenPayloads(): void
    {
        $plain = $this->query('BEGIN')->raw
            . str_repeat(self::event(EventType::ROWS_QUERY, "\0" . str_repeat('a', 100000), 0)->raw, 3)
            . self::event(EventType::XID, pack('P', 1), 0)->raw;
        $size = strlen($plain);
        $bodies = [255 => $plain];
        if (ZstdFrame::available()) {
            $bodies[0] = zstd_compress($plain);
        }
        foreach ($bodies as $algorithm => $body) {
            $events = [...$this->group($body, $algorithm), ...$this->group($body, $algorithm)];
            foreach ([0, $size, $size - 1] as $limit) {
                $limits = TransactionLimits::fromConfig(new Config(['maxUncompressedTransactionBytes' => $limit]));
                try {
                    self::assertCount(12, iterator_to_array(TransactionPayload::expand($events, limits: $limits)));
                    self::assertNotSame($size - 1, $limit);
                } catch (TransactionLimitException $error) {
                    self::assertSame($size - 1, $limit);
                    self::assertSame($size, $error->actual);
                }
            }
        }
    }

    #[TestWith(['test'])]
    #[TestWith(['other'])]
    public function testFilteredRowsCountAgainstActualSize(string $database): void
    {
        $body = implode('', array_column([$this->query('BEGIN'), ...$this->insert('skip', 1, $database),
            $this->nextEvent(EventType::XID, pack('P', 1))], 'raw'));
        $this->position = $this->initial->position;
        $config = new Config(['excludeTables' => ['skip'], 'maxUncompressedTransactionBytes' => strlen($body) - 1]);
        $this->session = SubscriptionSession::fromConfig($config);
        try {
            $this->consume($this->group($body, size: strlen($body) - 1));
            self::fail('低报展开长度不能绕过实际计量');
        } catch (TransactionLimitException $error) {
            self::assertSame(strlen($body), $error->actual);
            self::assertSame([], $this->writes());
        }
        $this->position = $this->initial->position;
        $config->setMaxUncompressedTransactionBytes(strlen($body));
        $this->session = SubscriptionSession::fromConfig($config);
        $this->consume($this->group($body));
        self::assertSame([$this->position], $this->writes());
    }

    public function testInnerLimitRequiresOnlyHeaderAndFollowsRotation(): void
    {
        $size = 512 * 1024 * 1024;
        $header = pack('VCVVVv', 123, EventType::WRITE_ROWS->value, 1, $size, 0, 0);
        $limits = TransactionLimits::fromConfig(new Config(['maxInnerEventBytes' => 1024]));
        $events = [$this->nextEvent(EventType::ROTATE, pack('P', 4) . 'log.2'), ...$this->group($header)];
        try {
            iterator_to_array(TransactionPayload::expand($events, file: self::FILE, limits: $limits));
            self::fail('只有头时也应先检查限额');
        } catch (TransactionLimitException $error) {
            self::assertSame($size, $error->actual);
            self::assertSame('log.2', $error->binlogFile);
        }
    }

    public function testCrossBlockHeaderAndLimitApplyBeforeBodyDecoding(): void
    {
        // 第二个头跨越 128 KiB 边界，单事件限额不能用累计展开量代替。
        $begin = $this->query('BEGIN')->raw;
        $size = 131072 - 7 - strlen($begin);
        $first = self::event(EventType::ROWS_QUERY, "\0" . str_repeat('a', $size - 20), 0)->raw;
        $second = self::event(EventType::ROWS_QUERY, "\0" . str_repeat('b', $size - 19), 0)->raw;
        $plain = $begin . $first . $second . self::event(EventType::XID, pack('P', 1), 0)->raw;
        $bodies = [255 => $plain];
        if (ZstdFrame::available()) {
            $bodies[0] = zstd_compress($plain);
        }
        foreach ($bodies as $algorithm => $body) {
            $events = $this->group($body, $algorithm);
            foreach ([$size, $size + 1] as $limit) {
                $limits = TransactionLimits::fromConfig(new Config(['maxInnerEventBytes' => $limit]));
                try {
                    $list = iterator_to_array(TransactionPayload::expand($events, file: self::FILE, limits: $limits));
                    self::assertSame($size + 1, $limit);
                    self::assertTrue($list[4]->payloadLast);
                } catch (TransactionLimitException $error) {
                    self::assertSame($size, $limit);
                    self::assertSame($size + 1, $error->actual);
                }
            }
        }
    }

    public function testEventFamilies(): void
    {
        foreach (EventType::cases() as $type) {
            self::assertSame(in_array($type->value, [33, 42], true), $type->isNamedGtid());
            self::assertSame(in_array($type->value, [33, 34, 42], true), $type->isGroupHeader());
            self::assertSame(in_array($type->value, [30, 31, 32, 39], true), $type->isRows());
            self::assertSame(in_array($type->value, [31, 39], true), $type->isUpdateRows());
        }
    }
}
