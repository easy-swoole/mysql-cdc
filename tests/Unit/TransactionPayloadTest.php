<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\EventType;
use EasySwoole\MysqlCdc\Binlog\SchemaDecoder;
use EasySwoole\MysqlCdc\Binlog\TransactionPayload;
use EasySwoole\MysqlCdc\Binlog\ZstdFrame;
use EasySwoole\MysqlCdc\Config;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Exception\TransactionLimitException;
use EasySwoole\MysqlCdc\Runtime\ConsumptionMode;
use EasySwoole\MysqlCdc\Runtime\SchemaVerifier;
use EasySwoole\MysqlCdc\Runtime\SubscriptionSession;
use EasySwoole\MysqlCdc\Tests\Support\SubscriptionTestCase;
use PHPUnit\Framework\Attributes\TestWith;

final class TransactionPayloadTest extends SubscriptionTestCase
{
    private function group(
        string $body, int $algorithm = 255, ?int $size = null, bool $anonymous = false,
    ): array {
        $header = "\2\3\xfc" . pack('v', $algorithm) . "\3\4\xfd" . substr(pack('V', $size ?? strlen($body)), 0, 3)
            . "\1\4\xfd" . substr(pack('V', strlen($body)), 0, 3) . "\0";
        $head = "\0" . str_repeat("\xaa", 16) . pack('P', $anonymous ? 0 : 7);
        return [$this->nextEvent($anonymous ? EventType::ANONYMOUS_GTID : EventType::GTID, $head),
            $this->nextEvent(EventType::TRANSACTION_PAYLOAD, $header . $body)];
    }

    private function plain(): string
    {
        return $this->query('BEGIN')->raw . self::event(EventType::XID, pack('P', 1), 0)->raw;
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
        try {
            $this->consume($this->group($body, $fault === 'algorithm' ? 1 : 255, $fault === 'length' ? 1 : null));
            self::fail('不应确认异常载荷');
        } catch (BinlogException) {
            self::assertSame([], $this->writes());
            self::assertEquals($this->initial, $this->store->load());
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
        $this->session = SubscriptionSession::fromConfig($config,
            mode: $seek ? ConsumptionMode::SEEK : ConsumptionMode::SUBSCRIBE);
        try {
            $this->consume($events);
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
