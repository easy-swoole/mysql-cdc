<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit;

use EasySwoole\MysqlCdc\Binlog\Field\BinaryJson;
use EasySwoole\MysqlCdc\Binlog\XaPhase;
use EasySwoole\MysqlCdc\Buffer\BufferOptions;
use EasySwoole\MysqlCdc\Buffer\EventBuffer;
use EasySwoole\MysqlCdc\Event;
use EasySwoole\MysqlCdc\EventType;
use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\Schema\SchemaRepository;
use EasySwoole\MysqlCdc\Storage\XaStore;
use EasySwoole\MysqlCdc\Transaction;
use EasySwoole\MysqlCdc\TransactionMetadata;
use PDO;
use PHPUnit\Framework\Attributes\TestWith;
use PHPUnit\Framework\TestCase;

final class FloatPrecisionTest extends TestCase
{
    #[TestWith([-1])]
    #[TestWith([14])]
    #[TestWith([6])]
    public function testJsonAndPreparedImagesRoundTrip(int $precision): void
    {
        $original = ini_set('serialize_precision', (string) $precision);
        try {
            $schema = new SchemaRepository();
            $schema->apply('d', 'CREATE TABLE t (v DOUBLE, f FLOAT, b BINARY(8), n DOUBLE, missing DOUBLE)');
            $table = $schema->getTable('d', 't');
            $values = [1.2345678901234567, 1.0, -0.0, 0.1, 1.0e-300, PHP_FLOAT_MAX, PHP_FLOAT_MIN, 5e-324];
            $changes = [];
            $buffer = new EventBuffer(new BufferOptions(1));
            foreach ($values as $value) {
                $bytes = pack('e', $value);
                $json = BinaryJson::decode("\x0b" . $bytes);
                $decoded = json_decode($json, true, flags: JSON_THROW_ON_ERROR);
                self::assertIsFloat($decoded);
                self::assertSame($bytes, pack('e', $decoded));
                $image = ['v' => $value, 'f' => unpack('g', pack('g', 1.2))[1], 'b' => $bytes, 'n' => null];
                $changes[] = Event::dml(EventType::UPDATE, 'd', 't', $table, $image, ['v' => -$value] + $image, 1, null);
            }
            foreach ($changes as $change) {
                $buffer->append($change);
            }
            $db = new PDO('sqlite::memory:');
            XaStore::create($db);
            XaStore::prepare($db, new Transaction(new TransactionMetadata(null, null, 1, 's', 'log.1', 4, 104, 1), $buffer->finish(), [],
                XaPhase::PREPARE, 'a'));
            self::assertSame(4, XaStore::pending($db)[0]['version']);
            $end = new Transaction(new TransactionMetadata(null, null, 1, 's', 'log.1', 104, 204, 2), [], [], XaPhase::COMMIT, 'a');
            self::assertSame(count($changes), $db->query('SELECT count(*) FROM cdc_xa_chunk')->fetchColumn());
            $restored = XaStore::restore($db, $end, new EventBuffer(new BufferOptions(1)), allowPartialRowImages: true)->getEvents();
            self::assertCount(count($changes), $restored);
            foreach ($changes as $i => $event) {
                self::assertSame(['v'], $restored[$i]->getChangedColumns());
                foreach (['getBefore', 'getAfter'] as $method) {
                    $actual = $restored[$i]->$method();
                    self::assertSame($event->$method(), $actual);
                    self::assertSame(pack('e', $event->$method()['v']), pack('e', $actual['v']));
                }
            }
            self::assertSame((string) $precision, ini_get('serialize_precision'));
        } finally {
            ini_set('serialize_precision', $original);
        }
    }

    #[TestWith([INF])]
    #[TestWith([-INF])]
    #[TestWith([NAN])]
    public function testNonFiniteJsonIsRejected(float $value): void
    {
        $this->expectException(BinlogException::class);
        BinaryJson::decode("\x0b" . pack('e', $value));
    }
}
