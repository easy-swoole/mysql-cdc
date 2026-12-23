<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Compatibility;

use EasySwoole\MysqlCdc\Exception\BinlogException;
use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\Mysqli\Protocol\Connection;
use PHPUnit\Framework\Attributes\Group;
use PHPUnit\Framework\Attributes\TestWith;

#[Group('charset')]
final class CharsetTest extends CompatibilityCase
{
    #[TestWith(['gbk', '中文'])]
    #[TestWith(['gb18030', '中文'])]
    #[TestWith(['big5', '圖形'])]
    #[TestWith(['latin1', 'é'])]
    #[TestWith(['utf8mb3', '中文'])]
    #[TestWith(['utf8mb4', '中文'])]
    public function testBytesAndMembersAfterRename(string $charset, string $text): void
    {
        $this->scenario("v VARCHAR(32) CHARACTER SET {$charset}, e ENUM('a','{$text}') CHARACTER SET {$charset}",
            function (Connection $sql, MysqlCdc $cdc, string $t) use ($text): void {
                $cdc->initialize();
                $sql->query("INSERT INTO {$t} VALUES (1, '{$text}', 2)");
                $sql->query("ALTER TABLE {$t} RENAME COLUMN v TO 名字");
                $sql->query("ALTER TABLE {$t} MODIFY id INT NOT NULL AFTER 名字");
                $sql->query("INSERT INTO {$t} VALUES ('{$text}', 2, 2)");
                $hex = $sql->query("SELECT HEX(名字) AS h FROM {$t} ORDER BY id");
                foreach ([1, 2] as $id) {
                    $bytes = hex2bin($hex[$id - 1]['h']);
                    $row = $id === 1 ? ['id' => 1, 'v' => $bytes] : ['名字' => $bytes, 'id' => 2];
                    self::assertSame([[$t, $row + ['e' => $text]]], $this->until($t, $id));
                }
                $this->verifyColumns($sql, $cdc, $t);
            });
    }

    public function testUnsupportedDdlClientCharsetStopsBeforePublishing(): void
    {
        $this->scenario('n INT', function (Connection $sql, MysqlCdc $cdc, string $t): void {
            $before = $cdc->initialize();
            $sql->query('SET NAMES latin1');
            $sql->query("ALTER TABLE {$t} RENAME COLUMN n TO `\xe9`");
            $sql->query("INSERT INTO {$t} VALUES (1,2)");
            try {
                $this->until($t, 1);
                self::fail('不能猜测历史列名');
            } catch (BinlogException $error) {
                self::assertStringContainsString('UTF-8', $error->getMessage());
                self::assertEquals($before, $cdc->getCheckpoint());
            }
        });
    }
}
