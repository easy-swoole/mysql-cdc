<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Compatibility;

use EasySwoole\MysqlCdc\MysqlCdc;
use EasySwoole\Mysqli\Protocol\Connection;
use PHPUnit\Framework\Attributes\Group;
use PHPUnit\Framework\Attributes\TestWith;

#[Group('online-ddl')]
final class OnlineDdlTest extends CompatibilityCase
{
    #[TestWith([true])]
    #[TestWith([false])]
    public function testShadowCopyAndAtomicSwap(bool $all): void
    {
        $this->scenario('n INT', function (Connection $sql, MysqlCdc $cdc, string $t) use ($all): void {
            $sql->query("INSERT INTO {$t} VALUES (1, 11)");
            $cdc->initialize();
            $sql->query("CREATE TABLE {$t}_copy LIKE {$t}");
            $sql->query("ALTER TABLE {$t}_copy ADD amount INT DEFAULT 0");
            $sql->query("INSERT INTO {$t}_copy (id,n) SELECT id,n FROM {$t}");
            $sql->query("INSERT INTO {$t} VALUES (2, 22)");
            $expected = $all ? [[$t . '_copy', ['id' => 1, 'n' => 11, 'amount' => 0]]] : [];
            $expected[] = [$t, ['id' => 2, 'n' => 22]];
            self::assertSame($expected, $this->until($t, 2));
            $sql->query("RENAME TABLE {$t} TO {$t}_old, {$t}_copy TO {$t}");
            $sql->query("DROP TABLE {$t}_old");
            $this->verifyCutover($sql, $cdc, $t);
        }, $all);
    }

    private function verifyCutover(Connection $sql, MysqlCdc $cdc, string $t): void
    {
        foreach ([3, 4] as $id) {
            $sql->query("INSERT INTO {$t} VALUES ({$id},33,99)");
            self::assertSame([[$t, ['id' => $id, 'n' => 33, 'amount' => 99]]], $this->until($t, $id));
            $this->verifyColumns($sql, $cdc, $t);
        }
    }

    #[TestWith(['CDC_TEST_GHOST'])]
    #[TestWith(['CDC_TEST_PT_OSC'])]
    public function testRealTool(string $variable): void
    {
        $tool = getenv($variable);
        if (!$tool) {
            self::markTestSkipped("请设置 {$variable} 为工具可执行文件路径");
        }
        self::assertTrue(is_executable($tool), $variable);
        $this->scenario('n INT', function (Connection $sql, MysqlCdc $cdc, string $t) use ($variable, $tool): void {
            $sql->query("INSERT INTO {$t} VALUES (1,11),(2,22)");
            $cdc->initialize();
            $port = $this->config->getPort();
            $alter = 'ADD COLUMN amount INT DEFAULT 0';
            $log = tmpfile();
            $conf = tempnam(sys_get_temp_dir(), 'cdc-tool-');
            try {
                $password = (string) getenv('CDC_TEST_PASSWORD');
                file_put_contents($conf, "[client]\nuser=root\npassword={$password}\n");
                $command = $variable === 'CDC_TEST_GHOST'
                    ? [$tool, "--conf={$conf}", '--host=127.0.0.1', "--port={$port}", '--database=cdc_test',
                        "--table={$t}", "--alter={$alter}", '--allow-on-master', '--assume-rbr', '--ok-to-drop-table',
                        ...($port === 3306 ? [] : ['--skip-port-validation']), '--execute']
                    : [$tool, '--alter', $alter, '--execute', '--recursion-method=none',
                        "h=127.0.0.1,P={$port},u=root,D=cdc_test,t={$t}"];
                $process = proc_open($command, [1 => $log, 2 => $log], $pipes, null,
                    ['MYSQL_PWD' => $password] + getenv());
                self::assertIsResource($process);
                $status = proc_close($process);
                rewind($log);
                $message = stream_get_contents($log);
                self::assertSame(0, $status, $password === '' ? $message : str_replace($password, '***', $message));
            } finally {
                unlink($conf);
                fclose($log);
            }
            self::assertSame(2, (int) $sql->query("SELECT COUNT(*) AS n FROM {$t}")[0]['n']);
            $this->verifyCutover($sql, $cdc, $t);
        });
    }
}
