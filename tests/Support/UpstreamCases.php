<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Support;

use Generator;
use RuntimeException;

/** 包含跨库、分区、旧版本语法和错误输入。整套用例只在内存中重放。 */
final class UpstreamCases
{
    private const ROOT = __DIR__ . '/../fixtures';

    public static function cases(): Generator
    {
        foreach (['canal', 'maxwell'] as $project) {
            $expected = self::readJson(self::ROOT . "/{$project}/expected.json");
            foreach (self::inputs($project) as $name => $sql) {
                if (!isset($expected[$name])) {
                    throw new RuntimeException("缺少回归预期 {$project}/{$name}");
                }
                $case = $expected[$name];
                $steps = $case['steps'];
                $errors = count(array_column($steps, 'error'));
                $status = match ($errors) {
                    0 => '结构',
                    count($steps) => '拒绝',
                    default => '混合',
                };
                yield ucfirst($project) . "/{$name} [{$status}]" => [$sql, $case];
                unset($expected[$name]);
            }
            if ($expected !== []) {
                throw new RuntimeException("缺少回归输入 {$project}/" . array_key_first($expected));
            }
        }
    }

    private static function inputs(string $project): Generator
    {
        $dir = self::ROOT . '/' . $project;
        if ($project === 'canal') {
            foreach (glob("{$dir}/*.sql") as $file) {
                $sql = SchemaCases::canalStatements(file_get_contents($file));
                if (basename($file) === 'ddl_create_function_index.sql') {
                    // 两个测试表同名，四条建表语句相互独立。
                    yield from self::individual(basename($file), $sql);
                } else {
                    yield basename($file) => $sql;
                }
            }
        } else {
            foreach (glob("{$dir}/ddl/*.sql") as $file) {
                // 与 Maxwell DDLParserTest 一样，每个物理行都是一条独立输入。
                yield from self::individual('ddl/' . basename($file), file($file, FILE_IGNORE_NEW_LINES));
            }
            foreach (glob("{$dir}/schema/*.sql") as $file) {
                yield 'schema/' . basename($file) => [file_get_contents($file)];
            }
            foreach (glob("{$dir}/serialization/*") as $file) {
                $lines = file($file, FILE_IGNORE_NEW_LINES);
                yield 'serialization/' . basename($file) => array_values(preg_grep('/^(CREATE|ALTER|DROP) /i', $lines));
            }
        }

        foreach (glob("{$dir}/inline/*.json") as $file) {
            $class = basename($file, '.json');
            foreach (self::readJson($file) as $method => $sql) {
                $name = "{$class}/{$method}";
                if (in_array($class, [
                    'SimpleDdlParserTest', 'DruidDdlParserTest', 'TableMetaCacheUseCacheTest',
                    'DDLParserTest', 'MariaDBSyntaxTest',
                ], true)) {
                    yield from self::individual($name, $sql);
                } else {
                    yield $name => $sql;
                }
            }
        }
    }

    private static function individual(string $name, array $statements): Generator
    {
        foreach ($statements as $i => $sql) {
            yield $name . '/' . ($i + 1) => [$sql];
        }
    }

    private static function readJson(string $file): array
    {
        return json_decode(file_get_contents($file), true, 512, JSON_THROW_ON_ERROR);
    }
}
