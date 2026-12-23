<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Field;

use EasySwoole\MysqlCdc\Binlog\Reader;
use EasySwoole\MysqlCdc\Exception\BinlogException;

/** @internal MySQL Json_diff_vector。每一步都在上一步修改后的文档中查找路径。 */
final class JsonDiff
{
    private const REPLACE = 0;
    private const INSERT = 1;
    private const REMOVE = 2;

    public static function apply(string|JsonContainer $root, string $diff): string
    {
        $input = new Reader($diff);
        while ($input->remaining()) {
            $op = $input->uint8();
            if ($op > self::REMOVE || !$root instanceof JsonContainer) {
                throw new BinlogException('无效的 JSON 差异操作或根节点');
            }
            $path = $input->take($input->length());
            $node = $root;
            $pos = 1;
            if (!str_starts_with($path, '$') || strlen($path) === 1) {
                throw new BinlogException('JSON 差异需要非空成员路径');
            }
            do {
                $key = self::key($node, $path, $pos);
                if ($pos === strlen($path)) {
                    break;
                }
                $node = $node->values[$key] ?? null;
                if (!$node instanceof JsonContainer) {
                    throw new BinlogException("JSON 路径无父容器：{$path}");
                }
            } while (true);
            $exists = isset($node->values[$key]);
            if ($op === self::INSERT ? ($node->object && $exists) : !$exists) {
                throw new BinlogException("JSON 路径与差异操作不匹配：{$path}");
            }
            if ($op === self::REMOVE) {
                if ($node->object) {
                    unset($node->values[$key]);
                } else {
                    array_splice($node->values, $key, 1);
                }
                continue;
            }
            $value = BinaryJson::parse($input->take($input->length()));
            if ($op === self::REPLACE) {
                $node->values[$key] = $value;
            } elseif ($node->object) {
                $node->values[$key] = $value;
                // MySQL 二进制 JSON 对象先比较键的字节数，再按字节排序。
                uksort($node->values, static fn($a, $b) => strlen((string) $a) <=> strlen((string) $b)
                    ?: strcmp((string) $a, (string) $b));
            } else {
                array_splice($node->values, max(0, min($key, count($node->values))), 0, [$value]);
            }
        }
        return $root instanceof JsonContainer ? $root->render() : $root;
    }

    /** 只接受日志中的确定路径，数组下标也可能从 last 开始计数。 */
    private static function key(JsonContainer $node, string $path, int &$pos): int|string
    {
        if ($node->object && preg_match('/\G\.("(?:[^"\\\\]++|\\\\.)*"|[\p{L}_$][\p{L}\p{N}\p{M}_$\x{200c}\x{200d}]*)/u',
            $path, $match, 0, $pos)) {
            $pos += strlen($match[0]);
            return $match[1][0] === '"' ? json_decode($match[1], true, 2, JSON_THROW_ON_ERROR) : $match[1];
        }
        if (!$node->object && preg_match('/\G\[(?:(last)(?:-([0-9]+))?|([0-9]+))\]/', $path, $match, 0, $pos)) {
            $pos += strlen($match[0]);
            $index = (int) ($match[3] ?? $match[2] ?? 0);
            if ($index <= 0xffffffff) {
                return $match[1] === 'last' ? count($node->values) - 1 - $index : $index;
            }
        }
        throw new BinlogException("无效的 JSON 差异路径：{$path}");
    }
}
