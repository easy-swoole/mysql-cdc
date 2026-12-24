<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Binlog\Gtid;

use InvalidArgumentException;

/** @internal 按 UUID 和标签分组，区间左闭右开，不展开连续序号。 */
final class GtidSet
{
    /** @var array<string,list<array{int,int}>> */
    private array $ranges = [];

    public static function parse(string $value): self
    {
        $set = new self();
        if (trim($value) === '') {
            return $set;
        }
        foreach (explode(',', strtolower($value)) as $entry) {
            $parts = array_map('trim', explode(':', $entry));
            $uuid = array_shift($parts);
            $key = $uuid;
            $needsRange = true;
            foreach ($parts as $i => $part) {
                if (preg_match('/^[a-z_][a-z_0-9]{0,31}$/D', $part)) {
                    if ($needsRange && $i !== 0) {
                        throw new InvalidArgumentException('GTID 标签后缺少区间');
                    }
                    $key = $uuid . ':' . $part;
                    $needsRange = true;
                    continue;
                }
                $pair = explode('-', $part, 2);
                $lo = GtidIdentifier::parse($key . ':' . $pair[0])->sequence;
                $hi = isset($pair[1]) ? GtidIdentifier::parse($key . ':' . $pair[1])->sequence : $lo;
                $set->insert($key, $lo, $hi + 1);
                $needsRange = false;
            }
            if ($needsRange) {
                throw new InvalidArgumentException('GTID 集合缺少区间');
            }
        }
        return $set;
    }

    /** @return array<string,list<array{int,int}>> */
    public function ranges(): array
    {
        $ranges = $this->ranges;
        ksort($ranges, SORT_STRING);
        return $ranges;
    }

    public function hasTags(): bool
    {
        foreach ($this->ranges as $key => $_) {
            if (strlen($key) > 36) {
                return true;
            }
        }
        return false;
    }

    public function contains(GtidIdentifier $id): bool
    {
        $ranges = $this->ranges[$id->source()] ?? [];
        $left = 0;
        $right = count($ranges);
        while ($left < $right) {
            $mid = ($left + $right) >> 1;
            [$lo, $hi] = $ranges[$mid];
            if ($id->sequence < $lo) {
                $right = $mid;
            } elseif ($id->sequence >= $hi) {
                $left = $mid + 1;
            } else {
                return true;
            }
        }
        return false;
    }

    public function add(GtidIdentifier $id): void
    {
        $this->insert($id->source(), $id->sequence, $id->sequence + 1);
    }

    public function insert(string $key, int $lo, int $hi): void
    {
        if ($lo < 1 || $hi <= $lo) {
            throw new InvalidArgumentException('GTID 区间无效');
        }
        $this->ranges[$key] ??= [];
        $ranges = &$this->ranges[$key];
        $i = count($ranges);
        // 顺序写入只需比较最后一个区间。
        if (!$i || $ranges[$i - 1][1] < $lo) {
            $ranges[] = [$lo, $hi];
            return;
        }
        if ($ranges[$i - 1][0] <= $lo) {
            $ranges[$i - 1][1] = max($ranges[$i - 1][1], $hi);
            return;
        }
        while ($i && $ranges[$i - 1][1] >= $lo) {
            --$i;
        }
        $end = $i;
        while (isset($ranges[$end]) && $ranges[$end][0] <= $hi) {
            $lo = min($lo, $ranges[$end][0]);
            $hi = max($hi, $ranges[$end][1]);
            ++$end;
        }
        array_splice($ranges, $i, $end - $i, [[$lo, $hi]]);
    }

    public function subtract(self $covered): self
    {
        $diff = new self();
        foreach ($this->ranges as $key => $ranges) {
            $other = $covered->ranges[$key] ?? [];
            $i = 0;
            foreach ($ranges as [$lo, $hi]) {
                while (isset($other[$i]) && $other[$i][0] < $hi) {
                    [$start, $end] = $other[$i];
                    if ($lo < $start) {
                        $diff->insert($key, $lo, $start);
                    }
                    $lo = max($lo, $end);
                    if ($lo >= $hi) {
                        break;
                    }
                    ++$i;
                }
                if ($lo < $hi) {
                    $diff->insert($key, $lo, $hi);
                }
            }
        }
        return $diff;
    }

    public function isEmpty(): bool
    {
        return !$this->ranges;
    }

    public function __toString(): string
    {
        $entries = [];
        foreach ($this->ranges() as $key => $ranges) {
            foreach ($ranges as [$lo, $hi]) {
                $key .= ':' . $lo . ($hi === $lo + 1 ? '' : '-' . ($hi - 1));
            }
            $entries[] = $key;
        }
        return implode(',', $entries);
    }
}
