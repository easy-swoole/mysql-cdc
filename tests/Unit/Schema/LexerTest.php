<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Tests\Unit\Schema;

use EasySwoole\MysqlCdc\Schema\Parser\Lexer;
use EasySwoole\MysqlCdc\Schema\Parser\TokenType;
use EasySwoole\MysqlCdc\Schema\SchemaException;
use EasySwoole\MysqlCdc\Tests\Support\RejectedDdl;
use Generator;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\DataProviderExternal;
use PHPUnit\Framework\Attributes\Group;
use PHPUnit\Framework\TestCase;

#[Group('ddl')]
final class LexerTest extends TestCase
{
    public function testLexerPreservesRawTextAndByteOffsets(): void
    {
        $sql = <<<'SQL'
ALTER `字``段` "key" 'a''b' 1.5e-3 .5E+2 0x61 X'62' 0b10 B'11' ,
SQL;
        $s = Lexer::scan($sql, sqlMode: 'ANSI_QUOTES');
        foreach ([
            [TokenType::WORD, 'ALTER'], [TokenType::IDENTIFIER, '字`段'], [TokenType::IDENTIFIER, 'key'],
            [TokenType::STRING, "a'b"], [TokenType::NUMBER, '1.5e-3'], [TokenType::NUMBER, '.5E+2'],
            [TokenType::HEX, '61'], [TokenType::HEX, '62'], [TokenType::BIT, '10'], [TokenType::BIT, '11'],
            [TokenType::SYMBOL, ','],
        ] as [$kind, $value]) {
            $token = $s->read();
            self::assertSame($kind, $token->type);
            self::assertSame($value, $token->value);
            self::assertSame($token->raw, substr($sql, $token->offset, strlen($token->raw)));
        }
        self::assertNull($s->token());
        self::assertSame("a\\nb", Lexer::scan("'a\\n' 'b'", sqlMode: 'NO_BACKSLASH_ESCAPES')->value());
        self::assertSame("a\nb", Lexer::scan("'a\\n' 'b'")->value());
    }

    public function testConditionalCommentsUseTheSuppliedVersion(): void
    {
        self::assertSame('a;b', Lexer::scan("/*!80000 'a;b' */", 80046)->value());
        self::assertSame('INVISIBLE', Lexer::scan('/*!80023INVISIBLE*/', 80046)->value());
        self::assertSame('INVISIBLE', Lexer::scan('/*!080400 INVISIBLE */', 80400)->value());
        $skipped = Lexer::scan('/*!080401 INVISIBLE */', 80400);
        self::assertTrue($skipped->skippedVersion);
        self::assertNull($skipped->token());
    }

    public function testSixDigitVersionRequiresMySql84AndTrailingWhitespace(): void
    {
        $sql = '/*!080034 INVISIBLE */';
        // 8.0 只读五位，第六位仍属于 SQL 正文。
        self::assertSame('4 INVISIBLE', Lexer::scan($sql, 80046)->source());
        self::assertSame('INVISIBLE', Lexer::scan($sql, 80413)->source());
        self::assertSame('0INVISIBLE', Lexer::scan('/*!080400INVISIBLE*/', 80413)->source());
    }

    public static function invalidTokens(): Generator
    {
        yield '启用的注释' => ['/*!80000 ADD x INT', '可执行注释未闭合', 80046];
        yield '跳过的注释' => ['/*!90000 ADD x INT', '可执行注释未闭合', 80413];
    }

    #[DataProviderExternal(RejectedDdl::class, 'lexicalErrors')]
    #[DataProvider('invalidTokens')]
    public function testRejectsInvalidTokens(string $sql, string $reason, ?int $version = null): void
    {
        $this->expectException(SchemaException::class);
        $this->expectExceptionMessage($reason);
        Lexer::scan($sql, $version);
    }

    public function testKeywordChecksDoNotConsumeQuotedNamesOrUnmatchedWords(): void
    {
        $s = Lexer::scan("`ADD` 'ADD' add 0 42");
        self::assertFalse($s->takeAny('ADD', 'DROP'));
        self::assertSame('ADD', $s->identifier());
        self::assertFalse($s->isWord('ADD'));
        self::assertSame('ADD', $s->value());
        self::assertTrue($s->isWord('ADD', 'DROP'));
        self::assertFalse($s->takeAny('DROP', 'RENAME'));
        self::assertTrue($s->takeAny('DROP', 'ADD'));
        self::assertSame(0, $s->uint());
        self::assertSame(42, $s->uint(positive: true));
        $s->finish();
    }
}
