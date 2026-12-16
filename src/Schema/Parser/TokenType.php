<?php

declare(strict_types=1);

namespace EasySwoole\MysqlCdc\Schema\Parser;

enum TokenType
{
    case WORD;
    case IDENTIFIER;
    case STRING;
    case NUMBER;
    case HEX;
    case BIT;
    case SYMBOL;
}
