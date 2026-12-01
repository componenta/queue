<?php

declare(strict_types=1);

namespace Componenta\Queue\Tests\Unit;

use Componenta\Queue\Exception\UnsupportedFeatureException;
use Componenta\Queue\InMemory\Internal\Time;
use DateTimeImmutable;
use InvalidArgumentException;

it('preserves exact microseconds across epoch, day and second boundaries', function (string $start, int $milliseconds, string $expected): void {
    $instant = Time::after(new DateTimeImmutable($start), $milliseconds);
    expect($instant->format('U.u'))->toBe($expected);
})->with([
    ['1969-12-31T23:59:59.999000Z', 0, '-1.999000'],
    ['1969-12-31T23:59:59.999000Z', 1, '0.000000'],
    ['1970-01-01T00:00:00.123456Z', 0, '0.123456'],
    ['1970-01-01T00:00:00.999999Z', 0, '0.999999'],
    ['1970-01-01T00:00:00.123456Z', 876, '0.999456'],
    ['1970-01-01T00:00:00.123456Z', 877, '1.000456'],
    ['1970-01-01T00:00:00.123456Z', 1000, '1.123456'],
    ['1970-01-01T23:59:59.999999Z', 1, '86400.000999'],
]);

it('checks timestamp and counter overflow without losing the highest representable values', function (): void {
    $lastSecond = new DateTimeImmutable('@' . PHP_INT_MAX);
    expect(Time::after($lastSecond, 999)->format('U.u'))->toBe(PHP_INT_MAX . '.999000')
        ->and(fn () => Time::after($lastSecond, 1_000))->toThrow(UnsupportedFeatureException::class)
        ->and(fn () => Time::after($lastSecond, -1))->toThrow(InvalidArgumentException::class)
        ->and(Time::increment(PHP_INT_MAX - 1))->toBe(PHP_INT_MAX)
        ->and(fn () => Time::increment(PHP_INT_MAX))->toThrow(UnsupportedFeatureException::class);
});
