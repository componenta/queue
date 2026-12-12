<?php

declare(strict_types=1);

namespace Componenta\Queue\Tests\Unit\Retry;

use Componenta\Queue\Retry\ExponentialBackoff;
use ErrorException;
use InvalidArgumentException;
use RuntimeException;
use UnexpectedValueException;

it('increases the retry interval exponentially and caps later retries', function (): void {
    $backoff = new ExponentialBackoff(100, 750, randomInt: static fn (int $min, int $max): int => $max);

    expect(array_map($backoff->delayFor(...), [1, 2, 3, 4, 5]))->toBe([100, 200, 400, 750, 750]);
});

it('retains fractional growth until the final integer millisecond interval', function (): void {
    $backoff = new ExponentialBackoff(3, 100, 1.5, static fn (int $min, int $max): int => $max);

    expect(array_map($backoff->delayFor(...), [1, 2, 3, 4]))->toBe([3, 4, 6, 10]);
});

it('preserves millisecond rounding for the existing fractional power sequence', function (): void {
    $backoff = new ExponentialBackoff(1_000, 10_000, 1.2, static fn (int $min, int $max): int => $max);

    expect($backoff->delayFor(4))->toBe(1_728);
});

it('keeps zero intervals warning-free and consults the configured random source once', function (float $multiplier, int $ordinal): void {
    $bounds = [];
    $backoff = new ExponentialBackoff(0, 10, $multiplier, static function (int $min, int $max) use (&$bounds): int {
        $bounds[] = [$min, $max];

        return 0;
    });

    set_error_handler(static function (int $severity, string $message, string $file, int $line): never {
        throw new ErrorException($message, 0, $severity, $file, $line);
    });
    try {
        $delay = $backoff->delayFor($ordinal);
    } finally {
        restore_error_handler();
    }

    expect($delay)->toBe(0)
        ->and($bounds)->toBe([[0, 0]]);
})->with([
    'integral second retry' => [2.0, 2],
    'fractional second retry' => [1.5, 2],
    'fractional large retry ordinal' => [1.5, 2049],
    'fractional largest retry ordinal' => [1.5, PHP_INT_MAX],
]);

it('passes the full inclusive jitter interval to the configured random source', function (int $selected): void {
    $bounds = [];
    $backoff = new ExponentialBackoff(100, 1_000, randomInt: static function (int $min, int $max) use (&$bounds, $selected): int {
        $bounds[] = [$min, $max];

        return $selected;
    });

    expect($backoff->delayFor(1))->toBe($selected)
        ->and($bounds)->toBe([[0, 100]]);
})->with([0, 37, 100]);

it('handles zero intervals and an initial interval above the cap', function (int $initial, int $maximum, int $expected): void {
    $backoff = new ExponentialBackoff($initial, $maximum, randomInt: static fn (int $min, int $max): int => $max);

    expect($backoff->delayFor(1))->toBe($expected)
        ->and($backoff->delayFor(PHP_INT_MAX))->toBe($expected);
})->with([
    'zero initial' => [0, 100, 0],
    'zero maximum' => [100, 0, 0],
    'both zero' => [0, 0, 0],
    'initial above maximum' => [500, 100, 100],
]);

it('caps an enormous retry ordinal without overflowing its interval', function (): void {
    $backoff = new ExponentialBackoff(1, PHP_INT_MAX, randomInt: static fn (int $min, int $max): int => $max);

    expect($backoff->delayFor(PHP_INT_SIZE * 8 - 1))->toBe(intdiv(PHP_INT_MAX, 2) + 1)
        ->and($backoff->delayFor(PHP_INT_SIZE * 8))->toBe(PHP_INT_MAX)
        ->and($backoff->delayFor(PHP_INT_MAX))->toBe(PHP_INT_MAX);
});

it('preserves a large exact integer interval when the multiplier is one', function (): void {
    $backoff = new ExponentialBackoff(PHP_INT_MAX - 1, PHP_INT_MAX, 1.0, static fn (int $min, int $max): int => $max);

    expect($backoff->delayFor(1))->toBe(PHP_INT_MAX - 1)
        ->and($backoff->delayFor(PHP_INT_MAX))->toBe(PHP_INT_MAX - 1);
});

it('caps an enormous finite multiplier before it can overflow', function (): void {
    $backoff = new ExponentialBackoff(2, 1_000, PHP_FLOAT_MAX, static fn (int $min, int $max): int => $max);

    expect($backoff->delayFor(1))->toBe(2)
        ->and($backoff->delayFor(2))->toBe(1_000);
});

it('rejects invalid backoff configuration', function (int $initial, int $maximum, float $multiplier): void {
    expect(fn () => new ExponentialBackoff($initial, $maximum, $multiplier))->toThrow(InvalidArgumentException::class);
})->with([
    'negative initial' => [-1, 100, 2.0],
    'negative maximum' => [100, -1, 2.0],
    'decreasing multiplier' => [100, 1_000, 0.99],
    'infinite multiplier' => [100, 1_000, INF],
    'negative infinite multiplier' => [100, 1_000, -INF],
    'not a number multiplier' => [100, 1_000, NAN],
]);

it('rejects invalid retry ordinals before consulting randomness', function (int $ordinal): void {
    $calls = 0;
    $backoff = new ExponentialBackoff(100, 1_000, randomInt: static function (int $min, int $max) use (&$calls): int {
        ++$calls;

        return $max;
    });

    expect(fn () => $backoff->delayFor($ordinal))->toThrow(InvalidArgumentException::class)
        ->and($calls)->toBe(0);
})->with([0, -1]);

it('rejects random results outside the requested integer interval', function (mixed $selected): void {
    $backoff = new ExponentialBackoff(100, 1_000, randomInt: static fn (int $min, int $max): mixed => $selected);

    expect(fn () => $backoff->delayFor(1))->toThrow(UnexpectedValueException::class);
})->with([-1, 101, '50', 50.0, true, null]);

it('propagates random source failures without replacing their cause', function (): void {
    $failure = new RuntimeException('Random source unavailable.');
    $backoff = new ExponentialBackoff(100, 1_000, randomInt: static fn (int $min, int $max): never => throw $failure);
    $caught = null;

    try {
        $backoff->delayFor(1);
    } catch (RuntimeException $error) {
        $caught = $error;
    }

    expect($caught)->toBe($failure);
});

it('uses a valid bounded default random source', function (): void {
    expect((new ExponentialBackoff(1, 1))->delayFor(1))->toBeIn([0, 1]);
});

it('does not allow a by-reference random source to widen its jitter interval', function (): void {
    $bounds = [];
    $backoff = new ExponentialBackoff(100, 1_000, randomInt: static function (int &$min, int &$max) use (&$bounds): int {
        $bounds[] = [$min, $max];
        $min = -1;
        $max = 5_000;

        return $max;
    });

    expect(fn () => $backoff->delayFor(1))->toThrow(UnexpectedValueException::class)
        ->and($bounds)->toBe([[0, 100]]);
});

it('accepts a valid jitter result even when a by-reference callback changes its local bounds', function (): void {
    $backoff = new ExponentialBackoff(100, 1_000, randomInt: static function (int &$min, int &$max): int {
        $min = 99;
        $max = 1;

        return 50;
    });

    expect($backoff->delayFor(1))->toBe(50);
});

it('calculates integral growth exactly above the native floating point precision boundary', function (): void {
    if (PHP_INT_SIZE !== 8) {
        $this->markTestSkipped('Requires integers above 2^53.');
    }
    $initial = 9_007_199_254_740_993;
    $backoff = new ExponentialBackoff($initial, PHP_INT_MAX, 2.0, static fn (int $min, int $max): int => $max);

    expect($backoff->delayFor(1))->toBe($initial)
        ->and($backoff->delayFor(2))->toBe($initial * 2)
        ->and($backoff->delayFor(3))->toBe($initial * 4)
        ->and($backoff->delayFor(PHP_INT_MAX))->toBe(PHP_INT_MAX);
});

it('does not round a large integer cap down during fractional exponentiation', function (): void {
    if (PHP_INT_SIZE !== 8) {
        $this->markTestSkipped('Requires integers above 2^53.');
    }
    $maximum = 9_007_199_254_740_993;
    $backoff = new ExponentialBackoff(7_205_759_403_792_794, $maximum, 1.25, static fn (int $min, int $max): int => $max);

    // The exact product is 9_007_199_254_740_992.5: flooring must not return the cap.
    expect($backoff->delayFor(2))->toBe(9_007_199_254_740_992)
        ->and($backoff->delayFor(3))->toBe($maximum)
        ->and($backoff->delayFor(PHP_INT_MAX))->toBe($maximum);
});

it('does not overflow fractional growth at the native integer boundary', function (): void {
    $backoff = new ExponentialBackoff(PHP_INT_MAX - 1, PHP_INT_MAX, 1.5, static fn (int $min, int $max): int => $max);

    expect($backoff->delayFor(1))->toBe(PHP_INT_MAX - 1)
        ->and($backoff->delayFor(2))->toBe(PHP_INT_MAX);
});

it('matches an independent exact repeated-multiplication oracle for integral growth', function (): void {
    foreach ([0, 1, 3, 10, intdiv(PHP_INT_MAX, 3), PHP_INT_MAX - 1] as $initial) {
        foreach ([0, 1, 37, 10_000, PHP_INT_MAX - 1, PHP_INT_MAX] as $cap) {
            foreach ([1, 2, 3, 7, 100] as $factor) {
                $backoff = new ExponentialBackoff($initial, $cap, (float) $factor, static fn (int $min, int $max): int => $max);
                $expected = min($initial, $cap);
                foreach (range(1, 12) as $ordinal) {
                    expect($backoff->delayFor($ordinal))->toBe($expected);
                    $expected = $expected > intdiv($cap, $factor) ? $cap : $expected * $factor;
                }
            }
        }
    }
});

it('rejects an oversized result when only the upper bound is passed by reference', function (): void {
    $backoff = new ExponentialBackoff(100, 1_000, randomInt: static function (int $min, int &$max): int {
        $max = 5_000;

        return $max;
    });
    expect(fn () => $backoff->delayFor(1))->toThrow(UnexpectedValueException::class);
});

it('matches a bounded exact rational oracle for dyadic fractional growth', function (): void {
    foreach ([[3, 2], [5, 4], [9, 8]] as [$numerator, $denominator]) {
        foreach ([0, 1, 3, 19, 1000] as $initial) {
            foreach ([0, 1, 100, 100_000] as $cap) {
                $backoff = new ExponentialBackoff($initial, $cap, $numerator / $denominator, static fn (int $min, int $max): int => $max);
                $product = min($initial, $cap);
                $divisor = 1;
                for ($ordinal = 1; $ordinal <= 10; ++$ordinal) {
                    expect($backoff->delayFor($ordinal))->toBe(min($cap, intdiv($product, $divisor)));
                    $product *= $numerator;
                    $divisor *= $denominator;
                }
            }
        }
    }
});

it('rejects invalid fractional backoff configuration before any jitter callback', function (int $initial, int $cap): void {
    $calls = 0;
    expect(fn () => new ExponentialBackoff($initial, $cap, 1.5, static function (int $min, int $max) use (&$calls): int {
        ++$calls;

        return $max;
    }))->toThrow(InvalidArgumentException::class)
        ->and($calls)->toBe(0);
})->with([[-1, 100], [100, -1]]);

it('rejects a zero fractional ordinal before consulting randomness', function (): void {
    $calls = 0;
    $backoff = new ExponentialBackoff(100, 1000, 1.5, static function (int $min, int $max) use (&$calls): int {
        ++$calls;

        return $max;
    });
    expect(fn () => $backoff->delayFor(0))->toThrow(InvalidArgumentException::class)
        ->and($calls)->toBe(0);
    expect($backoff->delayFor(2))->toBe(150)->and($calls)->toBe(1);
});

it('saturates fractional growth exactly at the unrepresentable positive integer boundary', function (): void {
    if (PHP_INT_SIZE !== 8) {
        $this->markTestSkipped('Requires a 64-bit integer boundary.');
    }
    $initial = 6_148_914_691_236_516_864;
    $backoff = new ExponentialBackoff($initial, PHP_INT_MAX, 1.5, static fn (int $min, int $max): int => $max);
    expect($backoff->delayFor(2))->toBe(PHP_INT_MAX);
});
