<?php

declare(strict_types=1);

namespace Componenta\Queue\Retry;

use Componenta\Backoff\FullJitter;
use InvalidArgumentException;

/** A capped exponential interval with full jitter, measured in milliseconds. */
final readonly class ExponentialBackoff
{
    private FullJitter $jitterSource;

    /** @param (callable(int, int): int)|null $randomInt */
    public function __construct(
        private int $initialDelayMilliseconds,
        private int $maximumDelayMilliseconds,
        private float $multiplier = 2.0,
        ?callable $randomInt = null,
    ) {
        if ($initialDelayMilliseconds < 0 || $maximumDelayMilliseconds < 0) {
            throw new InvalidArgumentException('Backoff delays must be non-negative.');
        }

        if (!is_finite($multiplier) || $multiplier < 1.0) {
            throw new InvalidArgumentException('Backoff multiplier must be finite and at least one.');
        }

        $this->jitterSource = new FullJitter($randomInt);
    }

    public function delayFor(int $retryOrdinal): int
    {
        if ($retryOrdinal < 1) {
            throw new InvalidArgumentException('Retry ordinal must be positive.');
        }

        return $this->jitterSource->apply($this->intervalFor($retryOrdinal), $this->maximumDelayMilliseconds);
    }

    private function intervalFor(int $retryOrdinal): int
    {
        $initial = min($this->initialDelayMilliseconds, $this->maximumDelayMilliseconds);

        if ($retryOrdinal === 1 || $initial === 0 || $initial === $this->maximumDelayMilliseconds || $this->multiplier === 1.0) {
            return $initial;
        }

        $maximum = (float) $this->maximumDelayMilliseconds;
        $interval = (float) $initial;
        $factor = min($this->multiplier, $maximum);
        $exponent = $retryOrdinal - 1;

        // Keep the rounding of Queue's float exponentiation by squaring.
        // Saturating exponentiation takes logarithmic work even for PHP_INT_MAX.
        // Check before multiplication or float-to-int conversion can overflow.
        while ($exponent > 0) {
            if (($exponent & 1) === 1) {
                if ($interval >= $maximum / $factor) {
                    return $this->maximumDelayMilliseconds;
                }

                $interval *= $factor;
            }

            $exponent = intdiv($exponent, 2);
            if ($exponent > 0) {
                $factor = $factor >= $maximum / $factor ? $maximum : $factor * $factor;
            }
        }

        return min($this->maximumDelayMilliseconds, (int) $interval);
    }
}
