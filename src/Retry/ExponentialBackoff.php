<?php

declare(strict_types=1);

namespace Componenta\Queue\Retry;

use Componenta\Backoff\ExponentialBackoff as BaseExponentialBackoff;
use Componenta\Backoff\FullJitter;
use InvalidArgumentException;

/** A capped exponential interval with full jitter, measured in milliseconds. */
final readonly class ExponentialBackoff
{
    private FullJitter $jitterSource;
    private ?BaseExponentialBackoff $integralBackoff;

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
        $this->integralBackoff = floor($multiplier) === $multiplier
            ? new BaseExponentialBackoff($initialDelayMilliseconds, $maximumDelayMilliseconds, $multiplier)
            : null;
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
        if ($this->integralBackoff !== null) {
            return $this->integralBackoff->delayFor($retryOrdinal);
        }

        $initial = min($this->initialDelayMilliseconds, $this->maximumDelayMilliseconds);

        if ($retryOrdinal === 1 || $initial === 0 || $initial === $this->maximumDelayMilliseconds) {
            return $initial;
        }

        $interval = (float) $initial;
        $factor = $this->multiplier;
        $exponent = $retryOrdinal - 1;

        // Keep the rounding of Queue's float exponentiation by squaring.
        // Saturating exponentiation takes logarithmic work even for PHP_INT_MAX.
        // Compare with the native integer bound before casting: a configured
        // cap above 2^53 can round in either direction when converted to float.
        while ($exponent > 0) {
            if (($exponent & 1) === 1) {
                $interval *= $factor;
                if ($interval >= (float) PHP_INT_MAX || (int) $interval >= $this->maximumDelayMilliseconds) {
                    return $this->maximumDelayMilliseconds;
                }
            }

            $exponent = intdiv($exponent, 2);
            if ($exponent > 0) {
                $factor *= $factor;
            }
        }

        return min($this->maximumDelayMilliseconds, (int) $interval);
    }
}
