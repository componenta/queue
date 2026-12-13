<?php

declare(strict_types=1);

namespace Componenta\Queue;

use Componenta\Queue\Internal\RejectsPropertyWrites;
use DateTimeImmutable;
use InvalidArgumentException;

final class DeliveryMetadata
{
    use RejectsPropertyWrites;

    private readonly DateTimeImmutable $receivedAtSnapshot;

    public DateTimeImmutable $receivedAt {
        get => DateTimeImmutable::createFromInterface($this->receivedAtSnapshot);
    }

    public function __construct(
        public readonly string $source,
        public readonly int $retryCount,
        public readonly ?int $deliveryCount,
        public readonly CountAccuracy $countAccuracy,
        DateTimeImmutable $receivedAt,
    ) {
        if ($source === '' || preg_match('//u', $source) !== 1 || preg_match('/\p{Cc}/u', $source) !== 0) {
            throw new InvalidArgumentException('Source must be non-empty UTF-8 without control characters.');
        }
        if ($retryCount < 0 || ($countAccuracy === CountAccuracy::Unknown ? $deliveryCount !== null : ($deliveryCount === null || $deliveryCount < 1))) {
            throw new InvalidArgumentException('Delivery counters and accuracy are inconsistent.');
        }
        $this->receivedAtSnapshot = DateTimeImmutable::createFromInterface($receivedAt);
    }
}
