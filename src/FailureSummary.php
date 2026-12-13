<?php

declare(strict_types=1);

namespace Componenta\Queue;

use Componenta\Queue\Internal\RejectsPropertyWrites;
use DateTimeImmutable;
use InvalidArgumentException;

final class FailureSummary
{
    use RejectsPropertyWrites;

    private readonly DateTimeImmutable $failedAtSnapshot;

    public DateTimeImmutable $failedAt {
        get => DateTimeImmutable::createFromInterface($this->failedAtSnapshot);
    }

    public function __construct(
        public readonly string $failureId,
        public readonly string $source,
        public readonly ?string $messageId,
        DateTimeImmutable $failedAt,
        public readonly FailureReason $reason,
        public readonly FailureStatus $status,
    ) {
        if ($failureId === '' || $source === '' || $messageId === '') {
            throw new InvalidArgumentException('Failure and source identifiers, and a known message identifier, must be non-empty.');
        }
        $this->failedAtSnapshot = DateTimeImmutable::createFromInterface($failedAt);
    }
}
