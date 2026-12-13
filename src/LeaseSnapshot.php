<?php

declare(strict_types=1);

namespace Componenta\Queue;

use Componenta\Queue\Internal\RejectsPropertyWrites;
use DateTimeImmutable;

final class LeaseSnapshot
{
    use RejectsPropertyWrites;

    private readonly DateTimeImmutable $expiresAtSnapshot;

    public DateTimeImmutable $expiresAt {
        get => DateTimeImmutable::createFromInterface($this->expiresAtSnapshot);
    }

    public function __construct(DateTimeImmutable $expiresAt)
    {
        $this->expiresAtSnapshot = DateTimeImmutable::createFromInterface($expiresAt);
    }
}
