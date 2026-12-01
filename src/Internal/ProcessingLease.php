<?php

declare(strict_types=1);

namespace Componenta\Queue\Internal;

use Componenta\Queue\LeaseInterface;
use Componenta\Queue\LeaseSnapshot;

/** @internal Only renewal authority crosses the handler boundary. */
final readonly class ProcessingLease implements LeaseInterface
{
    use NonCopyableCapability;

    public function __construct(private LeaseGuard $guard)
    {
    }

    #[\Override]
    public function renew(int $leaseMilliseconds): LeaseSnapshot
    {
        return $this->guard->renew($leaseMilliseconds);
    }
}
