<?php

declare(strict_types=1);

namespace Componenta\Queue\Internal;

use Componenta\Queue\Exception\DeliveryStateException;
use Componenta\Queue\LeaseInterface;
use Componenta\Queue\LeaseSnapshot;
use Throwable;

/** @internal Per-step state and revocation authority; never passed to a handler. */
final class LeaseGuard
{
    private ?Throwable $failure = null;

    public function __construct(private ?LeaseInterface $lease)
    {
    }

    public function renew(int $leaseMilliseconds): LeaseSnapshot
    {
        if ($this->lease === null) {
            throw new DeliveryStateException('The processing step has ended.');
        }
        if ($this->failure !== null) {
            throw $this->failure;
        }
        try {
            return $this->lease->renew($leaseMilliseconds);
        } catch (Throwable $error) {
            $this->failure = $error;
            throw $error;
        }
    }

    public function revoke(): ?Throwable
    {
        $failure = $this->failure;
        $this->failure = null;
        $this->lease = null;

        return $failure;
    }
}
