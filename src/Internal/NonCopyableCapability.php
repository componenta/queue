<?php

declare(strict_types=1);

namespace Componenta\Queue\Internal;

use LogicException;

/** @internal A live in-process authority must not be copied into an independent state. */
trait NonCopyableCapability
{
    private function __clone(): void
    {
    }

    /** @return array<array-key,mixed> */
    public function __serialize(): array
    {
        throw new LogicException('A live queue capability cannot be serialized.');
    }

    /** @param array<array-key,mixed> $data */
    public function __unserialize(array $data): void
    {
        throw new LogicException('A live queue capability cannot be unserialized.');
    }
}
