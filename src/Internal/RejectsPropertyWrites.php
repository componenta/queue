<?php

declare(strict_types=1);

namespace Componenta\Queue\Internal;

use Error;

/** @internal Keeps immutable values with property hooks closed to extra writes. */
trait RejectsPropertyWrites
{
    public function __set(string $name, mixed $value): void
    {
        throw new Error('Cannot write property ' . self::class . '::$' . $name . '.');
    }
}
