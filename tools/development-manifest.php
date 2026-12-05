<?php

declare(strict_types=1);

$root = dirname(__DIR__);
$manifest = json_decode(file_get_contents($root . '/composer.json'), true, 32, JSON_THROW_ON_ERROR);
$manifest['repositories'] = [
    [
        'type' => 'git',
        'url' => 'https://github.com/componenta/backoff.git',
        'only' => ['componenta/backoff'],
    ],
];
file_put_contents($root . '/composer.dev.json', json_encode($manifest, JSON_PRETTY_PRINT | JSON_UNESCAPED_SLASHES | JSON_THROW_ON_ERROR) . "\n");
