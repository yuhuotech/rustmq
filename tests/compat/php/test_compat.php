<?php

declare(strict_types=1);

/**
 * Entrypoint invoked by scripts/run-compat-suite.sh (`php test_compat.php`).
 * Delegates directly to PHPUnit using phpunit.xml so both `php test_compat.php`
 * and `./vendor/bin/phpunit` execute the exact same 35-test compatibility suite.
 */

require __DIR__ . '/vendor/autoload.php';

$args = array_slice($argv, 1);
$phpunitArgs = array_merge(
    ['phpunit', '--configuration', __DIR__ . '/phpunit.xml', '--testdox'],
    $args,
);

$app = new PHPUnit\TextUI\Application();
exit($app->run($phpunitArgs));
