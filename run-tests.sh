#!/usr/bin/env bash
# Compiles the sources and runs the tests. Needs only a JDK (11+); no external dependencies.
set -euo pipefail
cd "$(dirname "$0")"

rm -rf out
mkdir -p out
javac -d out $(find src -name '*.java')
java -cp out com.eshopbox.ratelimiter.RateLimiterTest
