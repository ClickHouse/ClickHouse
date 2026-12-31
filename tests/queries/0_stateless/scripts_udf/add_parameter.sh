#!/usr/bin/env bash

while read -r x; do echo $((x + $1)); done
