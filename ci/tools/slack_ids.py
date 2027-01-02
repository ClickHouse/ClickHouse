#!/usr/bin/env python

"""Slack user and user group IDs for CI notifications.

These are not sensitive - any workspace member can find them via profiles or the
Slack API. What is sensitive are webhook URLs and bot tokens, which live in SSM.
"""

# User IDs
FELIXOID = "U02M9UZCEHF"
LESHIKUS = "U09J7RJKXC3"

# User group IDs
CI_TEAM = "S06M1A6H482"

# Channel IDs
CORE_CI_INFO = "C07FL6Z0HL4"  # #core-ci-info
