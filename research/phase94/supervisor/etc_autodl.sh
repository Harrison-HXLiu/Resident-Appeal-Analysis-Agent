#!/bin/bash
# AutoDL instance boot hook (officially executed by /init/bin/customer.cmd.sh on boot).
# Phase 9.3: start persistent RADS continuous collector stack on data disk.
if [ -x /root/autodl-tmp/p93_persistent/supervisor/start_p93_supervisor.sh ]; then
    /root/autodl-tmp/p93_persistent/supervisor/start_p93_supervisor.sh
fi
