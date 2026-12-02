#!/bin/bash
# The bde2020 entrypoint.sh appends every *_CONF_* env var to the *-site.xml files. The container
# keeps those files across restarts, so each restart added the same properties again (5 restarts =
# every property 5 times; a changed value would leave old and new entries side by side).
# Restore the empty files saved at build time, then run the original entrypoint unchanged.
set -e
cp -f /opt/conf-pristine/hadoop/*-site.xml /etc/hadoop/
cp -f /opt/conf-pristine/hive/hive-site.xml /opt/hive/conf/
exec /usr/local/bin/entrypoint.sh "$@"
